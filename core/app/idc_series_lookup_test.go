package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func TestIDCScopedLookupAndFallback(t *testing.T) {
	const uid = "1.2.3"
	const uri = "s3://idc-open-data/example/*"
	for _, tc := range []struct {
		name, status                   string
		httpStatus                     int
		wantREST, wantMatch, wantError bool
	}{
		{"healthy", "matched", 200, false, true, false},
		{"missing", "unmatched", 200, false, false, false},
		{"withdrawn", "withdrawn", 200, false, false, true},
		{"denied", "denied", 200, false, false, true},
		{"stale", "unavailable", 200, true, true, false},
		{"outage", "", 503, true, true, false},
		{"rate limited", "", 429, false, false, true},
		{"access denied", "", 403, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var restCalls atomic.Int32
			row := SeriesMetadata{SeriesInstanceUID: uid, SeriesAWSURL: uri, SeriesDescription: "corrected", SeriesSizeMB: 1.25}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/primary":
					var request struct{ Selectors []idcSelector }
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil ||
						len(request.Selectors) != 1 || request.Selectors[0] != (idcSelector{"uid", uid}) {
						t.Errorf("wrong primary selectors: %+v, %v", request, err)
					}
					w.WriteHeader(tc.httpStatus)
					_ = json.NewEncoder(w).Encode(map[string]any{"generation": "new", "results": []idcLookupResult{{
						idcSelector: idcSelector{"uid", uid}, Status: tc.status, Metadata: &row,
					}}})
				case "/sql":
					restCalls.Add(1)
					var request struct {
						SQL    string
						Params []string
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil ||
						!strings.Contains(request.SQL, `FROM "index" WHERE SeriesInstanceUID IN (?)`) ||
						len(request.Params) != 1 || request.Params[0] != uid {
						t.Errorf("unscoped REST fallback: %+v, %v", request, err)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"rows": []SeriesMetadata{row}, "row_count": 1, "truncated": false,
					})
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			options := &Options{IDCLookupURL: server.URL + "/primary", idcRESTURL: server.URL + "/sql"}
			got, byUID, err := loadIDCMetadata(context.Background(), server.Client(), Callbacks{},
				map[string]struct{}{uid: {}}, nil, options)
			if (err != nil) != tc.wantError || (restCalls.Load() > 0) != tc.wantREST || (byUID[uid] == uri) != tc.wantMatch {
				t.Fatalf("metadata=%v, byUID=%v, REST requests=%d, error=%v", got, byUID, restCalls.Load(), err)
			}
			if tc.wantMatch && (got[uri].SeriesDescription != "corrected" || got[uri].SeriesSizeMB != 1.25) {
				t.Fatal("series metadata was changed")
			}
		})
	}
}

func TestIDCScopesBatchesAndStopsCallingAnUnavailablePrimary(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		t.Run(fmt.Sprintf("primary unavailable=%t", unavailable), func(t *testing.T) {
			uids := make(map[string]struct{})
			for i := range 251 {
				uids[fmt.Sprintf("1.2.%d", i)] = struct{}{}
			}
			var primary, fallback []int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/primary" {
					var payload struct{ Selectors []idcSelector }
					if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
						t.Error(err)
					}
					primary = append(primary, len(payload.Selectors))
					if unavailable {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					results := make([]idcLookupResult, len(payload.Selectors))
					for i, item := range payload.Selectors {
						results[i] = idcLookupResult{idcSelector: item, Status: "unmatched"}
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"generation": "one", "results": results})
					return
				}
				var payload struct{ Params []string }
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Error(err)
				}
				fallback = append(fallback, len(payload.Params))
				_, _ = w.Write([]byte(`{"rows":[],"row_count":0,"truncated":false}`))
			}))
			defer srv.Close()
			_, _, err := loadIDCMetadata(context.Background(), srv.Client(), Callbacks{}, uids, nil,
				&Options{IDCLookupURL: srv.URL + "/primary", idcRESTURL: srv.URL + "/fallback"})
			if err != nil {
				t.Fatal(err)
			}
			if unavailable {
				if !slices.Equal(primary, []int{50}) || !slices.Equal(fallback, []int{50, 200, 1}) {
					t.Fatalf("unexpected outage batches: primary=%v, fallback=%v", primary, fallback)
				}
			} else if !slices.Equal(primary, []int{50, 50, 50, 50, 50, 1}) || len(fallback) != 0 {
				t.Fatalf("unexpected healthy batches: primary=%v, fallback=%v", primary, fallback)
			}
		})
	}
}
