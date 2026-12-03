package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestIDCScopedLookup(t *testing.T) {
	const uid = "1.2.3"
	const uri = "s3://idc-open-data/example/*"
	row := SeriesMetadata{SeriesInstanceUID: uid, SeriesAWSURL: uri, SeriesDescription: "corrected", SeriesSizeMB: 1.25}
	for _, tc := range []struct {
		name      string
		status    int
		rows      []SeriesMetadata
		truncated bool
		wantError string
	}{
		{"current", 200, []SeriesMetadata{row}, false, ""},
		{"missing", 200, []SeriesMetadata{}, false, ""},
		{"ambiguous", 200, []SeriesMetadata{row, row}, false, "ambiguous"},
		{"truncated", 200, []SeriesMetadata{row}, true, "incomplete"},
		{"unexpected", 200, []SeriesMetadata{{SeriesInstanceUID: "9.9", SeriesAWSURL: "s3://idc-open-data/unrequested/*"}}, false, "outside"},
		{"unavailable", 503, nil, false, "503"},
		{"rate limited", 429, nil, false, "busy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					SQL    string
					Params []string
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil ||
					!strings.Contains(request.SQL, `FROM "index" WHERE SeriesInstanceUID IN (?) OR series_aws_url IN (?)`) ||
					!slices.Equal(request.Params, []string{uid, uri}) {
					t.Errorf("unscoped IDC request: %+v, %v", request, err)
				}
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(map[string]any{"rows": tc.rows, "row_count": len(tc.rows), "truncated": tc.truncated})
			}))
			defer server.Close()
			got, byUID, err := loadIDCMetadata(context.Background(), server.Client(), Callbacks{},
				map[string]struct{}{uid: {}}, map[string]struct{}{uri: {}}, &Options{idcRESTURL: server.URL})
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected %q error, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "current" {
				if byUID[uid] != uri || got[uri] == nil || *got[uri] != row {
					t.Fatalf("series metadata was changed: %v %v", got, byUID)
				}
			} else if len(got) != 0 || len(byUID) != 0 {
				t.Fatalf("missing series resolved: %v %v", got, byUID)
			}
		})
	}
}

func TestIDCScopedLookupBatchesOnlyRequestedSeries(t *testing.T) {
	uids := make(map[string]struct{})
	for i := range 251 {
		uids[fmt.Sprintf("1.2.%d", i)] = struct{}{}
	}
	var mu sync.Mutex
	var batchSizes []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct{ Params []string }
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		mu.Lock()
		batchSizes = append(batchSizes, len(payload.Params))
		mu.Unlock()
		_, _ = w.Write([]byte(`{"rows":[],"row_count":0,"truncated":false}`))
	}))
	defer srv.Close()
	_, _, err := loadIDCMetadata(context.Background(), srv.Client(), Callbacks{}, uids, nil, &Options{idcRESTURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(batchSizes, []int{200, 51}) {
		t.Fatalf("unexpected batch sizes: %v", batchSizes)
	}
}
