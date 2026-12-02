package app

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type indexTransport func(*http.Request) (*http.Response, error)

func (transport indexTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

func TestIDCIndexRevalidatesReplacesAndRejectsUnavailableMetadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.cache")
	cases := []struct {
		name, sentTag, returnedTag, response, want string
		status                                     int
	}{
		{"cold", "", `"v1"`, "PAR1originalPAR1", "PAR1originalPAR1", http.StatusOK},
		{"warm", `"v1"`, "", "", "PAR1originalPAR1", http.StatusNotModified},
		{"patch at the same URL", `"v1"`, `"v2"`, "PAR1replacedPAR1", "PAR1replacedPAR1", http.StatusOK},
		{"bad transfer", `"v2"`, `"v3"`, "PAR1partial", "", http.StatusOK},
		{"retry revalidates the last complete version", `"v2"`, "", "", "PAR1replacedPAR1", http.StatusNotModified},
		{"withdrawn", `"v2"`, "", "", "", http.StatusNotFound},
		{"unavailable", `"v2"`, "", "", "", http.StatusServiceUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: indexTransport(func(req *http.Request) (*http.Response, error) {
				if got := req.Header.Get("If-None-Match"); got != tc.sentTag {
					t.Errorf("validator sent = %q, want %q", got, tc.sentTag)
				}
				if req.Header.Get("Cache-Control") != "no-cache" {
					t.Error("expected cache revalidation")
				}
				header := make(http.Header)
				header.Set("ETag", tc.returnedTag)
				return &http.Response{
					StatusCode: tc.status, Status: http.StatusText(tc.status), Header: header,
					Body: io.NopCloser(strings.NewReader(tc.response)), ContentLength: int64(len(tc.response)),
				}, nil
			})}

			f, data, err := openIDCIndex(context.Background(), client, idcIndexURL+"idc_index.parquet", path, "current", func(string) {})
			if f != nil {
				defer f.Close()
			}
			if tc.want == "" {
				if err == nil || f != nil || data != nil {
					t.Fatalf("expected failure without any stale data, got file=%v data=%v err=%v", f, data, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			bytes, err := io.ReadAll(data)
			if err != nil || string(bytes) != tc.want {
				t.Fatalf("index = %q, err = %v, want %q", bytes, err, tc.want)
			}
		})
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected only the cache to remain after refreshes, got %v, err=%v", entries, err)
	}
}
