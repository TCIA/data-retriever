package app

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

const fallbackFixturePage = "https://www.cancerimagingarchive.net/analysis-result/example/"
const fallbackFixturePayload = "https://example.org/table.csv"

func fallbackFixtureServer(t *testing.T, snapshotStatus int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var wordPressCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/datasets/example", "/v2/files/resolve-dois":
			if snapshotStatus == http.StatusOK {
				_, _ = fmt.Fprint(w, `{"datasets":[{"short_title":"Example","doi":"10.1234/snapshot"}]}`)
				return
			}
			http.Error(w, "snapshot problem", snapshotStatus)
		case "/api/analysis-results/":
			wordPressCalls.Add(1)
			if r.URL.Query().Get("slug") != "example" || r.URL.Query().Get("per_page") != "2" {
				t.Errorf("unexpected WordPress lookup: %s", r.URL)
			}
			_, _ = fmt.Fprint(w, `{"total":1,"results":[{"slug":"example","result_short_title":"Example","result_doi":"10.1234/wordpress","url":"`+fallbackFixturePage+`","result_downloads":[{"id":42,"download url":"`+fallbackFixturePayload+`","file type":["CSV"],"license":{"label":"CC BY 4.0","url":"https://creativecommons.org/licenses/by/4.0/"}}]}]}`)
		default:
			t.Errorf("unexpected lookup: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server, &wordPressCalls
}

func TestReferenceWordPressFallbackKeepsSnapshotFastPath(t *testing.T) {
	for _, tt := range []struct {
		name     string
		status   int
		doi      string
		fallback bool
	}{
		{"healthy", http.StatusOK, "10.1234/snapshot", false},
		{"unavailable", http.StatusServiceUnavailable, "10.1234/wordpress", true},
		{"rate limited", http.StatusTooManyRequests, "10.1234/wordpress", true},
		{"authoritative miss", http.StatusNotFound, "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv, calls := fallbackFixtureServer(t, tt.status)
			entry := &datasetReference{Name: "example", URL: fallbackFixturePage}
			ctx := context.Background()
			fallback, err := resolveReferenceIdentities(ctx, srv.Client(), srv.URL+"/v2/files/resolve-dois", srv.URL+"/api", []*datasetReference{entry}, false)
			if err != nil || fallback != tt.fallback || entry.DOI != tt.doi || (calls.Load() > 0) != tt.fallback {
				t.Fatalf("reference=%+v fallback=%v calls=%d err=%v", entry, fallback, calls.Load(), err)
			}
		})
	}
}

func TestWordPressFallbackRequiresExactPublishedDownloadURL(t *testing.T) {
	srv, calls := fallbackFixtureServer(t, http.StatusTooManyRequests)
	run := newCitationRun(&Options{Input: "test.csv", DOIResolverURL: srv.URL + "/v2/files/resolve-dois"}, srv.Client())
	run.wordPressBase = srv.URL + "/api"
	run.observeFiles([]*FileInfo{
		{DownloadURL: fallbackFixturePayload, DataDescriptionURI: fallbackFixturePage, SeriesInstanceUID: "published"},
		{DownloadURL: "https://other.example/table.csv", DataDescriptionURI: fallbackFixturePage, SeriesInstanceUID: "same-name"},
		{DRSURI: "drs://example.org/file", DataDescriptionURI: fallbackFixturePage, SeriesInstanceUID: "opaque"},
	})
	ctx := context.Background()
	if err := run.resolvePendingFiles(ctx); err == nil {
		t.Fatal("expected failed snapshot request")
	}
	if err := run.resolvePendingWordPressFiles(ctx); err != nil {
		t.Fatal(err)
	}
	entry := run.entries["doi:10.1234/wordpress"]
	if calls.Load() != 1 || len(run.pending) != 2 || entry == nil || len(entry.series) != 1 || !entry.series["published"] || entry.ResolverFingerprint != "" {
		t.Fatalf("reference=%+v pending=%v calls=%d", entry, run.pending, calls.Load())
	}
}

func TestReferenceWordPressFallbackAfterSnapshotTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()
	wordpress, calls := fallbackFixtureServer(t, http.StatusOK)
	entry := &datasetReference{Name: "example", URL: fallbackFixturePage}
	fallback, err := resolveReferenceIdentities(context.Background(), srv.Client(), srv.URL, wordpress.URL+"/api", []*datasetReference{entry}, false)
	if err != nil || !fallback || calls.Load() != 1 || entry.DOI != "10.1234/wordpress" {
		t.Fatalf("reference=%+v fallback=%v calls=%d err=%v", entry, fallback, calls.Load(), err)
	}
}
