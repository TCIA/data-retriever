package app

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestCroissantSnapshotEnrichmentIsScopedCachedAndKeepsIDs(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/datasets/example/downloads" || r.URL.Query().Get("limit") != "200" {
			t.Errorf("unexpected catalog/payload request: %s", r.URL)
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprint(w, `{"has_more":false,"downloads":[{"download_id":"42","download_title":"Better title","download_url":"https://example.org/table.csv","download_types":["Clinical Data"],"data_types":["Measurement"],"file_types":["CSV"],"license_url":"https://creativecommons.org/licenses/by/4.0/","license_label":"CC BY 4.0","download_size":"2","download_size_unit":"kb"}]}`)
	}))
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "input.json")
	// No explicit ID: the title participates in the fallback selection hash.
	doc := `{"@type":"Dataset","name":"Example","url":"https://www.cancerimagingarchive.net/analysis-result/example/","distribution":[{"@type":"FileObject","name":"table.csv","contentUrl":"https://example.org/table.csv"}]}`
	if err := os.WriteFile(path, []byte(doc), 0600); err != nil {
		t.Fatal(err)
	}
	local, err := InspectCroissantManifest(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		plan, err := inspectCroissantSnapshot(context.Background(), path, srv.URL, srv.URL, srv.Client())
		if err != nil {
			t.Fatal(err)
		}
		item := plan.Items[0]
		if item.ID != local.Items[0].ID || item.Name != "Better title" || item.DataCategories != "Clinical Data" || item.DataSize != "2 KB" || item.LicenseName != "CC BY 4.0" {
			t.Fatalf("wrong enrichment or changed selection ID: %+v", item)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("catalog cache missed: %d calls", calls.Load())
	}
}

func TestCroissantSnapshotPaginationFailureAndSubsets(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cursor") == "second" {
			_, _ = fmt.Fprint(w, `{"has_more":false,"downloads":[{"download_id":"42","download_title":"Full cohort","download_url":"https://example.org/full.csv","series":52,"download_size":"5","download_size_unit":"gb"}]}`)
		} else {
			_, _ = fmt.Fprint(w, `{"has_more":true,"next_cursor":"second","downloads":[]}`)
		}
	}))
	defer srv.Close()
	records, err := snapshotReviewDownloads(context.Background(), srv.Client(), srv.URL, "example")
	if err != nil || len(records) != 1 {
		t.Fatalf("pagination: %v %v", records, err)
	}
	subset := croissantDownloadRow{DownloadURL: "https://example.org/subset.csv", RetrievalKey: "SeriesInstanceUID", RecordCount: "2", License: "https://example.org/custom-license"}
	applyCroissantReviewMetadata(&subset, records[0])
	if subset.PayloadSize != "" || subset.License != "https://example.org/custom-license" {
		t.Fatalf("subset/terms changed: %+v", subset)
	}
	complete := croissantDownloadRow{DownloadURL: "https://example.org/full.csv"}
	applyCroissantReviewMetadata(&complete, records[0])
	if complete.PayloadSize != "5" {
		t.Fatalf("complete component size missing: %+v", complete)
	}

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "offline", http.StatusServiceUnavailable) }))
	defer failing.Close()
	if _, err := snapshotReviewDownloads(context.Background(), failing.Client(), failing.URL, "example"); err == nil {
		t.Fatal("service failure not reported")
	}
}

func TestCroissantSnapshotDoesNotGuessDatasetFromArbitraryURLs(t *testing.T) {
	doc := map[string]interface{}{"url": "https://example.org/analysis-result/fake/"}
	if names := croissantSnapshotNames(doc); len(names) != 0 {
		t.Fatalf("untrusted dataset: %v", names)
	}
}

func TestCroissantSnapshotFallsBackToScopedWordPress(t *testing.T) {
	var snapshotCalls, wordPressCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot/datasets/example/downloads":
			snapshotCalls.Add(1)
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
		case "/wordpress/analysis-results/":
			wordPressCalls.Add(1)
			if r.URL.Query().Get("slug") != "example" {
				t.Errorf("unscoped request: %s", r.URL)
			}
			_, _ = fmt.Fprint(w, `{"total":1,"results":[{"slug":"example","result_downloads":[{"id":42,"download url":"https://example.org/table.csv","file type":["CSV"],"data type":["Measurements"],"download size":"2","download size unit":"kb","license":{"label":"CC BY 4.0","url":"https://creativecommons.org/licenses/by/4.0/"}}]}]}`)
		default:
			t.Errorf("unexpected request: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "input.json")
	doc := `{"@type":"Dataset","name":"Example","url":"https://www.cancerimagingarchive.net/analysis-result/example/","distribution":[{"@type":"FileObject","name":"table.csv","contentUrl":"https://example.org/table.csv"}]}`
	if err := os.WriteFile(path, []byte(doc), 0600); err != nil {
		t.Fatal(err)
	}
	local, err := InspectCroissantManifest(path)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := inspectCroissantSnapshot(context.Background(), path, srv.URL+"/snapshot", srv.URL+"/wordpress", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	item := plan.Items[0]
	if item.ID != local.Items[0].ID || item.SelectedByDefault != local.Items[0].SelectedByDefault ||
		item.FileTypes != "CSV" || item.DataTypes != "Measurements" || item.LicenseName != "CC BY 4.0" || item.DataSize != "2 KB" {
		t.Fatalf("incorrect enrichment: %+v", item)
	}
	if snapshotCalls.Load() != 1 || wordPressCalls.Load() != 1 {
		t.Fatalf("unexpected service requests: snapshot=%d WordPress=%d", snapshotCalls.Load(), wordPressCalls.Load())
	}
}
