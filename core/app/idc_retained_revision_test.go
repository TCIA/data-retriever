package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

const (
	retainedCurrentUID  = "1.2.10"
	retainedRetiredUID  = "1.2.20"
	retainedUnknownUID  = "1.2.30"
	retainedRevision    = "0b1c2d3e-4f50-4617-8293-a4b5c6d7e8f9"
	retainedCurrentURI  = "s3://idc-open-data/current-series/*"
	retainedRetiredURI  = "s3://idc-open-data/" + retainedRevision + "/*"
	retainedNBIAMessage = "not in the current IDC release"
)

// retainedRevisionServer is an IDC SQL endpoint where retainedCurrentUID is in
// the current release, retainedRetiredUID survives only as a retained
// revision, and retainedUnknownUID is in neither index. A non-zero
// historyStatus makes every prior_versions_index query fail.
func retainedRevisionServer(t *testing.T, historyStatus int) (*httptest.Server, *[]string) {
	t.Helper()
	var mu sync.Mutex
	var queries []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			SQL    string
			Params []string
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		mu.Lock()
		queries = append(queries, request.SQL)
		mu.Unlock()
		rows := []SeriesMetadata{}
		switch {
		case strings.Contains(request.SQL, `FROM "index" WHERE SeriesInstanceUID IN`):
			if slices.Contains(request.Params, retainedCurrentUID) {
				rows = append(rows, SeriesMetadata{SeriesInstanceUID: retainedCurrentUID, SeriesAWSURL: retainedCurrentURI,
					CollectionID: "current_collection", PatientID: "P1", StudyInstanceUID: "1.2.1"})
			}
		case strings.Contains(request.SQL, "FROM prior_versions_index WHERE SeriesInstanceUID IN"):
			if historyStatus != 0 {
				w.WriteHeader(historyStatus)
				return
			}
			if !slices.Equal(request.Params, []string{retainedRetiredUID, retainedUnknownUID}) {
				t.Errorf("retained revisions must be requested only for UIDs missing from the current release: %v", request.Params)
			}
			if !strings.Contains(request.SQL, "PARTITION BY SeriesInstanceUID ORDER BY max_idc_version DESC NULLS LAST") ||
				!strings.Contains(request.SQL, "WHERE idc_revision_rank = 1") {
				t.Errorf("retained-revision query must keep only the newest revision of each UID: %s", request.SQL)
			}
			rows = append(rows, SeriesMetadata{SeriesInstanceUID: retainedRetiredUID, SeriesAWSURL: retainedRetiredURI,
				CRDCSeriesUUID: retainedRevision, CollectionID: "retired_collection", PatientID: "P2", StudyInstanceUID: "1.2.2"})
		default:
			t.Errorf("unexpected SQL: %s", request.SQL)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"rows": rows, "row_count": len(rows), "truncated": false})
	}))
	t.Cleanup(server.Close)
	return server, &queries
}

func TestIDCLookupUsesNewestRetainedRevisionForUIDsMissingFromCurrentRelease(t *testing.T) {
	server, queries := retainedRevisionServer(t, 0)
	var stdout strings.Builder
	got, byUID, err := loadIDCMetadata(context.Background(), server.Client(),
		Callbacks{Stdout: func(s string) { stdout.WriteString(s) }},
		map[string]struct{}{retainedCurrentUID: {}, retainedRetiredUID: {}, retainedUnknownUID: {}}, nil,
		&Options{idcRESTURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if byUID[retainedCurrentUID] != retainedCurrentURI || got[retainedCurrentURI].historical {
		t.Fatalf("current series must resolve to the current release: %v", byUID)
	}
	if byUID[retainedRetiredUID] != retainedRetiredURI || got[retainedRetiredURI] == nil || !got[retainedRetiredURI].historical {
		t.Fatalf("a UID missing from the current release must resolve to its retained revision: %v", byUID)
	}
	if _, ok := byUID[retainedUnknownUID]; ok {
		t.Fatalf("a UID in neither index must stay unresolved: %v", byUID)
	}
	if len(*queries) != 2 {
		t.Fatalf("expected one current and one retained-revision query, got %d", len(*queries))
	}
	if !strings.Contains(stdout.String(), "1 series is "+retainedNBIAMessage) {
		t.Fatalf("retained revisions must be reported, got %q", stdout.String())
	}
	fi, _, found := buildS5cmdFileInfo(retainedRetiredURI, got, t.TempDir(), nil, &Options{DirectoryMode: "classic"})
	if !found || filepath.Base(fi.S5cmdManifestPath) != retainedRetiredUID+"--"+retainedRevision {
		t.Fatalf("retained revisions must download into a revision-specific folder, got %+v", fi)
	}
}

func TestIDCLookupDoesNotQueryHistoryWhenEveryUIDIsCurrent(t *testing.T) {
	server, queries := retainedRevisionServer(t, 0)
	_, byUID, err := loadIDCMetadata(context.Background(), server.Client(), Callbacks{Stdout: func(string) {}},
		map[string]struct{}{retainedCurrentUID: {}}, nil, &Options{idcRESTURL: server.URL})
	if err != nil || byUID[retainedCurrentUID] != retainedCurrentURI || len(*queries) != 1 {
		t.Fatalf("expected a single current-release query, got %d queries, %v, %v", len(*queries), byUID, err)
	}
}

func TestSpreadsheetSendsOnlyUIDsInNeitherIDCIndexToNBIA(t *testing.T) {
	server, _ := retainedRevisionServer(t, 0)
	manifest := filepath.Join(t.TempDir(), "series.csv")
	writeTestFile(t, manifest, "SeriesInstanceUID\n"+retainedCurrentUID+"\n"+retainedRetiredUID+"\n"+retainedUnknownUID+"\n")
	jobs, _, nbia, err := decodeSpreadsheetSplit(context.Background(), server.Client(), manifest, t.TempDir(), nil,
		Callbacks{Stdout: func(string) {}}, &Options{idcRESTURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 2 || jobs[0].DownloadURL != retainedCurrentURI || jobs[1].DownloadURL != retainedRetiredURI {
		t.Fatalf("expected current and retained IDC downloads, got %+v", jobs)
	}
	if !slices.Equal(nbia, []string{retainedUnknownUID}) {
		t.Fatalf("only the UID absent from both IDC indexes may fall back to NBIA, got %v", nbia)
	}
}

func TestFailedRetainedRevisionLookupStopsInsteadOfFallingBackToNBIA(t *testing.T) {
	server, _ := retainedRevisionServer(t, http.StatusServiceUnavailable)
	manifest := filepath.Join(t.TempDir(), "series.csv")
	writeTestFile(t, manifest, "SeriesInstanceUID\n"+retainedCurrentUID+"\n"+retainedRetiredUID+"\n")
	jobs, _, nbia, err := decodeSpreadsheetSplit(context.Background(), server.Client(), manifest, t.TempDir(), nil,
		Callbacks{Stdout: func(string) {}, Stderr: func(string) {}}, &Options{idcRESTURL: server.URL})
	if err == nil || !strings.Contains(err.Error(), "historical IDC series") || len(jobs) != 0 || len(nbia) != 0 {
		t.Fatalf("a failed history lookup must stop the run, got jobs %v, NBIA %v, err %v", jobs, nbia, err)
	}
}

// Adapted from PR #26: a legacy .tcia manifest of bare UIDs resolves current
// series first, then retained revisions, and sends only the rest to NBIA. When
// the history lookup fails, nothing is rerouted to NBIA.
func TestLegacyManifestPrefersIDCBeforeNBIA(t *testing.T) {
	for _, historyStatus := range []int{0, http.StatusServiceUnavailable} {
		name := "history available"
		if historyStatus != 0 {
			name = "history unavailable"
		}
		t.Run(name, func(t *testing.T) {
			server, _ := retainedRevisionServer(t, historyStatus)
			dir := t.TempDir()
			manifest := filepath.Join(dir, "legacy.tcia")
			body := strings.Join([]string{retainedCurrentUID, retainedRetiredUID, retainedUnknownUID}, "\n")
			if err := os.WriteFile(manifest, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			jobs, _, nbia, err := decodeS5cmd(context.Background(), server.Client(), manifest, dir, nil,
				Callbacks{Stdout: func(string) {}, Stderr: func(string) {}}, &Options{idcRESTURL: server.URL})
			if historyStatus != 0 {
				if err == nil || !strings.Contains(err.Error(), "historical IDC series") || len(jobs) != 0 || len(nbia) != 0 {
					t.Fatalf("expected a history error without NBIA fallback, got jobs %v, NBIA %v, err %v", jobs, nbia, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(nbia, []string{retainedUnknownUID}) {
				t.Fatalf("only the UID absent from both IDC indexes may fall back to NBIA, got %v", nbia)
			}
			if len(jobs) != 2 || jobs[0].OriginalS5cmdURI != retainedCurrentURI || jobs[1].OriginalS5cmdURI != retainedRetiredURI ||
				!strings.HasSuffix(jobs[1].S5cmdManifestPath, "--"+retainedRevision) {
				t.Fatalf("expected current and retained IDC jobs, got %+v", jobs)
			}
		})
	}
}
