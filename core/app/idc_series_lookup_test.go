package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
				}
				switch {
				case tc.name == "missing" && strings.Contains(request.SQL, "FROM prior_versions_index WHERE SeriesInstanceUID IN (?)"):
					if !slices.Equal(request.Params, []string{uid}) {
						t.Errorf("unscoped UID history request: %+v", request)
					}
				case tc.name == "missing" && strings.Contains(request.SQL, "FROM prior_versions_index WHERE series_aws_url IN (?)"):
					if !slices.Equal(request.Params, []string{uri}) {
						t.Errorf("unscoped locator history request: %+v", request)
					}
				default:
					if !strings.Contains(request.SQL, `FROM "index" WHERE SeriesInstanceUID IN (?) OR series_aws_url IN (?)`) ||
						!slices.Equal(request.Params, []string{uid, uri}) {
						t.Errorf("unscoped current IDC request: %+v", request)
					}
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

func TestIDCHistoricalLookupsPreserveExactRevision(t *testing.T) {
	const (
		uid          = "1.2.3"
		revision     = "5c265262-b357-4636-8c3f-7279646c17fe"
		oldURI       = "s3://idc-open-data/" + revision + "/*"
		currentURI   = "s3://idc-open-data/current/*"
		withdrawnURI = "s3://idc-open-data/withdrawn/*"
		missingUID   = "1.2.4"
		analysisID   = "retained_annotations"
		analysisDOI  = "10.1234/retained"
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			SQL    string
			Params []string
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		row := SeriesMetadata{SeriesInstanceUID: uid, SeriesAWSURL: currentURI, SeriesDescription: "current"}
		if strings.Contains(request.SQL, "FROM prior_versions_index WHERE SeriesInstanceUID IN (?)") {
			if !slices.Equal(request.Params, []string{missingUID}) {
				t.Errorf("unexpected history UID selection: %v", request.Params)
			}
			_, _ = w.Write([]byte(`{"rows":[],"row_count":0,"truncated":false}`))
			return
		}
		if strings.Contains(request.SQL, "FROM prior_versions_index WHERE series_aws_url IN (?,?)") {
			if !slices.Equal(request.Params, []string{oldURI, withdrawnURI}) {
				t.Errorf("unexpected history selection: %v", request.Params)
			}
			if !strings.Contains(request.SQL, "c.Modality = h.Modality") ||
				!strings.Contains(request.SQL, "HAVING COUNT(DISTINCT (c.source_DOI, c.analysis_result_id)) = 1") {
				t.Errorf("historical citations must come from an unambiguous matching series: %s", request.SQL)
			}
			row = SeriesMetadata{SeriesInstanceUID: uid, SeriesAWSURL: oldURI, CRDCSeriesUUID: revision,
				SourceDOI: analysisDOI, AnalysisResultID: analysisID}
		} else if !strings.Contains(request.SQL, `FROM "index" WHERE`) {
			t.Errorf("unexpected SQL: %s", request.SQL)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"rows": []SeriesMetadata{row}, "row_count": 1, "truncated": false})
	}))
	defer server.Close()
	got, byUID, err := loadIDCMetadata(context.Background(), server.Client(), Callbacks{},
		map[string]struct{}{uid: {}, missingUID: {}}, map[string]struct{}{currentURI: {}, oldURI: {}, withdrawnURI: {}},
		&Options{idcRESTURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if byUID[uid] != currentURI || byUID[missingUID] != "" || got[withdrawnURI] != nil ||
		got[oldURI] == nil || !got[oldURI].historical || got[oldURI].SeriesDescription != "" {
		t.Fatalf("unexpected resolutions: locators %v, UIDs %v", got, byUID)
	}
	options := &Options{DirectoryMode: "classic"}
	dest := t.TempDir()
	old, _, _ := buildS5cmdFileInfo(oldURI, got, dest, nil, options)
	current, _, _ := buildS5cmdFileInfo(currentURI, got, dest, nil, options)
	if old.S5cmdManifestPath != current.S5cmdManifestPath+"--"+revision {
		t.Fatalf("expected distinct revision paths, got %q and %q", old.S5cmdManifestPath, current.S5cmdManifestPath)
	}
	references := newCitationRun(&Options{}, nil)
	references.observeFiles([]*FileInfo{old})
	if entry := references.entries["doi:"+analysisDOI]; len(references.entries) != 1 || entry == nil || entry.Name != analysisID {
		t.Fatalf("expected the annotation citation alone, got %+v", references.entries)
	}
	options.DirectoryMode = "descriptive"
	descriptive, _, _ := buildS5cmdFileInfo(oldURI, got, dest, nil, options)
	if descriptive.S5cmdManifestPath != old.S5cmdManifestPath {
		t.Fatalf("historical metadata should use UIDs when descriptive fields are absent, got %q", descriptive.S5cmdManifestPath)
	}
}

func TestIDCHistoricalRevisionWithNoStorageObjectsFails(t *testing.T) {
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("prefix") != "revision/" {
			t.Errorf("unexpected storage prefix: %q", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))
	}))
	defer storage.Close()
	client := s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String(storage.URL),
		UsePathStyle: true, Credentials: aws.AnonymousCredentials{}})
	file := &FileInfo{DownloadURL: "s3://idc-open-data/revision/*"}
	err := file.downloadFromS3(context.Background(), t.TempDir(), &Options{S3Client: client}, nil)
	if err == nil || !strings.Contains(err.Error(), "no objects remain") {
		t.Fatalf("empty storage prefix must fail, got %v", err)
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
	if !slices.Equal(batchSizes, []int{200, 200, 51, 51}) {
		t.Fatalf("unexpected batch sizes: %v", batchSizes)
	}
}

func TestLegacyManifestPrefersIDCBeforeNBIA(t *testing.T) {
	const (
		currentUID = "1.2.3"
		historyUID = "1.2.4"
		missingUID = "1.2.5"
		currentURI = "s3://idc-open-data/current/*"
		revision   = "5c265262-b357-4636-8c3f-7279646c17fe"
		historyURI = "s3://idc-open-data/" + revision + "/*"
	)
	for _, historyStatus := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(historyStatus), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					SQL    string
					Params []string
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
				}
				row := SeriesMetadata{SeriesInstanceUID: currentUID, SeriesAWSURL: currentURI}
				if strings.Contains(request.SQL, "FROM prior_versions_index WHERE") {
					if !slices.Equal(request.Params, []string{historyUID, missingUID}) ||
						!strings.Contains(request.SQL, "PARTITION BY SeriesInstanceUID") ||
						!strings.Contains(request.SQL, "ORDER BY max_idc_version DESC") {
						t.Errorf("expected newest historical revision for unmatched UIDs: %+v", request)
					}
					if historyStatus != http.StatusOK {
						w.WriteHeader(historyStatus)
						return
					}
					row = SeriesMetadata{SeriesInstanceUID: historyUID, SeriesAWSURL: historyURI, CRDCSeriesUUID: revision}
				} else if !slices.Equal(request.Params, []string{currentUID, historyUID, missingUID}) {
					t.Errorf("unexpected current UID selection: %v", request.Params)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"rows": []SeriesMetadata{row}, "row_count": 1, "truncated": false})
			}))
			defer server.Close()

			dir := t.TempDir()
			manifest := filepath.Join(dir, "legacy.tcia")
			if err := os.WriteFile(manifest, []byte(strings.Join([]string{currentUID, historyUID, missingUID}, "\n")), 0600); err != nil {
				t.Fatal(err)
			}
			jobs, _, fallback, err := decodeS5cmd(context.Background(), server.Client(), manifest, dir, nil,
				Callbacks{}, &Options{idcRESTURL: server.URL})
			if historyStatus != http.StatusOK {
				if err == nil || !strings.Contains(err.Error(), "historical IDC series") || len(fallback) != 0 {
					t.Fatalf("expected a history error without NBIA fallback, got %v with fallback %v", err, fallback)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(fallback, []string{missingUID}) {
				t.Fatalf("unexpected NBIA fallback: %v", fallback)
			}
			if len(jobs) != 2 || jobs[0].OriginalS5cmdURI != currentURI || jobs[1].OriginalS5cmdURI != historyURI ||
				!strings.HasSuffix(jobs[1].S5cmdManifestPath, "--"+revision) {
				t.Fatalf("expected current and retained IDC jobs, got %+v", jobs)
			}
		})
	}
}
