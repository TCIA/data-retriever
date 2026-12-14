package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBoundedCroissantSmokeManifests(t *testing.T) {
	root := filepath.Join(repoRootFromManifestTest(t), "test-manifests", "croissant")
	cases := map[string]int{
		"4d-lung.open-manifest.croissant.jsonld":                         1,
		"breast-cancer-screening-dbt.noncommercial.croissant.jsonld":     1,
		"cmb-aml.radiology-pathology-external-clinical.croissant.jsonld": 2,
		"hnscc.mixed-access.croissant.jsonld":                            1,
		"hnscc-mif-mihc-comparison.croissant.jsonld":                     2,
		"saros.analysis-result-nifti-derived.croissant.jsonld":           1,
	}
	paths, err := filepath.Glob(filepath.Join(root, "*.jsonld"))
	if err != nil || len(paths) != len(cases) {
		t.Fatalf("all runnable Croissant documents must have a bounded expansion test: %v (%d files)", err, len(paths))
	}
	for name, count := range cases {
		t.Run(name, func(t *testing.T) {
			doc, err := readCroissantDocument(filepath.Join(root, name))
			if err != nil {
				t.Fatal(err)
			}
			objects := croissantFileObjects(doc)
			recordSets := croissantSlice(doc["recordSet"])
			if len(recordSets) != len(objects) {
				t.Fatal("expected one catalog download record per FileObject")
			}
			for _, raw := range recordSets {
				recordSet := croissantMap(raw)
				id := croissantString(recordSet["@id"])
				rows := croissantSlice(recordSet["data"])
				if len(rows) != 1 || len(croissantRecordSetFileObjectIDs(recordSet)) != 0 {
					t.Fatalf("%s must describe a download with one inline record and no CSV field mappings", id)
				}
				row := croissantMap(rows[0])
				object := objects[croissantString(row[id+"/file_object_id"])]
				if object == nil || row[id+"/download_url"] != object["contentUrl"] {
					t.Fatalf("%s must refer to its bounded FileObject", id)
				}
			}
			inventories := make(map[string][]byte)
			for _, object := range objects {
				name := croissantString(object["name"])
				body, err := os.ReadFile(filepath.Join(root, "records", name))
				if err != nil {
					t.Fatal(err)
				}
				if filepath.Ext(name) == ".tcia" {
					series, err := parseLegacyTCIASeriesIDs(bytes.NewReader(body))
					if err != nil || len(series) != 1 {
						t.Fatalf("%s must contain one series: %v", name, err)
					}
				} else {
					rows, err := csv.NewReader(bytes.NewReader(body)).ReadAll()
					if err != nil || len(rows) < 2 || len(rows) > 3 {
						t.Fatalf("%s must have 1–2 data rows: %v", name, err)
					}
				}
				inventories[croissantString(object["contentUrl"])] = body
				if croissantString(object["sha256"]) != fmt.Sprintf("%x", sha256.Sum256(body)) || croissantString(object["contentSize"]) != fmt.Sprintf("%d B", len(body)) {
					t.Fatal("bounded inventory hash or byte size is stale")
				}
			}
			client := &http.Client{Transport: croissantRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				// IDC series are resolved through the scoped IDC REST lookup.
				if resp, ok := fakeIDCRESTResponse(req, func(uid string) *SeriesMetadata {
					return &SeriesMetadata{
						SeriesInstanceUID: uid,
						SeriesAWSURL:      "s3://idc-open-data/smoke-" + strings.ReplaceAll(uid, ".", "-") + "/*",
						CollectionID:      "smoke",
					}
				}); ok {
					return resp, nil
				}
				body, ok := inventories[req.URL.String()]
				if !ok {
					return nil, fmt.Errorf("unexpected live or unbounded request: %s", req.URL)
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body)), Request: req}, nil
			})}
			output := t.TempDir()
			if err := os.MkdirAll(filepath.Join(output, "metadata"), 0755); err != nil {
				t.Fatal(err)
			}
			files, err := decodeCroissant(context.Background(), filepath.Join(root, name), client, &Options{Output: output}, Callbacks{}, map[string]string{})
			if err != nil {
				t.Fatal(err)
			}
			for _, file := range files {
				if file.DRSURI != "" && file.LicenseURI != "https://www.cancerimagingarchive.net/nih-controlled-data-access-policy/" {
					t.Fatalf("controlled component policy lost: %q", file.LicenseURI)
				}
			}
			if len(files) != count {
				t.Fatalf("expected %d bounded payloads, got %d", count, len(files))
			}
		})
	}
}
