package app

import (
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
	var indexedUIDs []string
	for _, name := range []string{"4d-lung.csv", "dbt.csv", "cmb-aml-idc.csv"} {
		uids, err := getSeriesInstanceUIDsFromSpreadsheet(filepath.Join(root, "records", name))
		if err != nil {
			t.Fatal(err)
		}
		indexedUIDs = append(indexedUIDs, uids...)
	}
	index := mockIDCIndex(t, indexedUIDs)
	for name, count := range cases {
		t.Run(name, func(t *testing.T) {
			doc, err := readCroissantDocument(filepath.Join(root, name))
			if err != nil {
				t.Fatal(err)
			}
			inventories := make(map[string][]byte)
			for _, object := range croissantFileObjects(doc) {
				body, err := os.ReadFile(filepath.Join(root, "records", croissantString(object["name"])))
				if err != nil {
					t.Fatal(err)
				}
				rows, err := csv.NewReader(strings.NewReader(string(body))).ReadAll()
				if err != nil || len(rows) < 2 || len(rows) > 3 {
					t.Fatalf("inventory must have 1–2 data rows: %v", err)
				}
				inventories[croissantString(object["contentUrl"])] = body
				if croissantString(object["sha256"]) != fmt.Sprintf("%x", sha256.Sum256(body)) || croissantString(object["contentSize"]) != fmt.Sprintf("%d B", len(body)) {
					t.Fatal("bounded inventory hash or byte size is stale")
				}
			}
			client := &http.Client{Transport: croissantRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if response, ok := mockIDCIndexResponse(req, index); ok {
					return response, nil
				}
				body, ok := inventories[req.URL.String()]
				if !ok {
					return nil, fmt.Errorf("unexpected live or unbounded request: %s", req.URL)
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(body))), Header: http.Header{"Content-Type": []string{"text/csv"}}, Request: req}, nil
			})}
			output := t.TempDir()
			if err := os.MkdirAll(filepath.Join(output, "metadata"), 0755); err != nil {
				t.Fatal(err)
			}
			files, err := decodeCroissant(context.Background(), filepath.Join(root, name), client, &Options{Output: output, idcIndexCacheDir: t.TempDir()}, Callbacks{}, map[string]string{})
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
