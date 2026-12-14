package app

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestContentURLDownloadsFromCSVAndCroissant(t *testing.T) {
	const doi = "10.25737/SZ96-ZG60"
	const license = "https://creativecommons.org/licenses/by/4.0/"
	const objectURI = "s3://example/a/scan.dcm"
	var manifest string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/manifest.csv":
			_, _ = fmt.Fprint(w, manifest)
		case "/a/scan.dcm", "/b/scan.dcm":
			_, _ = fmt.Fprint(w, r.URL.Path)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client := &http.Client{Transport: controlledRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != strings.TrimPrefix(server.URL, "https://") {
			return nil, fmt.Errorf("unexpected external request to %s", req.URL.Host)
		}
		return server.Client().Transport.RoundTrip(req)
	})}
	manifest = "contentUrl,objectUri,SeriesInstanceUID,DatasetDOI,LicenseURI,sizeBytes,imageUrl,drs_uri\n" +
		fmt.Sprintf("%s/a/scan.dcm?example=1,%s,1.2.3.4,%s,%s,11,https://unused.example/a,ignored\n", server.URL, objectURI, doi, license) +
		fmt.Sprintf("%s/b/scan.dcm,,1.2.3.4,%s,%s,11,https://unused.example/b,ignored\n", server.URL, doi, license)

	csvPath := writeTempCSV(t, manifest)
	croissantPath := filepath.Join(t.TempDir(), "example.croissant.jsonld")
	croissant := fmt.Sprintf(`{
		"@type":"sc:Dataset","name":"SAROS fixture",
		"@id":"https://doi.org/%s",
		"distribution":[{"@type":"cr:FileObject","@id":"files","name":"manifest.csv","contentUrl":"%s/manifest.csv","encodingFormat":"text/csv"}],
		"recordSet":[{"@type":"cr:RecordSet","@id":"records","name":"Files","key":{"@id":"records/contentUrl"},
			"field":[{"@id":"records/contentUrl","name":"contentUrl","source":{"fileObject":{"@id":"files"},"extract":{"column":"contentUrl"}}}]}]
	}`, doi, server.URL)
	if err := os.WriteFile(croissantPath, []byte(croissant), 0600); err != nil {
		t.Fatal(err)
	}
	plan, err := InspectCroissantManifest(croissantPath)
	if err != nil || len(plan.Items) != 1 || !plan.Items[0].Supported || !plan.Items[0].SelectedByDefault {
		t.Fatalf("expected a selectable Croissant component, got %+v, err %v", plan, err)
	}

	for _, input := range []string{csvPath, croissantPath} {
		t.Run(filepath.Base(input), func(t *testing.T) {
			out := t.TempDir()
			options := &Options{
				Input: input, Output: out, Concurrent: 2, SharedHTTPClient: client,
				RetryDelay: time.Millisecond, InterimUpdateInterval: time.Millisecond,
				metadataResolver: &downloadMetadataResolver{client: client, baseURL: server.URL},
			}
			summary, err := Run(context.Background(), options, Callbacks{})
			if err != nil || summary.Downloaded != 2 || summary.Failed != 0 {
				t.Fatalf("expected two downloads, got %+v, err %v", summary, err)
			}
			var payloads []string
			err = filepath.WalkDir(out, func(path string, entry fs.DirEntry, err error) error {
				if err != nil || entry.Name() != "scan.dcm" {
					return err
				}
				body, err := os.ReadFile(path)
				if err == nil {
					payloads = append(payloads, string(body))
				}
				return err
			})
			slices.Sort(payloads)
			if err != nil || !slices.Equal(payloads, []string{"/a/scan.dcm", "/b/scan.dcm"}) {
				t.Fatalf("unexpected payloads %q, err %v", payloads, err)
			}
			metadata, err := os.ReadFile(filepath.Join(out, "metadata", "metadata.csv"))
			if err != nil {
				t.Fatal(err)
			}
			rows, err := csv.NewReader(strings.NewReader(string(metadata))).ReadAll()
			if err != nil || len(rows) != 3 {
				t.Fatalf("expected two metadata rows, got %q, err %v", rows, err)
			}
			for column, expected := range map[string]string{"SourceSeriesInstanceUID": "1.2.3.4", "DatasetDOI": strings.ToLower(doi), "LicenseURI": license} {
				index := slices.Index(rows[0], column)
				if index < 0 || !strings.EqualFold(rows[1][index], expected) || !strings.EqualFold(rows[2][index], expected) {
					t.Errorf("expected %s %q in both rows, got %q", column, expected, rows)
				}
			}
			index := slices.Index(rows[0], "ObjectURI")
			if index < 0 || rows[1][index] != objectURI || rows[2][index] != "" {
				t.Errorf("expected only the supplied object URI, got %q", rows)
			}
		})
	}
}

func TestContentURLDescriptivePathsWithMatchingShortIDs(t *testing.T) {
	// These two URLs have identical five-character suffixes in their generated IDs.
	manifest := "contentUrl,downloadID,WordPressDownloadID\n" +
		"https://example.org/1108/same%20name.tif,41371,\n" +
		"https://example.org/1592/same%20name.tif,,41371\n"
	files, err := decodeSpreadsheet(writeTempCSV(t, manifest))
	if err != nil || len(files) != 2 {
		t.Fatalf("expected two direct-file jobs, got %d, err %v", len(files), err)
	}
	if tailUIDSegment(files[0].SeriesInstanceUID) != tailUIDSegment(files[1].SeriesInstanceUID) {
		t.Fatal("test URLs no longer exercise a short ID collision")
	}

	out := t.TempDir()
	options := &Options{DirectoryMode: "descriptive"}
	paths := make(map[string]bool)
	for _, file := range files {
		if file.FileName != "same name.tif" || file.WordPressDownloadID != "41371" {
			t.Fatalf("unexpected decoded filename or download ID: %q, %q", file.FileName, file.WordPressDownloadID)
		}
		folder := file.DcimFiles(out, options)
		if !strings.HasSuffix(filepath.Base(folder), file.SeriesInstanceUID) {
			t.Errorf("expected full file ID in output directory %q", folder)
		}
		path := filepath.Join(folder, file.FileName)
		if paths[path] {
			t.Fatalf("two direct-file jobs use the same output path: %s", path)
		}
		paths[path] = true
	}
}

func TestContentURLManifestValidation(t *testing.T) {
	for _, test := range []struct{ name, text, expected string }{
		{"URI only", "objectUri\ns3://bucket/object\n", "column found"},
		{"URI as contentUrl", "contentUrl\ngs://bucket/object\n", "CSV record 2: contentUrl must be"},
		{"HTTP", "contentUrl\nhttp://example.invalid/file\n", "CSV record 2: contentUrl must be"},
		{"missing URL with series", "SeriesInstanceUID,contentUrl\n1.2.3\n", "CSV record 2: contentUrl must be"},
		{"duplicate URL", "contentUrl\nhttps://example.invalid/file\nhttps://example.invalid/file\n", "CSV record 3: duplicate contentUrl"},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := writeTempCSV(t, test.text)
			files, _, err := decodeInputFile(context.Background(), path, nil, &Options{}, Callbacks{}, nil)
			if err == nil || !strings.Contains(err.Error(), test.expected) || len(files) != 0 {
				t.Fatalf("expected %q and no jobs, got %v, %v", test.expected, files, err)
			}
		})
	}
}

func TestLegacySeriesManifestsKeepDICOMRouting(t *testing.T) {
	const uid = "1.2.3"
	manifest := writeTempCSV(t, "SeriesInstanceUID,imageUrl\n"+uid+",https://example.invalid/one\n,https://example.invalid/two\n")
	croissantPath := filepath.Join(t.TempDir(), "legacy.croissant.jsonld")
	croissant := `{"@type":"sc:Dataset","name":"Legacy series fixture","recordSet":[{"@id":"legacy","data":[{"download_url":"https://example.invalid/legacy.tcia","download_artifact_role":"manifest","access_mechanism":"TCIA Data Retriever"}]}]}`
	if err := os.WriteFile(croissantPath, []byte(croissant), 0600); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: controlledRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		// The series is absent from IDC, so it must use the TCIA/NBIA route.
		if resp, ok := fakeIDCRESTResponse(req, nil); ok {
			return resp, nil
		}
		var body string
		switch req.URL.String() {
		case "https://example.invalid/legacy.tcia":
			body = "ListOfSeriesToDownload=\n" + uid + "\n"
		case MetaUrl:
			if err := req.ParseForm(); err != nil || req.Form.Get("list") != uid {
				t.Errorf("unexpected DICOM metadata request: %v, err %v", req.Form, err)
			}
			body = "SeriesInstanceUID,Collection\n" + uid + ",TEST\n"
		default:
			return nil, fmt.Errorf("unexpected request to %s", req.URL)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
	})}
	for _, input := range []string{manifest, croissantPath} {
		t.Run(filepath.Base(input), func(t *testing.T) {
			options := &Options{Output: t.TempDir()}
			if err := createMetadataDir(options.Output); err != nil {
				t.Fatal(err)
			}
			files, _, err := decodeInputFile(context.Background(), input, client, options, Callbacks{}, nil)
			if err != nil || len(files) != 1 || files[0].SeriesInstanceUID != uid || files[0].DownloadURL != "" {
				t.Fatalf("expected only the DICOM series route, got files %v, err %v", files, err)
			}
		})
	}
}
