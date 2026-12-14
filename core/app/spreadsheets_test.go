package app

import (
	"context"
	"encoding/csv"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func writeTempCSV(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "manifest.csv")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write csv: %v", err)
	}

	return path
}

func TestDecodeSpreadsheetAcceptsGUIDAliases(t *testing.T) {
	tests := []struct {
		name   string
		header string
	}{
		{name: "uppercase guid", header: "GUID"},
		{name: "lowercase guid", header: "guid"},
		{name: "file guid alias", header: "file_guid"},
		{name: "drs guid alias", header: "drs guid"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			csvBody := fmt.Sprintf("%s,participant id,name\ndg.4DFC/e0ae9672-7d35-4f85-a05e-68735c6bad95,PT-1,example.dcm\n", tc.header)
			path := writeTempCSV(t, csvBody)

			files, err := decodeSpreadsheet(path)
			if err != nil {
				t.Fatalf("decodeSpreadsheet returned error: %v", err)
			}
			if len(files) != 1 {
				t.Fatalf("expected 1 decoded row, got %d", len(files))
			}

			if files[0].DRSURI != "drs://nci-crdc.datacommons.io/dg.4DFC/e0ae9672-7d35-4f85-a05e-68735c6bad95" {
				t.Fatalf("unexpected DRS URI: %q", files[0].DRSURI)
			}
			if files[0].PatientID != "PT-1" {
				t.Fatalf("expected participant id alias to populate PatientID, got %q", files[0].PatientID)
			}
		})
	}
}

func TestDecodeSpreadsheetSupportsLegacyDRSAliases(t *testing.T) {
	tests := []struct {
		name   string
		header string
	}{
		{name: "drs uri", header: "drs_uri"},
		{name: "file id", header: "file_id"},
		{name: "access", header: "access"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			csvBody := fmt.Sprintf("%s,subject,studyid\ndg.4DFC/series-1,SUBJ-1,STUDY-1\n", tc.header)
			path := writeTempCSV(t, csvBody)

			files, err := decodeSpreadsheet(path)
			if err != nil {
				t.Fatalf("decodeSpreadsheet returned error: %v", err)
			}
			if len(files) != 1 {
				t.Fatalf("expected 1 decoded row, got %d", len(files))
			}

			if files[0].PatientID != "SUBJ-1" {
				t.Fatalf("expected subject alias to map to PatientID, got %q", files[0].PatientID)
			}
			if files[0].StudyID != "STUDY-1" {
				t.Fatalf("expected studyid to map to StudyID, got %q", files[0].StudyID)
			}
		})
	}
}

func TestDecodeSpreadsheetToleratesTrailingDelimiterOnDataRow(t *testing.T) {
	csvBody := strings.Join([]string{
		"GUID,name,collection",
		"dg.4DFC/series-one,one.dcm,COLL,",
		"dg.4DFC/series-two,two.dcm,COLL",
		"",
	}, "\n")
	path := writeTempCSV(t, csvBody)

	files, err := decodeSpreadsheet(path)
	if err != nil {
		t.Fatalf("decodeSpreadsheet returned error: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("expected 2 decoded rows, got %d", len(files))
	}

	if files[0].SeriesInstanceUID != "series-one" || files[1].SeriesInstanceUID != "series-two" {
		t.Fatalf("unexpected series IDs: %q, %q", files[0].SeriesInstanceUID, files[1].SeriesInstanceUID)
	}
}

func TestDecodeSpreadsheetMissingRequiredColumns(t *testing.T) {
	path := writeTempCSV(t, "foo,bar\n1,2\n")

	_, err := decodeSpreadsheet(path)
	if err == nil {
		t.Fatalf("expected an error for missing required columns")
	}
	if !strings.Contains(err.Error(), "no 'drs_uri', 'imageUrl', 'SeriesInstanceUID', or 'Series UID' column found") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRunDirectSpreadsheetWritesMergedMetadata(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("payload"))
	}))
	defer srv.Close()

	manifestPath := writeTempCSV(t, fmt.Sprintf(
		"imageUrl,collection,patient_id,filename\n%s/file.bin,TEST,P-1,file.bin\n",
		srv.URL,
	))
	outputDir := t.TempDir()
	options := &Options{
		metadataResolver:      &downloadMetadataResolver{client: srv.Client(), baseURL: srv.URL},
		Input:                 manifestPath,
		Output:                outputDir,
		Concurrent:            1,
		MaxConnsPerHost:       1,
		MaxRetries:            0,
		RequestDelay:          0,
		RetryDelay:            time.Millisecond,
		InterimUpdateInterval: time.Millisecond,
		HTTPVersion:           HTTPVersion1_1,
	}

	summary, err := Run(context.Background(), options, Callbacks{})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if summary.Downloaded != 1 || summary.Failed != 0 {
		t.Fatalf("unexpected summary: %+v", summary)
	}

	metadataPath := filepath.Join(outputDir, "metadata", "metadata.csv")
	content, err := os.ReadFile(metadataPath)
	if err != nil {
		t.Fatalf("expected merged metadata CSV: %v", err)
	}
	if !strings.Contains(string(content), "completion_status") || !strings.Contains(string(content), StatusSuccess) {
		t.Fatalf("metadata CSV does not contain successful completion status:\n%s", content)
	}
	rows, err := csv.NewReader(strings.NewReader(string(content))).ReadAll()
	if err != nil || len(rows) != 2 || slices.Contains(rows[0], "SeriesInstanceUID") || !slices.Contains(rows[0], downloadItemIDColumn) {
		t.Fatalf("direct URL metadata labeled as a DICOM series: %q (%v)", rows, err)
	}
	if _, err := os.Stat(filepath.Join(outputDir, "metadata", "completion_status.csv")); !os.IsNotExist(err) {
		t.Fatalf("completion status sidecar should be removed after merge, err=%v", err)
	}
}

func TestMixedDownloadMetadataKeepsSeriesUIDsAndFileIDsSeparate(t *testing.T) {
	root := t.TempDir()
	metadataDir := filepath.Join(root, "metadata")
	if err := os.Mkdir(metadataDir, 0700); err != nil {
		t.Fatal(err)
	}
	metaPath := filepath.Join(metadataDir, "metadata.csv")
	files := []*FileInfo{
		{SeriesInstanceUID: "image_189", DownloadURL: "https://example.org/image_189.tif"},
		{SeriesInstanceUID: "1.2.3"},
		{SeriesInstanceUID: "obj-456", DRSURI: "drs://example.org/obj-456"},
	}
	if err := WriteAllMetadataToCSV(files, metaPath); err != nil {
		t.Fatal(err)
	}
	status := "SeriesInstanceUID,completion_status\n1.2.3,success\nobj-456,incomplete\nimage_189,success\n"
	if err := os.WriteFile(filepath.Join(metadataDir, "completion_status.csv"), []byte(status), 0600); err != nil {
		t.Fatal(err)
	}
	if err := MergeCompletionStatus(root); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(strings.NewReader(string(body))).ReadAll()
	if err != nil || len(rows) != 4 {
		t.Fatalf("unexpected metadata CSV: %q (%v)", rows, err)
	}
	uid := slices.Index(rows[0], "SeriesInstanceUID")
	item := slices.Index(rows[0], downloadItemIDColumn)
	completion := slices.Index(rows[0], "completion_status")
	if uid < 0 || item < 0 || completion < 0 {
		t.Fatalf("missing identifier or status columns: %q", rows[0])
	}
	want := [][3]string{{"", "image_189", "success"}, {"1.2.3", "", "success"}, {"", "obj-456", "incomplete"}}
	for i, row := range rows[1:] {
		if got := [3]string{row[uid], row[item], row[completion]}; got != want[i] {
			t.Errorf("row %d identifiers and status: got %q, want %q", i+1, got, want[i])
		}
	}
}
