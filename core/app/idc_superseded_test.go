package app

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	sharedInstance  = "11111111-1111-4111-8111-111111111111.dcm"
	changedInstance = "22222222-2222-4222-8222-222222222222.dcm"
	newInstance     = "33333333-3333-4333-8333-333333333333.dcm"
)

var supersededTime = time.Date(2026, 12, 14, 14, 30, 0, 0, time.UTC)

func writeTestFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

func TestMoveSupersededIDCFilesMovesOnlyEarlierVersionInstances(t *testing.T) {
	series := filepath.Join(t.TempDir(), "1.2.3")
	if err := os.Mkdir(series, 0755); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(series, sharedInstance), "shared")
	writeTestFile(t, filepath.Join(series, changedInstance), "old")
	writeTestFile(t, filepath.Join(series, "notes.txt"), "user file")
	writeTestFile(t, filepath.Join(series, newInstance+".tmp"), "partial")
	current := map[string]struct{}{sharedInstance: {}, newInstance: {}}

	dest, moved, err := moveSupersededIDCFiles(series, current, supersededTime)
	if err != nil {
		t.Fatal(err)
	}
	if moved != 1 || dest != series+"--superseded-20261214-143000" {
		t.Fatalf("expected one file moved to the timestamped folder, got %d to %q", moved, dest)
	}
	if got := dirNames(t, dest); !slices.Equal(got, []string{changedInstance}) {
		t.Fatalf("superseded folder holds %v", got)
	}
	want := []string{sharedInstance, newInstance + ".tmp", "notes.txt"}
	slices.Sort(want)
	if got := dirNames(t, series); !slices.Equal(got, want) {
		t.Fatalf("series folder holds %v, want %v", got, want)
	}

	// Running again finds nothing left to move.
	if dest, moved, err := moveSupersededIDCFiles(series, current, supersededTime); err != nil || moved != 0 || dest != "" {
		t.Fatalf("second pass should be a no-op, got %q %d %v", dest, moved, err)
	}
}

func TestMoveSupersededIDCFilesIgnoresMissingFolder(t *testing.T) {
	dest, moved, err := moveSupersededIDCFiles(filepath.Join(t.TempDir(), "absent"), nil, supersededTime)
	if err != nil || moved != 0 || dest != "" {
		t.Fatalf("missing folder should be a no-op, got %q %d %v", dest, moved, err)
	}
}

func TestNewSupersededDirAddsCounterWhenNameIsTaken(t *testing.T) {
	series := filepath.Join(t.TempDir(), "1.2.3")
	first, err := newSupersededDir(series, supersededTime)
	if err != nil {
		t.Fatal(err)
	}
	second, err := newSupersededDir(series, supersededTime)
	if err != nil {
		t.Fatal(err)
	}
	if second != first+"-2" {
		t.Fatalf("expected %q, got %q", first+"-2", second)
	}
}

func TestIDCVersionReportCountsSeriesAndFiles(t *testing.T) {
	var lines []string
	report := &idcVersionReport{emit: func(line string) { lines = append(lines, line) }}
	if report.summary() != "" {
		t.Fatal("an empty report must not print a summary")
	}
	report.record("series a", 2)
	report.record("series b", 3)
	if !slices.Equal(lines, []string{"series a", "series b"}) {
		t.Fatalf("unexpected lines %v", lines)
	}
	summary := report.summary()
	if !strings.Contains(summary, "updated 2 previously downloaded series") || !strings.Contains(summary, "5 files") {
		t.Fatalf("unexpected summary %q", summary)
	}
	var nilReport *idcVersionReport
	nilReport.record("no report attached", 1) // must not panic
	if nilReport.summary() != "" {
		t.Fatal("a nil report has no summary")
	}
}

// fakeIDCBucket serves a ListObjectsV2 response and object bodies for one
// series-version prefix in the idc-open-data bucket.
func fakeIDCBucket(t *testing.T, prefix string, objects map[string]string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") == "2" {
			if r.URL.Query().Get("prefix") != prefix {
				t.Errorf("unexpected list prefix %q", r.URL.Query().Get("prefix"))
			}
			var body strings.Builder
			body.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
			names := make([]string, 0, len(objects))
			for name := range objects {
				names = append(names, name)
			}
			slices.Sort(names)
			for _, name := range names {
				fmt.Fprintf(&body, `<Contents><Key>%s%s</Key><Size>%d</Size></Contents>`, prefix, name, len(objects[name]))
			}
			body.WriteString(`</ListBucketResult>`)
			_, _ = w.Write([]byte(body.String()))
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/idc-open-data/"+prefix)
		content, ok := objects[name]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(content)-1, len(content)))
		w.Header().Set("Content-Length", fmt.Sprint(len(content)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte(content))
	}))
}

func TestDownloadFromS3SetsAsideFilesFromAnEarlierIDCVersion(t *testing.T) {
	const prefix = "44444444-4444-4444-8444-444444444444/"
	objects := map[string]string{sharedInstance: "shared", newInstance: "current"}
	storage := fakeIDCBucket(t, prefix, objects)
	defer storage.Close()
	client := s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String(storage.URL),
		UsePathStyle: true, Credentials: aws.AnonymousCredentials{}})

	series := filepath.Join(t.TempDir(), "collection", "patient", "1.2.840.1", "1.2.840.1.2")
	if err := os.MkdirAll(series, 0755); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(series, sharedInstance), "shared")
	writeTestFile(t, filepath.Join(series, changedInstance), "earlier version")

	var lines []string
	report := &idcVersionReport{emit: func(line string) { lines = append(lines, line) }}
	file := &FileInfo{
		DownloadURL:       "s3://idc-open-data/" + prefix + "*",
		SeriesInstanceUID: "1.2.840.1.2",
		S5cmdManifestPath: series,
	}
	if err := file.doDownload(context.Background(), series, nil, &Options{S3Client: client, idcVersions: report}, nil, nil, nil); err != nil {
		t.Fatal(err)
	}

	want := []string{sharedInstance, newInstance}
	slices.Sort(want)
	if got := dirNames(t, series); !slices.Equal(got, want) {
		t.Fatalf("series folder should hold exactly the current version, got %v", got)
	}
	siblings, err := filepath.Glob(series + "--superseded-*")
	if err != nil || len(siblings) != 1 {
		t.Fatalf("expected one superseded folder, got %v (%v)", siblings, err)
	}
	if got := dirNames(t, siblings[0]); !slices.Equal(got, []string{changedInstance}) {
		t.Fatalf("superseded folder holds %v", got)
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "1.2.840.1.2") || !strings.Contains(lines[0], "moved 1 files") {
		t.Fatalf("expected one report line for the series, got %v", lines)
	}

	// A second run over the now-current folder moves nothing and reports nothing.
	if err := file.doDownload(context.Background(), series, nil, &Options{S3Client: client, idcVersions: report}, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if siblings, _ := filepath.Glob(series + "--superseded-*"); len(siblings) != 1 || len(lines) != 1 {
		t.Fatalf("re-running a current series must not move anything, got %v and %v", siblings, lines)
	}
}

func TestDownloadFromS3LeavesNonManifestS3TargetsAlone(t *testing.T) {
	const prefix = "55555555-5555-4555-8555-555555555555/"
	storage := fakeIDCBucket(t, prefix, map[string]string{newInstance: "current"})
	defer storage.Close()
	client := s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String(storage.URL),
		UsePathStyle: true, Credentials: aws.AnonymousCredentials{}})
	output := t.TempDir()
	writeTestFile(t, filepath.Join(output, changedInstance), "unrelated file in a shared output folder")
	file := &FileInfo{DownloadURL: "s3://idc-open-data/" + prefix + "*"}
	if err := file.downloadFromS3(context.Background(), output, &Options{S3Client: client}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(output, changedInstance)); err != nil {
		t.Fatalf("a download without a series folder must not move other files: %v", err)
	}
}
