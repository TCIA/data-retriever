package app

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const idcIndexURL = "https://storage.googleapis.com/idc-index-data-artifacts/current/release_artifacts/"

// Keep the validator and the Parquet bytes in one file so an interruption or
// concurrent run cannot associate an old index with a new validator.
func openIDCIndex(ctx context.Context, client *http.Client, url, path, label string, report func(string)) (*os.File, *io.SectionReader, error) {
	cached, err := os.Open(path)
	var cachedData *io.SectionReader
	var etag string
	if err == nil {
		defer func() {
			if cached != nil {
				_ = cached.Close()
			}
		}()
		header, readErr := bufio.NewReader(cached).ReadSlice('\n')
		if stat, statErr := cached.Stat(); readErr == nil && statErr == nil && stat.Size() > int64(len(header)) {
			cachedData = io.NewSectionReader(cached, int64(len(header)), stat.Size()-int64(len(header)))
			if validParquetEnvelope(cachedData) {
				etag = strings.TrimSpace(string(header))
			}
		}
	}

	report(fmt.Sprintf("Checking IDC %s index…", label))
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Cache-Control", "no-cache")
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	headerTimer := time.AfterFunc(15*time.Second, cancel)
	resp, err := client.Do(req)
	if !headerTimer.Stop() && err != nil {
		return nil, nil, fmt.Errorf("IDC did not respond within 15 seconds")
	}
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified && etag != "" {
		f := cached
		cached = nil
		return f, cachedData, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("IDC returned %s", resp.Status)
	}

	// Close the old handle before replacement, including on Windows.
	if cached != nil {
		_ = cached.Close()
		cached = nil
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".idc-index-*")
	if err != nil {
		return nil, nil, err
	}
	tempPath := f.Name()
	defer os.Remove(tempPath)
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()

	headerSize, err := fmt.Fprintln(f, resp.Header.Get("ETag"))
	if err != nil {
		return nil, nil, err
	}
	report(fmt.Sprintf("Downloading IDC %s index…", label))
	lastReport := time.Now()
	progress := newProgressReader(resp.Body, resp.ContentLength, func(_ float64, received, total int64) {
		if time.Since(lastReport) < 500*time.Millisecond && received != total {
			return
		}
		lastReport = time.Now()
		if total > 0 {
			report(fmt.Sprintf("Downloading IDC %s index · %.1f / %.1f MB", label, float64(received)/1e6, float64(total)/1e6))
		} else {
			report(fmt.Sprintf("Downloading IDC %s index · %.1f MB", label, float64(received)/1e6))
		}
	})
	n, err := io.Copy(f, progress)
	if err != nil {
		return nil, nil, err
	}
	if !validParquetEnvelope(io.NewSectionReader(f, int64(headerSize), n)) {
		return nil, nil, fmt.Errorf("IDC index download is incomplete or invalid")
	}
	if err := f.Close(); err != nil {
		return nil, nil, err
	}
	if err := os.Rename(tempPath, path); err != nil {
		return nil, nil, err
	}
	// Another process may replace the file between rename and open. Read the
	// offset from the file actually opened rather than from our response.
	f, err = os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	header, err := bufio.NewReader(f).ReadSlice('\n')
	if err != nil {
		return nil, nil, err
	}
	stat, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	result := f
	f = nil
	return result, io.NewSectionReader(result, int64(len(header)), stat.Size()-int64(len(header))), nil
}

func validParquetEnvelope(data *io.SectionReader) bool {
	if data.Size() < 12 {
		return false
	}
	var header, footer [4]byte
	_, headerErr := data.ReadAt(header[:], 0)
	_, footerErr := data.ReadAt(footer[:], data.Size()-4)
	return headerErr == nil && footerErr == nil && string(header[:]) == "PAR1" && footer == header
}
