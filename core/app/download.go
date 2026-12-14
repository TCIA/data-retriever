package app

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"hash"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	StatusSuccess = "success"

	tciaBatchSize         = 50 // series IDs per metadata request
	tciaConcurrentBatches = 3  // max concurrent metadata requests
	// tciaBatchTimeout bounds a single metadata batch request so an
	// unresponsive TCIA API fails that batch instead of blocking the whole
	// streaming download indefinitely.
	tciaBatchTimeout = 3 * time.Minute

	// downloadIdleTimeout cancels a download when no bytes have been
	// received for this long, so a stalled connection (socket open, server
	// gone quiet) eventually fails and frees the worker for a retry instead
	// of hanging forever. It resets on every byte received, so a slow but
	// healthy transfer of any size is never cut off by a wall-clock cap.
	downloadIdleTimeout = 10 * time.Minute
)

// ProgressFunc is a callback for reporting download progress.
// percent: 0-100, bytesDownloaded: number of bytes read so far, bytesTotal: total bytes if known (>0)
type ProgressFunc func(percent float64, bytesDownloaded int64, bytesTotal int64)

// progressReader wraps an io.Reader to report progress
type progressReader struct {
	reader       io.Reader
	total        int64
	read         int64
	onProgress   ProgressFunc
	lastReported float64
	lastBytes    int64
	lastTime     time.Time
}

func newProgressReader(r io.Reader, total int64, onProgress ProgressFunc) *progressReader {
	return &progressReader{
		reader:     r,
		total:      total,
		onProgress: onProgress,
		lastTime:   time.Now(),
	}
}

func (pr *progressReader) Read(p []byte) (int, error) {
	n, err := pr.reader.Read(p)
	if n > 0 && pr.onProgress != nil {
		pr.read += int64(n)
		var percent float64
		if pr.total > 0 {
			percent = float64(pr.read) / float64(pr.total) * 100
		} else {
			percent = 0
		}

		// Cap at 99% until actually complete to avoid overshoot
		if percent > 99 && err != io.EOF {
			percent = 99
		}

		now := time.Now()

		byteDelta := pr.read - pr.lastBytes
		shouldReport := err == io.EOF
		if !shouldReport {
			shouldReport = now.Sub(pr.lastTime) >= 200*time.Millisecond
		}
		if !shouldReport && byteDelta >= 256*1024 {
			shouldReport = true
		}
		if !shouldReport && pr.total > 0 && percent-pr.lastReported >= 0.1 {
			shouldReport = true
		}

		if shouldReport {
			// Emit progress to frontend including bytes
			pr.onProgress(percent, pr.read, pr.total)

			pr.lastReported = percent
			pr.lastBytes = pr.read
			pr.lastTime = now
		}
	}
	return n, err
}

// idleTimeoutReader wraps an io.Reader and cancels cancel if no byte is
// read within timeout. The timer resets on every read that returns data, so
// a slow-but-active transfer runs indefinitely while a stalled one (no bytes
// at all for timeout) is eventually aborted.
type idleTimeoutReader struct {
	r        io.Reader
	timeout  time.Duration
	timer    *time.Timer
	cancel   context.CancelFunc
	timedOut atomic.Bool
}

func newIdleTimeoutReader(r io.Reader, timeout time.Duration, cancel context.CancelFunc) *idleTimeoutReader {
	it := &idleTimeoutReader{r: r, timeout: timeout, cancel: cancel}
	it.timer = time.AfterFunc(timeout, func() {
		it.timedOut.Store(true)
		cancel()
	})
	return it
}

func (it *idleTimeoutReader) Read(p []byte) (int, error) {
	n, err := it.r.Read(p)
	if n > 0 {
		it.timer.Reset(it.timeout)
	}
	if err != nil && it.timedOut.Load() {
		return n, fmt.Errorf("connection stalled: no data received for %s", it.timeout)
	}
	return n, err
}

// Stop releases the idle timer. Call once the read loop is done, successful
// or not, so the timer doesn't fire a no-op cancel after the fact.
func (it *idleTimeoutReader) Stop() {
	it.timer.Stop()
}

// MetadataStats tracks metadata fetching progress
type MetadataStats struct {
	Total         int
	Fetched       int32
	Cached        int32
	Failed        int32
	StartTime     time.Time
	LastUpdate    time.Time
	CurrentSeries string
	Progress      func(ProgressUpdate)
	mu            sync.Mutex
}

type tciaCollectionManifest struct {
	Downloads tciaCollectionDownloads `xml:"Downloads"`
}

type tciaCollectionDownloads struct {
	URLs []string `xml:"URL"`
}

// updateMetadataProgress updates and displays metadata fetching progress
func (m *MetadataStats) updateProgress(action string, seriesID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Update current series
	m.CurrentSeries = seriesID

	switch action {
	case "fetched":
		m.Fetched++
	case "cached":
		m.Cached++
	case "failed":
		m.Failed++
	}

	completed := int(m.Fetched + m.Cached + m.Failed)
	if m.Progress != nil {
		m.Progress(ProgressUpdate{Kind: "metadata", Total: int32(m.Total), Fetched: m.Fetched, Cached: m.Cached, Failed: m.Failed})
		return
	}
	now := time.Now()

	// Update display at most once per 100ms or when complete
	if now.Sub(m.LastUpdate) < 100*time.Millisecond && completed != m.Total {
		return
	}
	m.LastUpdate = now

	if m.Total > 0 {
		percentage := float64(completed) * 100.0 / float64(m.Total)

		// Calculate ETA based on fetch rate
		elapsed := time.Since(m.StartTime)
		var eta string
		if m.Fetched > 0 && elapsed > 0 {
			rate := float64(m.Fetched) / elapsed.Seconds()
			remainingToFetch := float64(m.Total - int(m.Cached) - int(m.Fetched) - int(m.Failed))
			if remainingToFetch > 0 && rate > 0 {
				remainingTime := remainingToFetch / rate
				etaDuration := time.Duration(remainingTime * float64(time.Second))
				eta = fmt.Sprintf(" | ETA: %s", etaDuration.Round(time.Second))
			}
		}

		// Truncate series ID for display
		displayID := m.CurrentSeries
		if len(displayID) > 30 {
			displayID = displayID[:30] + "..."
		}

		// Clear line and print progress - identical format to download progress
		fmt.Fprintf(os.Stderr, "\r\033[K[%d/%d] %.1f%% | Fetched: %d | Cached: %d | Failed: %d%s | Current: %s",
			completed, m.Total, percentage,
			m.Fetched, m.Cached, m.Failed,
			eta, displayID)

		if completed == m.Total {
			fmt.Fprintf(os.Stderr, "\n")
		}
	}
}

var (
	dirMutex  sync.Mutex
	metaMutex sync.Mutex
	statusMu  sync.Mutex
)

// getMetadataCachePath returns the path for cached metadata
func getMetadataCachePath(output, seriesUID string) string {
	return filepath.Join(output, "metadata", fmt.Sprintf("%s.json", seriesUID))
}

// createMetadataDir creates the metadata directory if it doesn't exist
func createMetadataDir(output string) error {
	metaDir := filepath.Join(output, "metadata")
	if _, err := os.Stat(metaDir); os.IsNotExist(err) {
		return os.MkdirAll(metaDir, 0755)
	}
	return nil
}

// loadMetadataFromCache loads metadata from cache file
func loadMetadataFromCache(cachePath string) (*FileInfo, error) {
	data, err := os.ReadFile(cachePath)
	if err != nil {
		return nil, err
	}

	var info FileInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, err
	}

	return &info, nil
}

// saveMetadataToCache saves metadata to cache file
func saveMetadataToCache(info *FileInfo, cachePath string) error {
	metaMutex.Lock()
	defer metaMutex.Unlock()

	// Ensure directory exists
	dir := filepath.Dir(cachePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	// Write to temp file first for atomic operation
	tempFile := cachePath + ".tmp"
	data, err := json.MarshalIndent(info, "", "\t")
	if err != nil {
		return err
	}

	if err := os.WriteFile(tempFile, data, 0644); err != nil {
		return err
	}

	// Atomic rename
	return os.Rename(tempFile, cachePath)
}

// fetchSeriesMetadataWithRetry fetches metadata for a single series, retrying
// transient failures (timeouts, connection errors, bad responses) with
// exponential backoff using the same MaxRetries/RetryDelay knobs as file
// downloads. Authentication failures are not retried since resending the
// same request won't change the outcome; a cancelled parent context is
// likewise returned immediately rather than burning through retries.
func fetchSeriesMetadataWithRetry(ctx context.Context, seriesID string, httpClient *http.Client, options *Options, workerID int) ([]*FileInfo, error) {
	delay := options.RetryDelay

	var lastErr error
	for attempt := 0; attempt <= options.MaxRetries; attempt++ {
		if attempt > 0 {
			logger.Infof("[Meta Worker %d] Retrying metadata fetch for %s (attempt %d/%d) after %v delay", workerID, seriesID, attempt, options.MaxRetries, delay)
			time.Sleep(delay)
			delay *= 2 // Exponential backoff
		}

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		data := url.Values{}
		data.Set("list", seriesID)
		data.Set("format", "csv")

		req, err := http.NewRequest("POST", MetaUrl, strings.NewReader(data.Encode()))
		if err != nil {
			// Malformed request construction won't fix itself on retry.
			return nil, fmt.Errorf("failed to create request: %w", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		// Set timeout for metadata request
		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		req = req.WithContext(reqCtx)

		resp, err := doRequest(httpClient, req)
		cancel()
		if err != nil {
			lastErr = err
			logger.Warnf("[Meta Worker %d] Metadata request failed for %s (attempt %d/%d): %v", workerID, seriesID, attempt+1, options.MaxRetries+1, err)
			continue
		}

		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			status := resp.Status
			_ = resp.Body.Close()
			return nil, fmt.Errorf("authentication failed (status: %s); check your credentials and access to this restricted series", status)
		}

		content, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			lastErr = err
			logger.Warnf("[Meta Worker %d] Failed to read response for %s (attempt %d/%d): %v", workerID, seriesID, attempt+1, options.MaxRetries+1, err)
			continue
		}

		var files []*FileInfo
		// The API sometimes returns a single object instead of an array for a single series.
		// We need to handle both cases.
		if len(content) > 0 && content[0] == '[' {
			err = json.Unmarshal(content, &files)
		} else if len(content) > 0 {
			var file FileInfo
			err = json.Unmarshal(content, &file)
			if err == nil {
				files = []*FileInfo{&file}
			}
		}
		if err != nil {
			lastErr = err
			logger.Warnf("[Meta Worker %d] Failed to parse response for %s (attempt %d/%d): %v", workerID, seriesID, attempt+1, options.MaxRetries+1, err)
			continue
		}

		return files, nil
	}

	return nil, fmt.Errorf("failed after %d attempts: %w", options.MaxRetries+1, lastErr)
}

// FetchMetadataForSeriesUIDs fetches metadata for a list of series UIDs in parallel
func FetchMetadataForSeriesUIDs(ctx context.Context, seriesIDs []string, httpClient *http.Client, options *Options, callbacks Callbacks) ([]*FileInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	// Initialize metadata stats
	metaStats := &MetadataStats{
		Total:     len(seriesIDs),
		StartTime: time.Now(),
		Progress:  callbacks.Progress,
	}

	// Use parallel workers to fetch metadata
	metadataWorkers := options.MetadataWorkers
	var wg sync.WaitGroup
	var mu sync.Mutex
	results := make([]*FileInfo, 0)

	// Create a channel for series IDs
	idChan := make(chan string, len(seriesIDs))
	for _, id := range seriesIDs {
		idChan <- id
	}
	close(idChan)

	// Start workers
	wg.Add(metadataWorkers)
	for i := 0; i < metadataWorkers; i++ {
		go func(workerID int) {
			defer wg.Done()

			for seriesID := range idChan {
				// Recovered per series ID, inside the loop, rather than once
				// for the whole worker: a panic fetching or caching one
				// series must not silently stop this worker from ever
				// consuming the rest of idChan (the other series would then
				// never get fetched, with nothing but a hung wg.Wait() to
				// show for it), and left unrecovered at all it would crash
				// the entire process.
				func(seriesID string) {
					defer func() {
						if r := recover(); r != nil {
							logger.Errorf("[Meta Worker %d] panic fetching metadata for %s: %v\n%s", workerID, seriesID, r, debug.Stack())
							metaStats.updateProgress("failed", seriesID)
						}
					}()

					// Check cache first unless refresh is requested
					cachePath := getMetadataCachePath(options.Output, seriesID)

					if !options.RefreshMetadata {
						// Try to load from cache
						if cachedInfo, err := loadMetadataFromCache(cachePath); err == nil {
							logger.Debugf("[Meta Worker %d] Loaded metadata from cache for: %s", workerID, seriesID)
							mu.Lock()
							results = append(results, cachedInfo)
							mu.Unlock()
							metaStats.updateProgress("cached", seriesID)
							return
						}
						// Cache miss or error, fetch from API
						logger.Debugf("[Meta Worker %d] Cache miss, fetching metadata for: %s", workerID, seriesID)
					} else {
						logger.Debugf("[Meta Worker %d] Force refresh, fetching metadata for: %s", workerID, seriesID)
					}

					files, err := fetchSeriesMetadataWithRetry(ctx, seriesID, httpClient, options, workerID)
					if err != nil {
						logger.Errorf("[Meta Worker %d] Metadata fetch failed for %s: %v", workerID, seriesID, err)
						metaStats.updateProgress("failed", seriesID)
						return
					}

					// Save to cache
					for _, file := range files {
						if file.SeriesInstanceUID != "" {
							if err := saveMetadataToCache(
								file,
								getMetadataCachePath(options.Output, file.SeriesInstanceUID),
							); err != nil {
								logger.Warnf(
									"[Meta Worker %d] Failed to cache metadata for %s: %v",
									workerID,
									file.SeriesInstanceUID,
									err,
								)
							}
						}
					}

					// Thread-safe append to results
					mu.Lock()
					results = append(results, files...)
					mu.Unlock()

					// Mark as successfully fetched
					metaStats.updateProgress("fetched", seriesID)
				}(seriesID)
			}
		}(i + 1)
	}

	// Wait for all workers to finish
	wg.Wait()

	callbacks.emitStdout(fmt.Sprintf("Successfully fetched metadata for %d files\n", len(results)))
	return results, nil
}

// fetchTCIABatch sends a single POST for the given series IDs and returns the parsed FileInfos.
func fetchTCIABatch(ctx context.Context, ids []string, httpClient *http.Client) []*FileInfo {
	data := url.Values{}
	data.Set("list", strings.Join(ids, ","))
	data.Set("format", "csv")

	req, err := http.NewRequest("POST", MetaUrl, strings.NewReader(data.Encode()))
	if err != nil {
		logger.Errorf("Failed to create metadata request: %v", err)
		return nil
	}
	req = req.WithContext(ctx)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := doRequest(httpClient, req)
	if err != nil {
		logger.Errorf("Metadata request failed: %v", err)
		return nil
	}
	defer func() { _ = resp.Body.Close() }()

	content, err := io.ReadAll(resp.Body)
	if err != nil {
		logger.Errorf("Failed to read metadata response: %v", err)
		return nil
	}

	return parseMetadataCSV(content)
}

// parseMetadataCSV parses the CSV body returned by the TCIA metadata endpoint.
func parseMetadataCSV(content []byte) []*FileInfo {
	reader := csv.NewReader(bytes.NewReader(content))
	records, err := reader.ReadAll()
	if err != nil {
		logger.Errorf("Failed to parse CSV response: %v", err)
		logger.Debugf("%s", content)
		return nil
	}
	if len(records) < 2 {
		return nil
	}

	headers := records[0]

	fileInfoType := reflect.TypeOf(FileInfo{})
	fieldMap := make(map[string]int)
	for i := 0; i < fileInfoType.NumField(); i++ {
		field := fileInfoType.Field(i)
		name := field.Tag.Get("csv")
		if name == "" {
			name = field.Name
		}
		fieldMap[name] = i
	}

	files := make([]*FileInfo, 0, len(records)-1)
	for _, row := range records[1:] {
		file := &FileInfo{}
		v := reflect.ValueOf(file).Elem()
		for colIdx, colName := range headers {
			fieldIdx, ok := fieldMap[colName]
			if !ok || colIdx >= len(row) {
				continue
			}
			field := v.Field(fieldIdx)
			if !field.CanSet() {
				continue
			}
			switch field.Kind() {
			case reflect.String:
				field.SetString(row[colIdx])
			case reflect.Int64:
				if n, err := strconv.ParseInt(row[colIdx], 10, 64); err == nil {
					field.SetInt(n)
				}
			}
		}
		files = append(files, file)
	}
	return files
}

func parseLegacyTCIASeriesIDs(r io.Reader) ([]string, error) {
	var ids []string
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.Contains(line, "=") || strings.HasPrefix(line, "#") {
			continue
		}
		ids = append(ids, line)
	}
	return ids, scanner.Err()
}

func looksLikeTCIAXML(content []byte) bool {
	trimmed := bytes.TrimSpace(content)
	return bytes.HasPrefix(trimmed, []byte("<?xml")) || bytes.HasPrefix(trimmed, []byte("<TCIACollection"))
}

func readTCIAXMLSeriesIDs(content []byte, httpClient *http.Client) ([]string, error) {
	var manifest tciaCollectionManifest
	if err := xml.Unmarshal(content, &manifest); err != nil {
		return nil, fmt.Errorf("invalid XML .tcia manifest: %w", err)
	}

	urls := make([]string, 0, len(manifest.Downloads.URLs))
	for _, rawURL := range manifest.Downloads.URLs {
		manifestURL := strings.TrimSpace(rawURL)
		if manifestURL == "" {
			continue
		}
		urls = append(urls, manifestURL)
	}

	if len(urls) == 0 {
		return nil, fmt.Errorf("xml .tcia manifest does not contain any download URL")
	}

	if httpClient == nil {
		httpClient = http.DefaultClient
	}

	combined := make([]string, 0)
	for _, manifestURL := range urls {
		req, err := http.NewRequest("GET", manifestURL, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to create request for XML manifest URL %q: %w", manifestURL, err)
		}

		resp, err := doRequest(httpClient, req)
		if err != nil {
			return nil, fmt.Errorf("failed to fetch XML manifest URL %q: %w", manifestURL, err)
		}

		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("failed to read XML manifest URL %q: %w", manifestURL, readErr)
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("XML manifest URL %q returned HTTP %d", manifestURL, resp.StatusCode)
		}

		ids, err := parseLegacyTCIASeriesIDs(bytes.NewReader(body))
		if err != nil {
			return nil, fmt.Errorf("failed to parse nested .tcia content from %q: %w", manifestURL, err)
		}
		combined = append(combined, ids...)
	}

	return combined, nil
}

// readTCIASeriesIDs parses a .tcia file (legacy text or v2 XML) and returns
// series IDs suitable for metadata lookups.
func readTCIASeriesIDs(path string, httpClient *http.Client) ([]string, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	if looksLikeTCIAXML(content) {
		return readTCIAXMLSeriesIDs(content, httpClient)
	}

	return parseLegacyTCIASeriesIDs(bytes.NewReader(content))
}

// decodeTCIAStreaming reads the series IDs from a .tcia file and returns the
// total count plus a channel that receives *FileInfo values as metadata is
// fetched in concurrent batches. The channel is closed when all batches have
// been processed. Call this instead of decodeTCIA to let download workers start
// on the first batch while the remaining batches are still in-flight.
func decodeTCIAStreaming(ctx context.Context, path string, httpClient *http.Client, options *Options, callbacks Callbacks) (int, <-chan *FileInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	seriesIDs, err := readTCIASeriesIDs(path, httpClient)
	if err != nil {
		return 0, nil, fmt.Errorf("error reading tcia file: %w", err)
	}

	total, out := streamFilesFromSeriesIDs(ctx, nil, seriesIDs, httpClient, options, callbacks)
	return total, out, nil
}

// streamFilesFromSeriesIDs fetches FileInfo metadata for the provided series
// IDs in concurrent batches of tciaBatchSize and emits each FileInfo on the
// returned channel as soon as its batch completes. Any prefixFiles are emitted
// first (used for hybrid IDC-s5cmd + TCIA runs so already-built s5cmd jobs
// queue ahead of streaming TCIA metadata). After all batches finish,
// metadata.csv is written with the combined set and completion status is
// initialized, then the channel is closed.
func streamFilesFromSeriesIDs(ctx context.Context, prefixFiles []*FileInfo, seriesIDs []string, httpClient *http.Client, options *Options, callbacks Callbacks) (int, <-chan *FileInfo) {
	if ctx == nil {
		ctx = context.Background()
	}

	tciaTotal := len(seriesIDs)
	total := len(prefixFiles) + tciaTotal
	metadataProgress := &MetadataStats{Total: tciaTotal, StartTime: time.Now(), Progress: callbacks.Progress}
	if tciaTotal > 0 {
		callbacks.emitStdout(fmt.Sprintf("Found %d series to fetch metadata for\n", tciaTotal))
		if callbacks.Progress != nil {
			callbacks.Progress(ProgressUpdate{Kind: "metadata", Total: int32(tciaTotal)})
		}
	}

	bufSize := total
	if bufSize < tciaBatchSize {
		bufSize = tciaBatchSize
	}
	out := make(chan *FileInfo, bufSize)

	if total == 0 {
		close(out)
		return 0, out
	}

	// Initialize completion status for every series before any goroutine
	// below can send on out. Downstream workers start downloading the
	// moment a file arrives on out — including prefixFiles, sent before any
	// TCIA batch below even starts fetching — so initializing this file only
	// after all TCIA metadata batches finish (as this used to do) could
	// truncate away the status of series that had already finished
	// downloading in the meantime. Series UIDs are already fully known
	// here (seriesIDs and prefixFiles), so the status table doesn't need to
	// wait on fetched metadata.
	statusSeeds := make([]*FileInfo, 0, total)
	statusSeeds = append(statusSeeds, prefixFiles...)
	for _, uid := range seriesIDs {
		statusSeeds = append(statusSeeds, &FileInfo{SeriesInstanceUID: uid})
	}
	if err := InitCompletionStatus(options.Output, statusSeeds); err != nil {
		logger.Errorf("Failed to init completion status: %v", err)
	}

	batches := make([][]string, 0, (tciaTotal+tciaBatchSize-1)/tciaBatchSize)
	for i := 0; i < tciaTotal; i += tciaBatchSize {
		end := i + tciaBatchSize
		if end > tciaTotal {
			end = tciaTotal
		}
		batches = append(batches, seriesIDs[i:end])
	}

	go func() {
		defer close(out)
		// Without this, a panic anywhere below (including inside a
		// per-batch goroutine's own recovery, or in the prefixFiles loop
		// before any batch even starts) would crash the whole process
		// instead of just abandoning this one streaming run; close(out)
		// above still runs first so consumers don't hang on the channel.
		defer recoverPanic("TCIA metadata streaming", nil)

		manifestMetadata := seriesManifestMetadata(options.Input)
		allFiles := make([]*FileInfo, 0, total)
		for _, f := range prefixFiles {
			applySeriesManifestMetadata(f, manifestMetadata)
			select {
			case <-ctx.Done():
				return
			case out <- f:
			}
			allFiles = append(allFiles, f)
		}

		sem := make(chan struct{}, tciaConcurrentBatches)
		var wg sync.WaitGroup
		var mu sync.Mutex

		for batchIdx, batch := range batches {
			select {
			case <-ctx.Done():
				return
			case sem <- struct{}{}:
			}

			wg.Add(1)
			go func(idx int, ids []string) {
				defer wg.Done()
				defer func() { <-sem }()
				defer func() {
					if r := recover(); r != nil {
						logger.Errorf("panic fetching metadata batch %d/%d: %v\n%s", idx+1, len(batches), r, debug.Stack())
						for _, uid := range ids {
							callbacks.emitSeries(newSeriesEvent(
								&FileInfo{SeriesInstanceUID: uid},
								seriesStatusFailed,
								"Internal error fetching metadata for this series (recovered)",
								100,
							))
						}
					}
				}()

				// Without a per-batch deadline, an unresponsive TCIA API
				// leaves this goroutine blocked in fetchTCIABatch forever —
				// no error, no timeout, so the run never gets past its
				// known total and the UI just sits at "Initializing"
				// indefinitely with no indication anything is wrong.
				batchCtx, cancel := context.WithTimeout(ctx, tciaBatchTimeout)
				batchFiles := fetchTCIABatch(batchCtx, ids, httpClient)
				cancel()
				for _, file := range batchFiles {
					applySeriesManifestMetadata(file, manifestMetadata)
				}

				if batchFiles == nil {
					logger.Warnf("Metadata batch %d/%d returned no results (TCIA API unresponsive or request failed); marking %d series in this batch as failed", idx+1, len(batches), len(ids))
					// Emitting nothing here would silently drop these UIDs:
					// the run's reported total (known upfront) would never
					// match downloaded+failed, and there'd be no
					// record a series was ever supposed to exist. Emit an
					// explicit failure per UID instead, so the counts stay
					// consistent and the series shows up as retryable.
					for _, uid := range ids {
						callbacks.emitSeries(newSeriesEvent(
							&FileInfo{SeriesInstanceUID: uid},
							seriesStatusFailed,
							"Metadata fetch failed or timed out",
							100,
						))
					}
				}

				func() {
					mu.Lock()
					defer mu.Unlock()
					allFiles = append(allFiles, batchFiles...)
				}()

				if callbacks.Progress == nil {
					callbacks.emitStdout(fmt.Sprintf("Fetched metadata batch %d/%d\n", idx+1, len(batches)))
				} else {
					found := make(map[string]bool, len(batchFiles))
					for _, file := range batchFiles {
						if file != nil {
							found[file.SeriesInstanceUID] = true
						}
					}
					for _, id := range ids {
						action := "failed"
						if found[id] {
							action = "fetched"
						}
						metadataProgress.updateProgress(action, id)
					}
				}

				for _, f := range batchFiles {
					select {
					case <-ctx.Done():
						return
					case out <- f:
					}
				}
			}(batchIdx, batch)
		}

		wg.Wait()

		csvPath := filepath.Join(options.Output, "metadata", "metadata.csv")
		if err := WriteAllMetadataToCSV(allFiles, csvPath); err != nil {
			logger.Errorf("Failed to save combined CSV: %v", err)
		} else {
			callbacks.emitStdout(fmt.Sprintf("Saved metadata for %d files to %s\n", len(allFiles), csvPath))
		}
	}()

	return total, out
}

func decodeTCIA(ctx context.Context, path string, httpClient *http.Client, options *Options, callbacks Callbacks) []*FileInfo {
	if ctx == nil {
		ctx = context.Background()
	}
	logger.Debugf("decoding tcia file: %s", path)

	seriesIDs, err := readTCIASeriesIDs(path, httpClient)
	if err != nil {
		logger.Errorf("error reading tcia file: %v", err)
		return nil
	}
	callbacks.emitStdout(fmt.Sprintf("Found %d series to fetch metadata for\n", len(seriesIDs)))

	if len(seriesIDs) == 0 {
		return nil
	}

	files := fetchTCIABatch(ctx, seriesIDs, httpClient)

	csvPath := filepath.Join(options.Output, "metadata", "metadata.csv")
	if err := WriteAllMetadataToCSV(files, csvPath); err != nil {
		logger.Errorf("Failed to save combined CSV: %v", err)
	} else {
		callbacks.emitStdout(fmt.Sprintf("Saved metadata for %d files to %s\n", len(files), csvPath))
	}
	if err := InitCompletionStatus(options.Output, files); err != nil {
		logger.Errorf("Failed to init completion status: %v", err)
	}

	return files
}

type FileInfo struct {
	PatientID                           string `csv:"PatientID"`
	PatientName                         string `csv:"PatientName"`
	PatientSex                          string `csv:"PatientSex"`
	EthnicGroup                         string `csv:"EthnicGroup"`
	Phantom                             string `csv:"Phantom"`
	SpeciesCode                         string `csv:"SpeciesCode"`
	SpeciesDescription                  string `csv:"SpeciesDescription"`
	StudyInstanceUID                    string `csv:"StudyInstanceUID"`
	StudyDate                           string `csv:"StudyDate"`
	StudyDesc                           string `csv:"StudyDesc"`
	AdmittingDiagnosisDescription       string `csv:"AdmittingDiagnosisDescription"`
	StudyID                             string `csv:"StudyID"`
	PatientAge                          string `csv:"PatientAge"`
	LongitudinalTemporalEventType       string `csv:"LongitudinalTemporalEventType"`
	LongitudinalTemporalOffsetFromEvent string `csv:"LongitudinalTemporalOffsetFromEvent"`
	SeriesInstanceUID                   string `csv:"SeriesInstanceUID"`
	SourceSeriesInstanceUID             string `csv:"SourceSeriesInstanceUID" json:"source_series_instance_uid,omitempty"`
	ObjectURI                           string `csv:"ObjectURI" json:"object_uri,omitempty"`
	Collection                          string `csv:"Collection"`
	Site                                string `csv:"Site"`
	Modality                            string `csv:"Modality"`
	ProtocolName                        string `csv:"ProtocolName"`
	SeriesDate                          string `csv:"SeriesDate"`
	SeriesDescription                   string `csv:"SeriesDescription"`
	BodyPartExamined                    string `csv:"BodyPartExamined"`
	SeriesNumber                        string `csv:"SeriesNumber"`
	AnnotationsFlag                     string `csv:"AnnotationsFlag"`
	Manufacturer                        string `csv:"Manufacturer"`
	ManufacturerModelName               string `csv:"ManufacturerModelName"`
	PixelSpacingRow                     string `csv:"PixelSpacing(mm)-Row"`
	SliceThickness                      string `csv:"SliceThickness(mm)"`
	SoftwareVersions                    string `csv:"SoftwareVersions"`
	ImageCount                          string `csv:"ImageCount"`
	MaxSubmissionTimestamp              string `csv:"MaxSubmissionTimestamp"`
	LicenseName                         string `csv:"LicenseName"`
	LicenseURI                          string `csv:"LicenseURI"`
	DataDescriptionURI                  string `csv:"DataDescriptionURI"`
	FileSize                            string `csv:"FileSize"`
	ReleasedStatus                      string `csv:"ReleasedStatus"`
	DateReleased                        string `csv:"DateReleased"`
	ThirdPartyAnalysis                  string `csv:"ThirdPartyAnalysis"`
	Authorized                          string `csv:"Authorized"`
	AnalysisResultID                    string `csv:"analysis_result_id" json:"analysis_result_id,omitempty"`
	SOPClassUID                         string `csv:"SOPClassUID" json:"SOPClassUID,omitempty"`
	SOPClassName                        string `csv:"sop_class_name" json:"sop_class_name,omitempty"`
	TransferSyntaxUID                   string `csv:"TransferSyntaxUID" json:"TransferSyntaxUID,omitempty"`
	TransferSyntaxName                  string `csv:"transfer_syntax_name" json:"transfer_syntax_name,omitempty"`
	InstanceCount                       int64  `csv:"instanceCount" json:"instanceCount,omitempty"`
	LicenseShortName                    string `csv:"license_short_name" json:"license_short_name,omitempty"`
	AWSBucket                           string `csv:"aws_bucket" json:"aws_bucket,omitempty"`
	CRDCSeriesUUID                      string `csv:"crdc_series_uuid" json:"crdc_series_uuid,omitempty"`
	SourceDOI                           string `csv:"source_DOI" json:"source_DOI,omitempty"`
	DatasetDOI                          string `csv:"DatasetDOI" json:"dataset_doi,omitempty"`
	DatasetCitation                     string `csv:"DatasetCitation" json:"dataset_citation,omitempty"`
	WordPressDownloadID                 string `csv:"WordPressDownloadID" json:"wordpress_download_id,omitempty"`
	ManifestURL                         string `csv:"ManifestURL" json:"manifest_url,omitempty"`
	LicenseSource                       string `csv:"LicenseSource" json:"license_source,omitempty"`
	LicenseConflict                     string `csv:"LicenseConflict" json:"license_conflict,omitempty"`
	MD5                                 string `csv:"md5" json:"md5,omitempty"`
	SHA256                              string `csv:"sha256" json:"sha256,omitempty"`
	DownloadURL                         string
	DRSURI                              string `json:"drs_uri,omitempty"`
	S5cmdManifestPath                   string `json:"s5cmd_manifest_path,omitempty"`
	FileName                            string `json:"file_name,omitempty"`
	OriginalS5cmdURI                    string `json:"original_s5cmd_uri,omitempty"`
	IsSyncJob                           bool   `json:"is_sync_job,omitempty"`
	DownloadSource                      string `csv:"DownloadSource" json:"download_source,omitempty"`
}

// GetOutput construct the output directory (thread-safe)
func (info *FileInfo) getOutput(output string, options *Options) string {

	var outputDir string
	if options.DirectoryMode == "descriptive" {
		collection, patientID, studySegment, seriesSegment := descriptiveOutputSegments(
			info.Collection,
			info.PatientID,
			info.StudyDate,
			info.StudyDesc,
			info.StudyInstanceUID,
			info.SeriesNumber,
			info.SeriesDescription,
			info.SeriesInstanceUID,
		)
		outputDir = filepath.Join(output, collection, patientID, studySegment, seriesSegment)
	} else {
		// sanitizePathSegment strips path separators and collapses pure-dot
		// segments (".", "..") to empty, so a manifest-supplied field (e.g.
		// from a direct/DRS spreadsheet row, which is never TCIA-API
		// controlled) can't climb out of output via "..". It only strips
		// characters; unlike descriptive mode it does not truncate, so
		// classic mode still gets full, uid-based directory names.
		outputDir = filepath.Join(output,
			sanitizePathSegment(info.Collection),
			sanitizePathSegment(info.PatientID),
			sanitizePathSegment(info.StudyInstanceUID),
			sanitizePathSegment(info.SeriesInstanceUID),
		)
	}

	// Check if directory exists without lock first
	if _, err := os.Stat(outputDir); !os.IsNotExist(err) {
		return outputDir
	}
	// Directory doesn't exist, acquire lock to create it
	dirMutex.Lock()
	defer dirMutex.Unlock()
	// Double-check after acquiring lock
	if _, err := os.Stat(outputDir); os.IsNotExist(err) {
		if err = os.MkdirAll(outputDir, 0755); err != nil {
			logger.Fatal(err)
		}
	}
	return outputDir
}

func (info *FileInfo) MetaFile(output string) string {
	return getMetadataCachePath(output, info.SeriesInstanceUID)
}

func (info *FileInfo) DcimFiles(output string, options *Options) string {
	return info.getOutput(output, options)
}

// NeedsDownload checks if files need to be downloaded
func (info *FileInfo) NeedsDownload(output string, force bool, noDecompress bool, options *Options) bool {
	if info.S5cmdManifestPath != "" {
		// Check the exact revision's remote objects before reusing local files.
		return true
	}
	if force {
		logger.Debugf("Force flag set, will re-download %s", info.SeriesInstanceUID)
		return true
	}
	if info.DRSURI != "" || info.DownloadURL != "" && !strings.HasPrefix(info.DownloadURL, "s3://") && info.S5cmdManifestPath == "" {
		return !directFileVerified(filepath.Join(info.DcimFiles(output, options), info.FileName), info, output)
	}
	//logger.Warnf("running needs download: %s", output)

	var targetPath string

	if noDecompress {
		// Check for ZIP file
		targetPath = info.DcimFiles(output, options) + ".zip"
	} else {
		// Check for extracted directory
		targetPath = info.DcimFiles(output, options)
	}
	//logger.Warnf("targetpath: %s", targetPath)

	stat, err := os.Stat(targetPath)
	if err != nil {
		if os.IsNotExist(err) {
			logger.Debugf("Target %s does not exist, need to download", targetPath)
			return true
		}
		logger.Warnf("Error checking target %s: %v", targetPath, err)
		return true
	}

	if noDecompress {
		// For ZIP files, check if it's a regular file
		if stat.IsDir() {
			logger.Debugf("%s exists but is a directory, need to re-download", targetPath)
			return true
		}
		// For ZIP files, we can't easily verify the size as it's compressed
		// Just check existence for now
		logger.Debugf("ZIP file %s exists, skipping", targetPath)
		return false
	} else {
		// For extracted files, check if it's a directory
		if !stat.IsDir() {
			logger.Debugf("%s exists but is not a directory, need to re-download", targetPath)
			return true
		}

		// Check total size of extracted files
		if info.FileSize != "" && info.FileSize != "0" {
			Logger.Debugf("file size: %s", info.FileSize)
			expectedSize, err := strconv.ParseInt(info.FileSize, 10, 64)
			if err == nil {
				actualSize, err := getDirectorySize(targetPath)
				if err != nil {
					logger.Warnf("Error calculating directory size for %s: %v", targetPath, err)
					return true
				}
				if float64(actualSize) < (float64(expectedSize) * .9) {
					logger.Infof("Directory %s size mismatch: expected %d, got %d", targetPath, expectedSize, actualSize)
					return true
				} else {
					return false
				}
			}

		} else if info.FileName != "" {
			filePath := filepath.Join(targetPath, info.FileName)
			if _, err := os.Stat(filePath); err == nil {
				logger.Debugf("File %s exists, skipping download", filePath)
				return false
			} else if os.IsNotExist(err) {
				logger.Debugf("File %s does not exist, need to download", filePath)
				return true
			} else {
				logger.Errorf("Error checking file %s: %v", filePath, err)
				return true
			}

		} else {
			_, err := os.Stat(targetPath)
			if os.IsNotExist(err) {
				logger.Debugf("Target %s does not exist, need to download", targetPath)
				return true
			}

			entries, err := os.ReadDir(targetPath)
			if err != nil || len(entries) == 0 {
				logger.Debugf("Target %s exists but is empty, need to download", targetPath)
				return true
			}

			// Directory exists and has contents, assume downloaded.
			logger.Debugf("Direct download file %s exists, skipping", targetPath)
			return false

		}

		logger.Debugf("Directory %s exists with correct size, skipping", targetPath)
		return false
	}
}

// extractAndVerifyZip extracts a ZIP file and verifies the total uncompressed size and optional MD5 hashes
func extractAndVerifyZip(zipPath string, destDir string, expectedSize int64, md5Map map[string]string, onProgress ProgressFunc) error {
	reader, err := zip.OpenReader(zipPath)
	if err != nil {
		return fmt.Errorf("failed to open zip: %v", err)
	}
	defer func() { _ = reader.Close() }()

	// Create destination directory
	if err := os.MkdirAll(destDir, 0755); err != nil {
		return fmt.Errorf("failed to create directory: %v", err)
	}

	var totalSize int64
	var md5Errors []string

	// Check if we're in MD5 validation mode
	md5Mode := len(md5Map) > 0

	// Extract files
	var fileCount int64
	totalEntries := int64(len(reader.File))
	for _, file := range reader.File {
		fileCount++

		path := filepath.Join(destDir, file.Name)

		// Ensure the file path is within destDir (security check)
		if !strings.HasPrefix(path, filepath.Clean(destDir)+string(os.PathSeparator)) {
			return fmt.Errorf("invalid file path in zip: %s", file.Name)
		}

		if file.FileInfo().IsDir() {
			if err := os.MkdirAll(path, file.Mode()); err != nil {
				return fmt.Errorf("failed to create directory: %v", err)
			}
			continue
		}

		// Create the directory for the file
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			return fmt.Errorf("failed to create file directory: %v", err)
		}

		// Extract file
		fileReader, err := file.Open()
		if err != nil {
			return fmt.Errorf("failed to open file in zip: %v", err)
		}

		targetFile, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, file.Mode())
		if err != nil {
			_ = fileReader.Close()
			return fmt.Errorf("failed to create file: %v", err)
		}

		// Check if this file is in the MD5 map (i.e., it's an imaging file)
		isImagingFile := false
		expectedMD5 := ""
		if md5Hash, ok := md5Map[file.Name]; ok {
			isImagingFile = true
			expectedMD5 = md5Hash
		}

		// If MD5 validation is needed, use a multi-writer
		var writer io.Writer = targetFile
		var hasher hash.Hash
		if isImagingFile && expectedMD5 != "" {
			hasher = md5.New()
			writer = io.MultiWriter(targetFile, hasher)
		}

		// Cap how much we'll actually decompress for this entry. The zip
		// directory's UncompressedSize64 is attacker-controlled metadata,
		// not a guarantee: Go's DEFLATE reader will happily emit far more
		// bytes than it declares, so an unbounded io.Copy here is a
		// decompression-bomb vector (disk/memory exhaustion) regardless of
		// what the header claims. Allow generous slack over the declared
		// size for legitimate encoder rounding, but stop runaway entries.
		entryLimit := int64(file.UncompressedSize64) + 1<<20
		written, err := io.Copy(writer, io.LimitReader(fileReader, entryLimit+1))
		_ = fileReader.Close()
		_ = targetFile.Close()

		if err != nil {
			return fmt.Errorf("failed to extract file %s: %v", file.Name, err)
		}
		if written > entryLimit {
			return fmt.Errorf("zip entry %s decompressed beyond its declared size (possible decompression bomb): declared %d bytes", file.Name, file.UncompressedSize64)
		}

		// Verify MD5 if available
		if hasher != nil && expectedMD5 != "" {
			actualMD5 := hex.EncodeToString(hasher.Sum(nil))
			if actualMD5 != expectedMD5 {
				md5Errors = append(md5Errors, fmt.Sprintf("%s: expected %s, got %s", file.Name, expectedMD5, actualMD5))
			} else {
				logger.Debugf("MD5 verified for %s", file.Name)
			}
		}

		// Only count size for imaging files in MD5 mode, or all files in non-MD5 mode
		if md5Mode {
			if isImagingFile {
				totalSize += written
			}
		} else {
			totalSize += written
		}

		if onProgress != nil {
			var percent float64
			if expectedSize > 0 {
				percent = float64(totalSize) / float64(expectedSize) * 100
			} else if totalEntries > 0 {
				percent = float64(fileCount) / float64(totalEntries) * 100
			}
			if percent > 100 {
				percent = 100
			}
			onProgress(percent, totalSize, expectedSize)
		}
	}

	// Report MD5 errors if any
	if len(md5Errors) > 0 {
		return fmt.Errorf("MD5 validation failed for %d files:\n%s", len(md5Errors), strings.Join(md5Errors, "\n"))
	}

	// Verify total size if expected size is provided
	if expectedSize > 0 && totalSize != expectedSize {
		if md5Mode {
			// In MD5 mode, we know exactly which files are imaging files, so size should match
			return fmt.Errorf("size mismatch: expected %d bytes, extracted %d bytes", expectedSize, totalSize)
		} else {
			// In non-MD5 mode, we counted all files including non-imaging files, so just warn
			logger.Warnf("Size mismatch (this may be due to non-imaging files in the archive): expected %d bytes, extracted %d bytes", expectedSize, totalSize)
		}
	}

	if onProgress != nil {
		onProgress(100, totalSize, expectedSize)
	}
	return nil
}

// getDirectorySize calculates the total size of all files in a directory
func getDirectorySize(dirPath string) (int64, error) {
	var size int64
	err := filepath.Walk(dirPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		ext := strings.ToLower(filepath.Ext(info.Name()))
		if !info.IsDir() && ext != ".csv" && ext != "" {
			size += info.Size()
		}
		return nil
	})
	return size, err
}

// parseMD5HashesCSV parses the md5hashes.csv file from the ZIP and returns a map of filename to MD5 hash
func parseMD5HashesCSV(zipPath string) (map[string]string, error) {
	reader, err := zip.OpenReader(zipPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open zip: %v", err)
	}
	defer func() { _ = reader.Close() }()

	// Find md5hashes.csv in the ZIP
	for _, file := range reader.File {
		if file.Name == "md5hashes.csv" {
			rc, err := file.Open()
			if err != nil {
				return nil, fmt.Errorf("failed to open md5hashes.csv: %v", err)
			}
			defer func() { _ = rc.Close() }()

			// Parse CSV
			csvReader := csv.NewReader(rc)
			records, err := csvReader.ReadAll()
			if err != nil {
				return nil, fmt.Errorf("failed to parse CSV: %v", err)
			}

			// Build map (skip header)
			md5Map := make(map[string]string)
			for i, record := range records {
				if i == 0 || len(record) < 2 {
					continue // Skip header or invalid rows
				}
				filename := record[0]
				md5Hash := record[1]
				md5Map[filename] = md5Hash
			}

			return md5Map, nil
		}
	}

	return nil, fmt.Errorf("md5hashes.csv not found in ZIP")
}

func (info *FileInfo) GetMeta(ctx context.Context, output string) error {
	logger.Debugf("getting meta information and save to %s", output)
	f, err := os.OpenFile(info.MetaFile(output), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, os.ModePerm)
	if err != nil {
		return fmt.Errorf("failed to open meta file %s: %v", info.MetaFile(output), err)
	}
	content, err := json.MarshalIndent(info, "", "\t")
	if err != nil {
		return fmt.Errorf("failed to marshall meta: %v", err)
	}
	_, err = f.Write(content)
	if err != nil {
		return err
	}
	return f.Close()
}

// Download is real function to download file with retry logic
func (info *FileInfo) Download(ctx context.Context, output string, httpClient *http.Client, options *Options, onProgress ProgressFunc, onDecompress ProgressFunc, gen3Auth *Gen3AuthManager) error {
	if ctx == nil {
		ctx = context.Background()
	}
	// Ordinary downloads rely on the worker and per-host connection limits.
	// Server-friendly mode sets RequestDelay to add an extra conservative pause.
	if err := waitWithContext(ctx, options.RequestDelay); err != nil {
		return err
	}
	return info.DownloadWithRetry(ctx, output, httpClient, options, onProgress, onDecompress, gen3Auth)
}

// DownloadWithRetry downloads file with retry logic and exponential backoff
func (info *FileInfo) DownloadWithRetry(ctx context.Context, output string, httpClient *http.Client, options *Options, onProgress ProgressFunc, onDecompress ProgressFunc, gen3Auth *Gen3AuthManager) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error
	delay := options.RetryDelay
	var retryAfter time.Duration

	recordStatus := func(dlErr error) {
		if statusErr := AppendCompletionStatus(output, info.SeriesInstanceUID, dlErr); statusErr != nil {
			logger.Warnf("Failed to record completion status for %s: %v", info.SeriesInstanceUID, statusErr)
		}
	}

	for attempt := 0; attempt <= options.MaxRetries; attempt++ {
		if attempt > 0 {
			wait := delay
			if retryAfter > wait {
				wait = retryAfter
			}
			logger.Infof("Retrying download %s (attempt %d/%d) after %v delay", info.SeriesInstanceUID, attempt, options.MaxRetries, wait)
			if err := waitWithContext(ctx, wait); err != nil {
				recordStatus(err)
				return err
			}
			delay *= 2 // Exponential backoff
		}

		if ctx.Err() != nil {
			recordStatus(ctx.Err())
			return ctx.Err()
		}

		err := info.doDownload(ctx, output, httpClient, options, onProgress, onDecompress, gen3Auth)
		if err == nil {
			recordStatus(nil)
			return nil
		}

		lastErr = err
		retryAfter = retryAfterFromError(err)
		logger.Warnf("Download %s failed (attempt %d/%d): %v", info.SeriesInstanceUID, attempt+1, options.MaxRetries+1, err)

		// Check if error is retryable
		if !isRetryableError(err) {
			logger.Errorf("Non-retryable error for %s: %v", info.SeriesInstanceUID, err)
			recordStatus(err)
			return err
		}
	}

	finalErr := fmt.Errorf("download failed after %d attempts: %v", options.MaxRetries+1, lastErr)
	recordStatus(finalErr)
	return finalErr
}

func waitWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type httpStatusError struct {
	statusCode int
	status     string
	retryAfter time.Duration
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("HTTP error %d: %s", e.statusCode, e.status)
}

func newHTTPStatusError(resp *http.Response, now time.Time) error {
	return &httpStatusError{
		statusCode: resp.StatusCode,
		status:     resp.Status,
		retryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), now),
	}
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	when, err := http.ParseTime(value)
	if err != nil || !when.After(now) {
		return 0
	}
	return when.Sub(now)
}

func retryAfterFromError(err error) time.Duration {
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) {
		return statusErr.retryAfter
	}
	return 0
}

// isRetryableError checks if an error is retryable
func isRetryableError(err error) bool {
	var redacted *redactedRequestError
	if errors.As(err, &redacted) {
		return isRetryableError(redacted.cause)
	}
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) {
		switch statusErr.statusCode {
		case http.StatusTooManyRequests,
			http.StatusInternalServerError,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout:
			return true
		default:
			return false
		}
	}

	// Check for network errors, timeouts, and certain HTTP status codes
	errStr := err.Error()

	// s5cmd errors are generally not retryable
	if strings.Contains(errStr, "s5cmd command failed") {
		return false
	}

	return strings.Contains(errStr, "timeout") ||
		strings.Contains(errStr, "connection refused") ||
		strings.Contains(errStr, "connection reset") ||
		strings.Contains(errStr, "EOF") ||
		strings.Contains(errStr, "incomplete download") || // Truncated downloads
		strings.Contains(errStr, "closed") || // Connection closed
		strings.Contains(errStr, "broken pipe") || // Broken connection
		strings.Contains(errStr, "429") || // Rate limiting
		strings.Contains(errStr, "500") || // Server error
		strings.Contains(errStr, "502") || // Bad gateway
		strings.Contains(errStr, "503") || // Service unavailable
		strings.Contains(errStr, "504") // Gateway timeout
}

// downloadSourceLabel classifies which download source doDownload will route
// this file to, for display/logging purposes (e.g. the metadata.csv
// DownloadSource column). Keep this in sync with doDownload's dispatch order.
func (info *FileInfo) downloadSourceLabel() string {
	if info.S5cmdManifestPath != "" || strings.HasPrefix(info.DownloadURL, "s3://") {
		return "S3"
	}
	if info.DRSURI != "" {
		if parsed, err := url.Parse(info.DRSURI); err == nil && parsed.Host != "" {
			return "DRS (" + parsed.Host + ")"
		}
		return "DRS"
	}
	if info.DownloadURL != "" {
		return "Direct URL"
	}
	return "NBIA/TCIA"
}

// doDownload is a dispatcher for different download types
func (info *FileInfo) doDownload(ctx context.Context, output string, httpClient *http.Client, options *Options, onProgress ProgressFunc, onDecompress ProgressFunc, gen3Auth *Gen3AuthManager) error {
	// For s5cmd manifest downloads, S5cmdManifestPath is set to the temporary series directory
	if info.S5cmdManifestPath != "" {
		return info.downloadFromS3(ctx, info.S5cmdManifestPath, options, onProgress)
	}
	if strings.HasPrefix(info.DownloadURL, "s3://") {
		// This handles other potential S3 downloads that are not from a manifest
		return info.downloadFromS3(ctx, output, options, onProgress)
	}
	if info.DRSURI != "" {
		return info.downloadFromGen3(ctx, output, httpClient, gen3Auth, options, onProgress)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if info.DownloadURL != "" {
		return info.downloadDirect(ctx, output, httpClient, options, onProgress, gen3Auth)
	}
	return info.downloadFromTCIA(ctx, output, httpClient, options, onProgress, onDecompress)
}

func (info *FileInfo) downloadFromS3(
	ctx context.Context,
	targetDir string,
	options *Options,
	onProgress ProgressFunc,
) error {
	if ctx == nil {
		ctx = context.Background()
	}

	if err := os.MkdirAll(targetDir, 0755); err != nil {
		return fmt.Errorf("could not create target directory %s: %w", targetDir, err)
	}

	bucket, key, wildcard, err := parseS3URL(info.DownloadURL)
	if err != nil {
		return err
	}

	client := options.S3Client
	if client == nil {
		cfg, err := awsConfig()
		if err != nil {
			return err
		}
		client = s3.NewFromConfig(cfg)
	}

	isSync := info.IsSyncJob || wildcard

	// ── Sync path: list prefix, skip files that are already complete ─────────
	if isSync {
		type s3Object struct {
			key  string
			size int64
		}

		var objects []s3Object
		paginator := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
			Bucket: &bucket,
			Prefix: &key,
		})
		for paginator.HasMorePages() {
			page, err := paginator.NextPage(ctx)
			if err != nil {
				return fmt.Errorf("failed to list S3 objects: %w", err)
			}
			for _, obj := range page.Contents {
				if strings.HasSuffix(*obj.Key, "/") {
					continue
				}
				size := int64(0)
				if obj.Size != nil {
					size = *obj.Size
				}
				objects = append(objects, s3Object{key: *obj.Key, size: size})
			}
		}
		if len(objects) == 0 {
			return fmt.Errorf("no objects remain at s3://%s/%s", bucket, key)
		}

		// An IDC series folder can hold files from an earlier version of the
		// same series. Set those aside under <output>/legacy_downloads before
		// syncing so the folder ends up holding exactly the current version.
		if info.S5cmdManifestPath != "" && filepath.Clean(targetDir) == filepath.Clean(info.S5cmdManifestPath) {
			current := make(map[string]struct{}, len(objects))
			for _, obj := range objects {
				current[filepath.Base(obj.key)] = struct{}{}
			}
			movedTo, moved, err := moveSupersededIDCFiles(options.Output, targetDir, current, time.Now())
			if err != nil {
				return fmt.Errorf("could not set aside files from an earlier IDC version of series %s: %w", info.SeriesInstanceUID, err)
			}
			if moved > 0 {
				options.idcVersions.record(fmt.Sprintf(
					"IDC has updated series %s since it was last downloaded: moved %d files from the earlier version to %s; downloading the current version from %s",
					info.SeriesInstanceUID, moved, movedTo, info.DownloadURL), moved)
			}
		}

		downloader := manager.NewDownloader(client, func(d *manager.Downloader) {
			d.PartSize = 10 * 1024 * 1024
			d.Concurrency = 16
		})

		// A sync job can span many objects under the series' S3 prefix
		// (one per DICOM instance). seriesTotalBytes/bytesSoFar let
		// onProgress report bytes accumulated across the whole job instead
		// of just the most recently finished object — otherwise each
		// object's onProgress call overwrote the series' reported total
		// with that single file's size, undercounting it by up to the full
		// series (UI "Total downloaded" could read a few MB when hundreds
		// of MB had actually been written to disk).
		var seriesTotalBytes int64
		for _, obj := range objects {
			seriesTotalBytes += obj.size
		}
		var bytesSoFar int64

		workCh := make(chan s3Object)
		errCh := make(chan error, 1)
		var wg sync.WaitGroup
		numWorkers := 32
		wg.Add(numWorkers)

		for i := 0; i < numWorkers; i++ {
			go func() {
				defer wg.Done()
				defer func() {
					if r := recover(); r != nil {
						logger.Errorf("panic in S3 sync worker: %v\n%s", r, debug.Stack())
						select {
						case errCh <- fmt.Errorf("internal error during sync (recovered): %v", r):
						default:
						}
					}
				}()
				for obj := range workCh {
					localPath := filepath.Join(targetDir, filepath.Base(obj.key))

					// Skip if local file exists and size matches S3.
					if stat, err := os.Stat(localPath); err == nil {
						if stat.Size() == obj.size {
							logger.Debugf("[sync] skipping %s (size match)", filepath.Base(obj.key))
							continue
						}
						logger.Debugf("[sync] re-downloading %s (local=%d, remote=%d)",
							filepath.Base(obj.key), stat.Size(), obj.size)
					}

					if err := os.MkdirAll(filepath.Dir(localPath), 0755); err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}

					// Download to a .tmp sibling so a partial file is never
					// mistaken for a complete one on the next sync.
					tmpPath := localPath + ".tmp"
					f, err := os.Create(tmpPath)
					if err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}

					numBytes, err := downloader.Download(ctx, f, &s3.GetObjectInput{
						Bucket: &bucket,
						Key:    aws.String(obj.key),
					})
					_ = f.Close()
					if err != nil {
						_ = os.Remove(tmpPath)
						select {
						case errCh <- fmt.Errorf("failed to download s3://%s/%s: %w", bucket, obj.key, err):
						default:
						}
						return
					}

					if err := os.Rename(tmpPath, localPath); err != nil {
						_ = os.Remove(tmpPath)
						select {
						case errCh <- fmt.Errorf("could not move %s into place: %w", filepath.Base(obj.key), err):
						default:
						}
						return
					}

					if onProgress != nil {
						cumulative := atomic.AddInt64(&bytesSoFar, numBytes)
						percent := 0.0
						if seriesTotalBytes > 0 {
							percent = float64(cumulative) / float64(seriesTotalBytes) * 100
							if percent > 100 {
								percent = 100
							}
						}
						onProgress(percent, cumulative, seriesTotalBytes)
					}
				}
			}()
		}

		go func() {
			// workCh must always end up closed, panic or not: an unclosed
			// channel here would leave every worker above blocked forever
			// on `for obj := range workCh`, and since those workers' own
			// recover (above) only fires on a panic within a worker itself,
			// nothing else would ever unblock them.
			defer close(workCh)
			defer func() {
				if r := recover(); r != nil {
					logger.Errorf("panic queuing S3 sync objects: %v\n%s", r, debug.Stack())
				}
			}()
			for _, obj := range objects {
				workCh <- obj
			}
		}()

		done := make(chan struct{})
		go func() {
			// Same reasoning as above: close(done) must happen even if
			// wg.Wait() itself somehow panicked, or the select below would
			// wait forever with no worker left to report an error.
			defer close(done)
			defer func() {
				if r := recover(); r != nil {
					logger.Errorf("panic waiting for S3 sync workers: %v\n%s", r, debug.Stack())
				}
			}()
			wg.Wait()
		}()

		select {
		case err := <-errCh:
			return err
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// ── Single-object path (new copy job) ────────────────────────────────────
	downloader := manager.NewDownloader(client, func(d *manager.Downloader) {
		d.PartSize = 10 * 1024 * 1024
		d.Concurrency = 16
	})

	localPath := filepath.Join(targetDir, filepath.Base(key))
	tmpPath := localPath + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("could not create temp file: %w", err)
	}

	numBytes, err := downloader.Download(ctx, f, &s3.GetObjectInput{
		Bucket: &bucket,
		Key:    &key,
	})
	_ = f.Close()
	if err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to download s3://%s/%s: %w", bucket, key, err)
	}

	if err := os.Rename(tmpPath, localPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("could not move downloaded file into place: %w", err)
	}

	if onProgress != nil {
		onProgress(100.0, numBytes, numBytes)
	}
	return nil
}

func awsConfig() (aws.Config, error) {
	return config.LoadDefaultConfig(
		context.Background(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(aws.AnonymousCredentials{}),
	)
}

func parseS3URL(s string) (bucket string, key string, isWildcard bool, err error) {
	if !strings.HasPrefix(s, "s3://") {
		return "", "", false, fmt.Errorf("invalid S3 URL: %s", s)
	}

	trimmed := strings.TrimPrefix(s, "s3://")
	parts := strings.SplitN(trimmed, "/", 2)

	bucket = parts[0]
	if bucket == "" {
		return "", "", false, fmt.Errorf("invalid S3 URL: %s", s)
	}

	if len(parts) == 2 {
		key = parts[1]
	}

	if strings.HasSuffix(key, "/*") {
		isWildcard = true
		key = strings.TrimSuffix(key, "*")
	}

	return bucket, key, isWildcard, nil
}

// downloadDirect downloads a file from a direct URL without decompression
func (info *FileInfo) downloadDirect(ctx context.Context, output string, httpClient *http.Client, options *Options, onProgress ProgressFunc, gen3Auth *Gen3AuthManager) error {
	if ctx == nil {
		ctx = context.Background()
	}

	finalPath := filepath.Join(info.DcimFiles(output, options), info.FileName)
	tempPath := finalPath + ".tmp"
	if info.FileName == "" || filepath.Base(info.FileName) != info.FileName || info.FileName == "." || info.FileName == ".." || strings.ContainsAny(info.FileName, `/\`) {
		return fmt.Errorf("direct download requires a simple file name")
	}
	expectedSize, md5sum, sha256sum, err := directIntegrity(info)
	if err != nil {
		return err
	}

	// Clean up any previous temporary files
	if _, err := os.Stat(tempPath); err == nil {
		logger.Debugf("Removing incomplete download: %s", tempPath)
		_ = os.Remove(tempPath)
	}

	req, err := http.NewRequest("GET", info.DownloadURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create direct download request")
	}
	req.Header.Set("Accept-Encoding", "identity")

	// No wall-clock deadline: large/slow direct downloads must be allowed to
	// run as long as they need. reqCtx is instead cancelled by the idle
	// timer below if the connection stalls, and still respects ctx
	// cancellation (e.g. the user cancelling the batch).
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	req = req.WithContext(reqCtx)

	resp, err := doRequest(httpClient, req)
	if err != nil {
		return &redactedRequestError{"direct file request", err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return newHTTPStatusError(resp, time.Now())
	}

	f, err := os.OpenFile(tempPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("failed to open file: %v", err)
	}
	defer func() {
		_ = f.Close()
		_ = os.Remove(tempPath)
	}()

	idleBody := newIdleTimeoutReader(resp.Body, downloadIdleTimeout, cancel)
	defer idleBody.Stop()

	// Wrap with progress reader whenever a callback is provided, even when
	// Content-Length is unknown (e.g. chunked responses report -1): the
	// reader still emits running byte counts with total=0 in that case, so
	// the caller can compute a live speed instead of waiting on a total that
	// never arrives.
	var reader io.Reader = idleBody
	if onProgress != nil {
		reader = newProgressReader(idleBody, resp.ContentLength, onProgress)
	}

	md5hash, sha256hash := md5.New(), sha256.New()
	writers := []io.Writer{f}
	if md5sum != "" {
		writers = append(writers, md5hash)
	}
	if sha256sum != "" {
		writers = append(writers, sha256hash)
	}
	written, err := io.Copy(io.MultiWriter(writers...), reader)
	if err != nil {
		return fmt.Errorf("failed to write data after %d bytes: %v", written, err)
	}

	if expectedSize >= 0 && written != expectedSize {
		return fmt.Errorf("direct-file size mismatch: expected %d bytes, received %d", expectedSize, written)
	}
	if resp.ContentLength >= 0 && resp.Header.Get("Content-Encoding") == "" && written != resp.ContentLength {
		return fmt.Errorf("incomplete download: expected %d bytes, received %d", resp.ContentLength, written)
	}
	if md5sum != "" && hex.EncodeToString(md5hash.Sum(nil)) != md5sum || sha256sum != "" && hex.EncodeToString(sha256hash.Sum(nil)) != sha256sum {
		return fmt.Errorf("direct-file checksum mismatch")
	}
	logger.Debugf("Downloaded %d bytes for %s", written, info.SeriesInstanceUID)

	if err := f.Close(); err != nil {
		return fmt.Errorf("failed to close file: %v", err)
	}

	// Atomic rename to final location
	if err := os.Rename(tempPath, finalPath); err != nil {
		return fmt.Errorf("failed to move file: %v", err)
	}

	logger.Debugf("Successfully saved %s as %s", info.SeriesInstanceUID, finalPath)
	return nil
}

// downloadFromTCIA performs the actual download from TCIA, with decompression
func (info *FileInfo) downloadFromTCIA(ctx context.Context, output string, httpClient *http.Client, options *Options, onProgress ProgressFunc, onDecompress ProgressFunc) error {
	if ctx == nil {
		ctx = context.Background()
	}
	logger.Debugf("getting image file to %s", output)

	url_, err := makeURL(ImageUrl, map[string]interface{}{"SeriesInstanceUID": info.SeriesInstanceUID,
		"IncludeMD5": "Yes", "NewFileNames": "Yes"})
	if err != nil {
		return fmt.Errorf("failed to make URL: %v", err)
	}

	// Paths based on decompression mode
	var finalPath string
	var tempZipPath string

	if options.NoDecompress {
		// Keep as ZIP file
		finalPath = info.DcimFiles(output, options) + ".zip"
		tempZipPath = finalPath + ".tmp"
	} else {
		// Extract to directory
		finalPath = info.DcimFiles(output, options)
		tempZipPath = finalPath + ".zip.tmp"
	}

	// Clean up any previous temporary files
	if _, err := os.Stat(tempZipPath); err == nil {
		logger.Debugf("Removing incomplete download: %s", tempZipPath)
		_ = os.Remove(tempZipPath)
	}

	// For extraction mode, also clean up temporary extraction directory
	if !options.NoDecompress {
		tempExtractDir := finalPath + ".uncompressed.tmp"
		if _, err := os.Stat(tempExtractDir); err == nil {
			logger.Debugf("Removing incomplete extraction: %s", tempExtractDir)
			_ = os.RemoveAll(tempExtractDir)
		}
	}

	req, err := http.NewRequest("GET", url_, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %v", err)
	}

	// No wall-clock deadline: large/slow downloads must be allowed to run as
	// long as they need. reqCtx is instead cancelled by the idle timer below
	// if the connection stalls, and still respects ctx cancellation (e.g.
	// the user cancelling the batch).
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	req = req.WithContext(reqCtx)

	resp, err := doRequest(httpClient, req)
	if err != nil {
		return fmt.Errorf("failed to do request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	// Log response headers for debugging
	logger.Debugf("Response headers for %s: Status=%s, Content-Length=%d, Transfer-Encoding=%s",
		info.SeriesInstanceUID, resp.Status, resp.ContentLength, resp.Header.Get("Transfer-Encoding"))

	// Check HTTP status
	if resp.StatusCode != http.StatusOK {
		return newHTTPStatusError(resp, time.Now())
	}

	// Create new temp ZIP file
	f, err := os.OpenFile(tempZipPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("failed to open file: %v", err)
	}
	defer func() {
		_ = f.Close()
		// Clean up temp files on error
		if err != nil {
			_ = os.Remove(tempZipPath)
			if !options.NoDecompress {
				tempExtractDir := finalPath + ".uncompressed.tmp"
				_ = os.RemoveAll(tempExtractDir)
			}
		}
	}()

	// Log download start
	if resp.ContentLength > 0 {
		logger.Debugf("Downloading %s (size: %d bytes)", info.SeriesInstanceUID, resp.ContentLength)
	} else {
		logger.Debugf("Downloading %s (size: unknown)", info.SeriesInstanceUID)
	}

	idleBody := newIdleTimeoutReader(resp.Body, downloadIdleTimeout, cancel)
	defer idleBody.Stop()

	// Buffer the response body for better handling of chunked transfers
	bufferedReader := bufio.NewReaderSize(idleBody, 64*1024) // 64KB buffer

	// Determine total size for progress tracking
	// Prefer Content-Length from response, fall back to estimated compressed size from metadata
	totalSize := resp.ContentLength
	if totalSize <= 0 && info.FileSize != "" {
		if uncompressedSize, err := strconv.ParseInt(info.FileSize, 10, 64); err == nil && uncompressedSize > 0 {
			// Estimate compressed size as ~35% of uncompressed
			// Based on testing: 50% estimate reached 70% progress, so actual is ~35% of uncompressed
			totalSize = (uncompressedSize * 35) / 100
			logger.Debugf("Using estimated compressed size %d (35%% of uncompressed %d) for progress", totalSize, uncompressedSize)
		}
	}

	// Wrap with progress reader whenever a callback is provided, even
	// without a size estimate, so byte counts (and therefore speed) are
	// still reported; see downloadDirect for the same reasoning.
	var reader io.Reader = bufferedReader
	if onProgress != nil {
		reader = newProgressReader(bufferedReader, totalSize, onProgress)
	}

	// Download with progress tracking
	written, err := io.Copy(f, reader)
	if err != nil {
		// Log detailed error information
		logger.Errorf("Download error for %s: %v (written=%d bytes)", info.SeriesInstanceUID, err, written)
		// Check if it's an EOF error (connection closed)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			logger.Errorf("Connection closed prematurely by server for %s", info.SeriesInstanceUID)
		}
		return fmt.Errorf("failed to write data after %d bytes: %v", written, err)
	}

	logger.Debugf("Downloaded %d bytes for %s", written, info.SeriesInstanceUID)

	// Note: FileSize in manifest is the uncompressed size, but we download ZIP files
	// So we cannot validate the downloaded size against FileSize
	// Log the download completion instead
	if info.FileSize != "" {
		expectedSize, _ := strconv.ParseInt(info.FileSize, 10, 64)
		compressionRatio := float64(written) / float64(expectedSize) * 100
		logger.Debugf("Downloaded %s: %d bytes (%.1f%% of uncompressed size %d)",
			info.SeriesInstanceUID, written, compressionRatio, expectedSize)
	}

	// Close ZIP file before extraction
	if err := f.Close(); err != nil {
		return fmt.Errorf("failed to close file: %v", err)
	}

	if options.NoDecompress {
		// No decompression mode: just move the ZIP file to final location

		// Remove any existing file
		if _, err := os.Stat(finalPath); err == nil {
			logger.Debugf("Removing existing file: %s", finalPath)
			if err := os.Remove(finalPath); err != nil {
				return fmt.Errorf("failed to remove existing file: %v", err)
			}
		}

		// Atomic rename from temp to final location
		if err := os.Rename(tempZipPath, finalPath); err != nil {
			return fmt.Errorf("failed to move ZIP file: %v", err)
		}

		logger.Debugf("Successfully saved %s as %s", info.SeriesInstanceUID, finalPath)
		return nil
	} else {
		// Decompression mode: extract and verify
		tempExtractDir := finalPath + ".uncompressed.tmp"

		// Extract and verify the ZIP file
		expectedSize := int64(0)
		if info.FileSize != "" {
			expectedSize, _ = strconv.ParseInt(info.FileSize, 10, 64)
		}

		// Parse MD5 hashes if MD5 validation is enabled (default)
		var md5Map map[string]string
		if !options.NoMD5 {
			md5Map, err = parseMD5HashesCSV(tempZipPath)
			if err != nil {
				logger.Warnf("Failed to parse MD5 hashes: %v", err)
				// Continue without MD5 validation
				md5Map = nil
			}
		}

		logger.Debugf("Extracting %s to %s", tempZipPath, tempExtractDir)
		if onDecompress != nil {
			onDecompress(0, 0, expectedSize)
		}
		if err := extractAndVerifyZip(tempZipPath, tempExtractDir, expectedSize, md5Map, onDecompress); err != nil {
			// Clean up temp files on extraction failure
			logger.Errorf("Extraction failed, cleaning up temporary files")
			if removeErr := os.Remove(tempZipPath); removeErr != nil {
				logger.Warnf("Failed to remove temp ZIP after extraction error: %v", removeErr)
			}
			if removeErr := os.RemoveAll(tempExtractDir); removeErr != nil {
				logger.Warnf("Failed to remove temp extract dir after error: %v", removeErr)
			}
			return fmt.Errorf("failed to extract/verify ZIP: %v", err)
		}

		// Remove any existing output directory
		if _, err := os.Stat(finalPath); err == nil {
			logger.Debugf("Removing existing directory: %s", finalPath)
			if err := os.RemoveAll(finalPath); err != nil {
				return fmt.Errorf("failed to remove existing directory: %v", err)
			}
		}

		// Atomic rename from temp extraction to final location
		if err := os.Rename(tempExtractDir, finalPath); err != nil {
			// Clean up on rename failure
			logger.Errorf("Rename failed, cleaning up temporary files")
			if removeErr := os.RemoveAll(tempExtractDir); removeErr != nil {
				logger.Warnf("Failed to remove temp extract dir after rename error: %v", removeErr)
			}
			if removeErr := os.Remove(tempZipPath); removeErr != nil {
				logger.Warnf("Failed to remove temp ZIP after rename error: %v", removeErr)
			}
			return fmt.Errorf("failed to move extracted files: %v", err)
		}

		// Clean up the temporary ZIP file
		if err := os.Remove(tempZipPath); err != nil {
			logger.Warnf("Failed to remove temporary ZIP file %s: %v", tempZipPath, err)
		}

		logger.Debugf("Successfully extracted %s to %s", info.SeriesInstanceUID, finalPath)
		return nil
	}
}

// returns true if all files exist and match the hashes
func SeriesUpToDate(seriesDir string) bool {
	md5Path := filepath.Join(seriesDir, "md5hashes.csv")
	f, err := os.Open(md5Path)
	if err != nil {
		// md5hashes.csv doesn't exist → need to download
		return false
	}
	defer func() { _ = f.Close() }()

	reader := csv.NewReader(f)
	records, err := reader.ReadAll()
	if err != nil || len(records) < 1 {
		return false
	}

	for _, row := range records {
		if len(row) < 2 {
			continue
		}
		fileName := row[0]
		expectedHash := row[1]

		filePath := filepath.Join(seriesDir, fileName)
		file, err := os.Open(filePath)
		if err != nil {
			return false // file missing → need download
		}

		h := md5.New()
		_, err = io.Copy(h, file)
		_ = file.Close()
		if err != nil {
			return false
		}

		actualHash := fmt.Sprintf("%x", h.Sum(nil))
		if actualHash != expectedHash {
			return false // hash mismatch → need download
		}
	}

	return true
}

// joinParts joins the non-empty parts with "-". Callers pass a trailing
// UID-tail part last; if that ends up being the only non-empty part, it's
// dropped rather than producing a directory segment that's just a handful
// of otherwise-meaningless UID characters.
func joinParts(parts ...string) string {
	var nonEmpty []string
	lastSetIdx := -1
	for i, p := range parts {
		if p != "" {
			nonEmpty = append(nonEmpty, p)
			lastSetIdx = i
		}
	}
	if len(nonEmpty) == 1 && lastSetIdx == len(parts)-1 {
		return ""
	}
	return strings.Join(nonEmpty, "-")
}

func descriptiveOutputSegments(collection string, patientID string, studyDate string, studyDesc string, studyUID string, seriesNumber string, seriesDesc string, seriesUID string) (string, string, string, string) {
	cleanStudyDesc := sanitizePathSegment(studyDesc)
	cleanSeriesDesc := sanitizePathSegment(seriesDesc)
	studyUID = tailUIDSegment(studyUID)
	// File-level Croissant and HTTPS jobs can share a basename. Keep their
	// full generated identifier so Descriptive mode gives each file its own path.
	if strings.HasPrefix(seriesUID, croissantHashIDPrefix) {
		seriesUID = sanitizePathSegment(seriesUID)
	} else {
		seriesUID = tailUIDSegment(seriesUID)
	}

	return sanitizePathSegment(collection),
		sanitizePathSegment(patientID),
		joinParts(sanitizePathSegment(studyDate), cleanStudyDesc[:min(54, len(cleanStudyDesc))], studyUID),
		joinParts(sanitizePathSegment(seriesNumber), cleanSeriesDesc[:min(54, len(cleanSeriesDesc))], seriesUID)
}

func tailUIDSegment(uid string) string {
	if len(uid) > 5 {
		return uid[len(uid)-5:]
	}
	return uid
}

func sanitizePathSegment(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}

	var b strings.Builder
	b.Grow(len(trimmed))

	for _, r := range trimmed {
		switch {
		case r < 32:
			b.WriteRune('_')
		case strings.ContainsRune(`<>:"/\|?*`, r):
			b.WriteRune('_')
		default:
			b.WriteRune(r)
		}
	}

	clean := strings.TrimSpace(b.String())
	clean = strings.TrimRight(clean, ". ")
	return clean
}
