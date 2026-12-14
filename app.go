package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	stdRuntime "runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"TCIA_Data_Retriever/core/app"
	wailsRuntime "github.com/wailsapp/wails/v2/pkg/runtime"
)

type UpdateInfo struct {
	Available     bool   `json:"available"`
	LatestVersion string `json:"latestVersion"`
	URL           string `json:"url"`
	StoreName     string `json:"storeName"`
}

type SupportInfo struct {
	AppVersion string `json:"appVersion"`
	OSPlatform string `json:"osPlatform"`
	OSVersion  string `json:"osVersion"`
}

func (a *App) GetVersion() string {
	return version
}

func buildSupportInfo(appVersion string, osPlatform string, osVersion string) SupportInfo {
	appVersion = strings.TrimSpace(appVersion)
	if appVersion == "" {
		appVersion = "dev"
	}

	osPlatform = strings.TrimSpace(osPlatform)
	if osPlatform == "" {
		osPlatform = "unknown"
	}

	osVersion = strings.TrimSpace(osVersion)
	if osVersion == "" {
		osVersion = "Unknown"
	}

	return SupportInfo{
		AppVersion: appVersion,
		OSPlatform: osPlatform,
		OSVersion:  osVersion,
	}
}

func parseLinuxOSRelease(content string) string {
	var prettyName string
	var name string
	var versionID string

	for _, rawLine := range strings.Split(content, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") || !strings.Contains(line, "=") {
			continue
		}

		parts := strings.SplitN(line, "=", 2)
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		value = strings.Trim(value, `"'`)

		switch key {
		case "PRETTY_NAME":
			prettyName = value
		case "NAME":
			name = value
		case "VERSION_ID":
			versionID = value
		}
	}

	if prettyName != "" {
		return prettyName
	}
	if name != "" && versionID != "" {
		return name + " " + versionID
	}
	if name != "" {
		return name
	}

	return ""
}

func detectLinuxVersion() string {
	if osRelease, err := os.ReadFile("/etc/os-release"); err == nil {
		if parsed := parseLinuxOSRelease(string(osRelease)); parsed != "" {
			return parsed
		}
	}

	output, err := exec.Command("uname", "-r").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(output))
}

func detectWindowsVersion() string {
	output, err := exec.Command("cmd", "/C", "ver").Output()
	if err != nil {
		return ""
	}

	cleaned := strings.ReplaceAll(string(output), "\r", "")
	return strings.TrimSpace(cleaned)
}

func detectDarwinVersion() string {
	output, err := exec.Command("sw_vers", "-productVersion").Output()
	if err != nil {
		return ""
	}

	versionText := strings.TrimSpace(string(output))
	if versionText == "" {
		return ""
	}

	return "macOS " + versionText
}

func detectOSVersion(goos string) string {
	switch goos {
	case "linux":
		return detectLinuxVersion()
	case "windows":
		return detectWindowsVersion()
	case "darwin":
		return detectDarwinVersion()
	default:
		return ""
	}
}

func (a *App) GetSupportInfo() SupportInfo {
	return buildSupportInfo(version, stdRuntime.GOOS, detectOSVersion(stdRuntime.GOOS))
}

// storeDisplayName returns the human-readable storefront name for a
// distChannel value, or "" for GitHub (non-store) builds.
func storeDisplayName(channel string) string {
	switch channel {
	case "appstore":
		return "App Store"
	case "msstore":
		return "Microsoft Store"
	default:
		return ""
	}
}

func (a *App) CheckForUpdate() (UpdateInfo, error) {
	if version == "" || version == "dev" {
		return UpdateInfo{}, nil
	}

	storeName := storeDisplayName(distChannel)
	if storeName != "" {
		// Store builds (Mac App Store, Microsoft Store) are updated through
		// their own storefront, which already notifies users of new
		// versions. Comparing against GitHub's latest tag here is wrong for
		// these builds: Apple's review can lag a GitHub release by days,
		// which would falsely claim an update is available before the
		// store build has caught up.
		return UpdateInfo{}, nil
	}

	const apiURL = "https://api.github.com/repos/TCIA/data-retriever/releases/latest"
	client := &http.Client{Timeout: 10 * time.Second}
	req, err := http.NewRequest("GET", apiURL, nil)
	if err != nil {
		return UpdateInfo{}, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "TCIA/data-retriever/"+version)

	resp, err := client.Do(req)
	if err != nil {
		return UpdateInfo{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return UpdateInfo{}, nil
	}

	var release struct {
		TagName string `json:"tag_name"`
		HTMLURL string `json:"html_url"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&release); err != nil {
		return UpdateInfo{}, err
	}

	current := strings.TrimPrefix(strings.TrimSpace(version), "v")
	latest := strings.TrimPrefix(strings.TrimSpace(release.TagName), "v")

	info := UpdateInfo{
		Available:     latest != "" && latest != current,
		LatestVersion: release.TagName,
		URL:           release.HTMLURL,
	}
	return info, nil
}

func (b *App) GetPendingFileOpen() string {
	path := b.pendingFileOpen
	b.pendingFileOpen = ""
	return path
}

func (b *App) HandleFileOpen(filePath string) {
	// The app may not be fully started yet when this fires on cold launch,
	// so guard against a nil context.

	if b.ctx == nil {
		b.pendingFileOpen = filePath
		return
	}
	go func() {
		<-b.frontendReady
		wailsRuntime.EventsEmit(b.ctx, "file-opened", filePath)
	}()

}

func isWindowsSystemPath(p string) bool {
	lower := strings.ToLower(filepath.ToSlash(p))
	return strings.Contains(lower, "/windows/system32") ||
		strings.Contains(lower, "/windows/syswow64")
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func linuxDownloadsDir(home string) string {
	config := filepath.Join(home, ".config", "user-dirs.dirs")
	file, err := os.Open(config)
	if err != nil {
		return ""
	}
	defer func() { _ = file.Close() }()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(line, "XDG_DOWNLOAD_DIR=") {
			value := strings.TrimPrefix(line, "XDG_DOWNLOAD_DIR=")
			value = strings.Trim(value, `"`)
			value = strings.Replace(value, "$HOME", home, 1)

			if dirExists(value) {
				return value
			}
		}
	}
	return ""
}

func (b *App) GetDefaultOutputDirectory() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}

	switch stdRuntime.GOOS {
	case "windows":
		// Prefer USERPROFILE over os.UserHomeDir, which can resolve to a
		// system profile (e.g. C:\Windows\system32\config\systemprofile)
		// when the process is spawned by an installer or service account.
		if up := os.Getenv("USERPROFILE"); up != "" && !isWindowsSystemPath(up) {
			home = up
		} else if isWindowsSystemPath(home) {
			// Last resort: walk up to a drive root rather than leaving
			// the user stuck in a Windows system directory.
			return ""
		}
		downloads := filepath.Join(home, "Downloads")
		if dirExists(downloads) {
			return downloads
		}
		return home

	case "darwin":
		// macOS: ~/Downloads
		u, err := user.Lookup(os.Getenv("LOGNAME"))
		if err == nil {
			return filepath.Join(u.HomeDir, "Downloads")
		}
		downloads := filepath.Join(home, "Downloads")
		if dirExists(downloads) {
			return downloads
		}
		return home

	case "linux":
		// Linux: try XDG user-dirs first
		if xdg := linuxDownloadsDir(home); xdg != "" {
			return xdg
		}

		// Fallback: ~/Downloads
		downloads := filepath.Join(home, "Downloads")
		if dirExists(downloads) {
			return downloads
		}
		return home

	default:
		return home
	}
}

// OpenAuthFileDialog opens a system file dialog and returns the selected file path
func (b *App) OpenAuthFileDialog() (string, error) {
	result, err := wailsRuntime.OpenFileDialog(b.ctx, wailsRuntime.OpenDialogOptions{
		Title: "Select .json Auth Token",
	})
	if err != nil {
		return "", err
	}
	if result == "" {
		return "", nil // User cancelled
	}
	return result, nil
}

// OpenInputFileDialog opens a system file dialog and returns the selected file path
func (b *App) OpenInputFileDialog() (string, error) {
	result, err := wailsRuntime.OpenFileDialog(b.ctx, wailsRuntime.OpenDialogOptions{
		Title: "Select Manifest File (.tcia/.s5cmd/.csv/.tsv/.xlsx/.json/.jsonld)",
	})
	if err != nil {
		return "", err
	}
	if result == "" {
		return "", nil // User cancelled
	}
	return result, nil
}

// OpenOutputDirectoryDialog opens a system directory dialog and returns the selected directory path
func (b *App) OpenOutputDirectoryDialog(inputFile string) (string, error) {
	var result string
	var err error
	defaultDir := b.GetDefaultOutputDirectory()
	result, err = wailsRuntime.OpenDirectoryDialog(b.ctx, wailsRuntime.OpenDialogOptions{
		Title:            "Download Directory",
		DefaultDirectory: defaultDir,
	})
	if stdRuntime.GOOS == "darwin" {
		result = filepath.Join(result, inputFile)
	}
	if err != nil {
		return "", err
	}
	if result == "" {
		return "", nil // User cancelled
	}
	return result, nil
}

// InspectCroissantManifest returns the local document's logical download
// components without fetching nested manifests or starting a transfer.
func (b *App) InspectCroissantManifest(manifestPath string) (app.CroissantDownloadPlan, error) {
	return app.InspectCroissantManifest(manifestPath)
}

// EnrichCroissantManifest supplements the already displayed local checklist.
func (b *App) EnrichCroissantManifest(manifestPath string) (app.CroissantDownloadPlan, error) {
	return app.InspectCroissantManifestWithMetadata(b.ctx, manifestPath)
}

// RunCLIFetch runs the CLI tool asynchronously with the given manifest and output directory and advanced options.
func (b *App) RunCLIFetch(
	manifestPath string,
	outputDir string,
	maxConnections int,
	maxRetries int,
	simultaneousDownloads int,
	skipExisting bool,
	downloadInParallel bool,
	authPath string,
	directoryMode string,
	verbose bool,
	croissantIncludeIDs []string,
	croissantExcludeIDs []string,
	runId uint64,
) (string, error) {

	if b.ctx == nil {
		return "", fmt.Errorf("application context not initialised")
	}

	// Create a new batch
	id := runId

	ctx, cancel := context.WithCancel(b.ctx)

	batch := &DownloadBatch{
		ID:                  id,
		Ctx:                 ctx,
		Cancel:              cancel,
		Manifest:            manifestPath,
		OutputDir:           outputDir,
		MaxConn:             maxConnections,
		MaxRetries:          maxRetries,
		Parallel:            simultaneousDownloads,
		SkipExist:           skipExisting,
		AuthPath:            authPath,
		DirectoryMode:       directoryMode,
		Verbose:             verbose,
		CroissantIncludeIDs: append([]string(nil), croissantIncludeIDs...),
		CroissantExcludeIDs: append([]string(nil), croissantExcludeIDs...),
		// Assigned once, here, so it reflects when this manifest actually
		// entered the queue (a fresh Fetch, a Retry, or a Resume all get a
		// new value at this point) rather than being tied to the random
		// runId.
		Priority: atomic.AddInt64(&b.nextBatchPriority, 1),
	}

	if b.batches == nil {
		b.batches = make(map[uint64]*DownloadBatch)
	}
	b.batches[id] = batch
	//b.mu.Unlock()

	// Run the batch in its own goroutine
	go b.runBatch(batch)

	// Return immediately so frontend is free to repaint
	return fmt.Sprintf("started batch %d", id), nil
}

// runAppRecovered calls app.Run with panic recovery, converting a panic into
// an ordinary error so every existing caller's normal error-handling path
// (emitting "cli-error", writing the completion report, logging the run as
// finished) runs exactly as it would for a transfer error — instead of a
// panic skipping all of that and, for a caller with no recover of its own
// above it on the same goroutine, crashing the whole process.
func runAppRecovered(ctx context.Context, options *app.Options, callbacks app.Callbacks) (summary *app.Summary, err error) {
	defer func() {
		if r := recover(); r != nil {
			app.Logger.Errorf("panic during download run: %v\n%s", r, debug.Stack())
			err = fmt.Errorf("internal error (recovered): %v", r)
		}
	}()
	return app.Run(ctx, options, callbacks)
}

func (b *App) runBatch(batch *DownloadBatch) {
	// go b.runBatch(batch) above starts a goroutine with no recover above
	// it in the caller; runAppRecovered below only covers app.Run's own
	// call stack, so this is the backstop for a panic anywhere else in this
	// function (e.g. while building options or wiring callbacks) that would
	// otherwise crash the whole desktop app instead of just this manifest.
	defer func() {
		if r := recover(); r != nil {
			app.Logger.Errorf("panic in download batch %d: %v\n%s", batch.ID, r, debug.Stack())
			wailsRuntime.EventsEmit(b.ctx, "cli-error", map[string]interface{}{
				"runId": fmt.Sprintf("%d", batch.ID),
				"error": fmt.Sprintf("Internal error (recovered): %v. Check the application log for details.", r),
			})
		}
	}()
	defer func() {
		// Remove this batch from the map when done — but only if it's
		// still the one registered under this ID. ResumeManifest reuses
		// the paused batch's ID for the resumed one; if this (old,
		// cancelled) goroutine is still winding down in app.Run() when a
		// resume starts, the new batch gets inserted at the same key
		// before this cleanup runs. An unconditional delete would then
		// erase the actively-running resumed batch's map entry, leaving
		// nothing for PauseManifest to find even though the download is
		// still going — the pause button would then fail silently forever.
		b.mu.Lock()
		if b.batches[batch.ID] == batch {
			delete(b.batches, batch.ID)
		}
		b.mu.Unlock()
	}()

	user := os.Getenv("NBIA_USER")
	if user == "" {
		user = "nbia_guest"
	}
	pass := os.Getenv("NBIA_PASS")

	gate := &app.AuthGate{}
	b.authGates.Store(uint64(batch.ID), gate)
	defer b.authGates.Delete(uint64(batch.ID))

	// "Simultaneous Downloads" and "Max Connections" are each one shared
	// setting across the whole app (see downloadSemaphore's and
	// httpClient's doc comments). Deliberately NOT resized here: doing so
	// on every batch start meant starting or retrying any one manifest
	// silently overwrote the global cap with that manifest's own stored
	// settings — which could suddenly unblock every other concurrently
	// running manifest's throttled workers at once, making it look like
	// retrying one download kicked off unrelated ones. The shared limit is
	// now only ever changed explicitly via UpdateConcurrencySettings,
	// which the UI calls when the user actually edits these settings.
	options := &app.Options{
		Input:                 batch.Manifest,
		Output:                batch.OutputDir,
		Proxy:                 "",
		Concurrent:            batch.Parallel,
		Meta:                  false,
		Username:              user,
		Password:              pass,
		Version:               false,
		Debug:                 false,
		Verbose:               batch.Verbose,
		Help:                  false,
		MetaUrl:               app.MetaUrl,
		TokenUrl:              app.TokenUrl,
		ImageUrl:              app.ImageUrl,
		SaveLog:               false,
		Prompt:                false,
		Force:                 false,
		SkipExisting:          batch.SkipExist,
		MaxRetries:            batch.MaxRetries,
		RetryDelay:            10 * time.Second,
		InterimUpdateInterval: 500 * time.Millisecond,
		MaxConnsPerHost:       batch.MaxConn,
		ServerFriendly:        false,
		RequestDelay:          app.DefaultRequestDelay,
		NoMD5:                 false,
		NoDecompress:          false,
		RefreshMetadata:       false,
		MetadataWorkers:       20,
		Auth: func() string {
			if batch.AuthPath != "" {
				return batch.AuthPath
			}
			return app.LoadSavedAuthFilePath()
		}(),
		DirectoryMode:       batch.DirectoryMode,
		AuthGate:            gate,
		LogSink:             newGuiLogSink(b.ctx, batch.ID),
		Semaphore:           b.downloadSemaphore,
		SharedHTTPClient:    b.httpClient,
		Priority:            batch.Priority,
		CroissantIncludeIDs: append([]string(nil), batch.CroissantIncludeIDs...),
		CroissantExcludeIDs: append([]string(nil), batch.CroissantExcludeIDs...),
	}

	logTimestamp := time.Now().Format("20060102-150405")
	logPath := app.DefaultLogFilePath(fmt.Sprintf("nbia-output-%s.log", logTimestamp))
	runStart := time.Now()

	var eventLog *app.TextEventLogger
	if l, logErr := app.NewTextEventLogger(logPath, runStart, options.InterimUpdateInterval); logErr == nil {
		eventLog = l
	}

	defer func() {
		if eventLog != nil {
			eventLog.Close()
		}
	}()

	// Stringified so large uint64 values survive the round trip through JS
	// Number without losing precision (the frontend parses it back via
	// BigInt()). Every event below must carry this so the frontend can route
	// it to the right run instead of guessing "most recently started".
	runIDStr := fmt.Sprintf("%d", batch.ID)

	manifestReceived := false
	callbacks := app.Callbacks{
		Stdout: func(line string) {
			if eventLog != nil {
				eventLog.HandleStdout(line)
			}
			// Milestone stdout lines (e.g. "Preparing dataset references...")
			// are otherwise invisible in the GUI — they only ever reached the
			// text log file — leaving long post-download steps looking frozen.
			for _, l := range strings.Split(strings.TrimRight(line, "\n"), "\n") {
				if l == "" {
					continue
				}
				wailsRuntime.EventsEmit(b.ctx, "manifest-log", map[string]interface{}{"runId": runIDStr, "line": l})
			}
		},
		Stderr: func(line string) {
			if eventLog != nil {
				eventLog.HandleStderr(line)
			}
		},
		Series: func(evt app.SeriesEvent) {
			if eventLog != nil {
				eventLog.HandleSeries(evt)
			}
			wailsRuntime.EventsEmit(b.ctx, "download-series-event", struct {
				app.SeriesEvent
				RunID string `json:"runId"`
			}{evt, runIDStr})
		},
		Manifest: func(p app.ManifestPayload) {
			manifestReceived = true
			if eventLog != nil {
				eventLog.HandleManifest(p)
			}
			wailsRuntime.EventsEmit(b.ctx, "manifest-series-metadata", struct {
				app.ManifestPayload
				RunID string `json:"runId"`
			}{p, runIDStr})
		},
		EmitEvent: func(name string, data ...interface{}) {
			// Prepend runId so the frontend knows which run needs auth
			args := append([]interface{}{runIDStr}, data...)
			wailsRuntime.EventsEmit(b.ctx, name, args...)
		},
	}

	// Run the CLI download (blocking inside goroutine). Wrapped so a panic
	// anywhere in app.Run's own call stack becomes an ordinary error instead
	// of crashing the whole desktop app: runBatch already runs on its own
	// goroutine with no recover above it, so an unrecovered panic here would
	// take down every other concurrently running manifest too, not just this
	// one. (Goroutines app.Run spawns internally recover on their own; this
	// only covers panics within this call's own stack.)
	summary, err := runAppRecovered(batch.Ctx, options, callbacks)
	if eventLog != nil {
		eventLog.LogRunFinished(summary, err)
	}

	if err != nil {
		if errors.Is(err, context.Canceled) {
			// A pause also cancels the run's context. Only a run that was not
			// paused has actually stopped, and the GUI must show it as cancelled
			// rather than leaving the card in its last state.
			wailsRuntime.EventsEmit(b.ctx, "cli-finished", map[string]interface{}{
				"runId": runIDStr, "summary": "", "cancelled": !b.wasPaused(batch),
			})
			return
		}
		wailsRuntime.EventsEmit(b.ctx, "cli-error", map[string]interface{}{"runId": runIDStr, "error": fmt.Sprintf("download failed: %v", err)})
		return
	}

	if !manifestReceived {
		wailsRuntime.EventsEmit(b.ctx, "cli-error", map[string]interface{}{"runId": runIDStr, "error": fmt.Sprintf("no metadata can be found for this manifest: %s", batch.Manifest)})
		return
	}

	summaryText := ""
	if summary != nil {
		summaryText = fmt.Sprintf(
			"Download Summary: total %d, completed %d, failed %d, elapsed %s",
			summary.Total,
			summary.Downloaded,
			summary.Failed,
			summary.Elapsed.String(),
		)
	}
	wailsRuntime.EventsEmit(b.ctx, "cli-finished", map[string]interface{}{"runId": runIDStr, "summary": summaryText})
}

func (a *App) ResolveAuth(runIdStr string, authFilePath string) error {
	runId, err := strconv.ParseUint(runIdStr, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid runId: %w", err)
	}
	if authFilePath != "" {
		if saveErr := app.SaveAuthFile(authFilePath); saveErr != nil {
			fmt.Fprintf(os.Stderr, "failed to save auth file: %v\n", saveErr)
		}
	}
	if v, ok := a.authGates.Load(runId); ok {
		v.(*app.AuthGate).Resolve(authFilePath)
	}
	return nil
}

func (a *App) CancelAuth(runIdStr string) error {
	runId, err := strconv.ParseUint(runIdStr, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid runId: %w", err)
	}
	if v, ok := a.authGates.Load(runId); ok {
		v.(*app.AuthGate).Resolve("")
	}
	return nil
}

// CancelDownload cancels every running download. The GUI cancels one
// manifest at a time with CancelManifest.
func (b *App) CancelDownload() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for id, batch := range b.batches {
		batch.Cancel()        // cancel the batch
		delete(b.batches, id) // remove it from the map
	}
}

// CancelManifest cancels one download, identified by the run ID its card
// uses. A paused download has no running context, so it is just forgotten.
// Other manifests keep running.
func (b *App) CancelManifest(runIdStr string) error {
	runId, err := strconv.ParseUint(runIdStr, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid runId: %w", err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if batch, ok := b.batches[runId]; ok {
		batch.Cancel()
		delete(b.batches, runId)
		return nil
	}
	for manifestPath, batch := range b.pausedBatches {
		if batch.ID == runId {
			delete(b.pausedBatches, manifestPath)
			return nil
		}
	}
	return nil
}

// wasPaused reports whether PauseManifest stopped this batch. The flag is set
// under the same lock PauseManifest cancels under, and it stays on the old
// batch even after a resume starts a new batch with the same run ID.
func (b *App) wasPaused(batch *DownloadBatch) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return batch.pausedByUser
}

// UpdateConcurrencySettings resizes the shared download semaphore and the
// shared HTTP client's per-host connection cap in place — the same knobs
// runBatch sets when a manifest starts (see downloadSemaphore's and
// httpClient's doc comments) — so a change in the UI takes effect
// immediately for every manifest currently downloading, not just the next
// one started.
//
// Lowering either value throttles in-flight work right away: workers
// blocked in WorkerSemaphore.Acquire re-check on every release, and new
// HTTP connections respect the new per-host cap immediately. Raising
// simultaneousDownloads, however, can only speed up a manifest as far as
// the worker-goroutine pool it was started with (options.Concurrent is
// fixed for the lifetime of that run) — an already-running manifest won't
// spawn additional workers, so the increase fully benefits only manifests
// started after the change.
func (b *App) UpdateConcurrencySettings(simultaneousDownloads int, maxConnections int) {
	b.downloadSemaphore.SetLimit(simultaneousDownloads)
	app.SetMaxConnsPerHost(b.httpClient, maxConnections)
}

func resolveLogLocationTarget(inputPath string, fallbackDir string) (string, bool) {
	trimmed := strings.TrimSpace(inputPath)
	if trimmed == "" {
		return fallbackDir, false
	}

	cleaned := filepath.Clean(trimmed)
	info, err := os.Stat(cleaned)
	if err != nil {
		return fallbackDir, false
	}

	if info.IsDir() {
		return cleaned, false
	}

	return cleaned, true
}

func openLogLocationCommandForOS(goos string, targetPath string, revealFile bool) (string, []string, error) {
	target := strings.TrimSpace(targetPath)
	if target == "" {
		return "", nil, fmt.Errorf("target path is empty")
	}

	switch goos {
	case "windows":
		if revealFile {
			return "explorer", []string{"/select," + target}, nil
		}
		return "explorer", []string{target}, nil
	case "darwin":
		if revealFile {
			return "open", []string{"-R", target}, nil
		}
		return "open", []string{target}, nil
	case "linux":
		if revealFile {
			target = filepath.Dir(target)
		}
		return "xdg-open", []string{target}, nil
	default:
		return "", nil, fmt.Errorf("unsupported operating system: %s", goos)
	}
}

// OpenLogLocation opens log location in the default file manager.
// If the input is an existing file path, macOS/Windows reveal the file while
// Linux opens its containing directory. If the path does not resolve to an
// existing file/directory (for example a placeholder pattern), the default log
// directory is opened instead.
func (b *App) OpenLogLocation(path string) error {
	fallbackDir := app.DefaultLogDir()
	targetPath, revealFile := resolveLogLocationTarget(path, fallbackDir)

	if !revealFile {
		if err := os.MkdirAll(targetPath, 0o755); err != nil {
			return fmt.Errorf("failed to ensure log directory exists: %w", err)
		}
	}

	cmdName, cmdArgs, err := openLogLocationCommandForOS(stdRuntime.GOOS, targetPath, revealFile)
	if err != nil {
		return err
	}

	cmd := exec.Command(cmdName, cmdArgs...)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to open log location in file manager: %w", err)
	}

	return nil
}

func (b *App) OpenDirectory(path string) error {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return fmt.Errorf("directory path is empty")
	}

	cleaned := filepath.Clean(trimmed)
	info, err := os.Stat(cleaned)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("directory does not exist: %s", cleaned)
		}
		return fmt.Errorf("failed to access directory: %w", err)
	}

	if !info.IsDir() {
		return fmt.Errorf("path is not a directory: %s", cleaned)
	}

	var cmd *exec.Cmd
	switch stdRuntime.GOOS {
	case "windows":
		cmd = exec.Command("explorer", cleaned)
	case "darwin":
		cmd = exec.Command("open", cleaned)
	case "linux":
		cmd = exec.Command("xdg-open", cleaned)
	default:
		return fmt.Errorf("unsupported operating system: %s", stdRuntime.GOOS)
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to open directory in file manager: %w", err)
	}

	return nil
}

// GetDirectorySize returns the total size in bytes of every regular file
// under path, recursively. Used to show the actual on-disk footprint of a
// run's output directory (which can differ from the sum of reported
// download sizes, e.g. due to decompression or files left over from a
// prior run).
func (a *App) GetDirectorySize(path string) (int64, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return 0, fmt.Errorf("directory path is empty")
	}

	cleaned := filepath.Clean(trimmed)
	var size int64
	err := filepath.Walk(cleaned, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			size += info.Size()
		}
		return nil
	})
	if err != nil {
		if os.IsNotExist(err) {
			return 0, fmt.Errorf("directory does not exist: %s", cleaned)
		}
		return 0, fmt.Errorf("failed to compute directory size: %w", err)
	}

	return size, nil
}

func (a *App) IsMac() bool {
	return stdRuntime.GOOS == "darwin"
}

// GetLatestSupportLogPath returns the newest NBIA run log by modified time.
// If no log file exists yet, it returns the expected timestamped log pattern.
func (a *App) GetLatestSupportLogPath() string {
	if latestPath, ok := app.LatestNBIALogFilePath(); ok {
		return latestPath
	}
	return app.ExpectedNBIALogPathPattern()
}

type App struct {
	ctx             context.Context
	mu              sync.Mutex
	batches         map[uint64]*DownloadBatch
	pausedBatches   map[string]*DownloadBatch // keyed by manifest path for resume
	pendingFileOpen string
	frontendReady   chan struct{}
	authGates       sync.Map
	// downloadSemaphore is shared by every batch so "simultaneous downloads"
	// is a total across all concurrently running manifests, not an
	// allowance handed out per manifest. Its limit is resized to match
	// whatever the UI last requested each time a batch starts.
	downloadSemaphore *app.WorkerSemaphore
	// httpClient is shared by every batch so "max connections" is a
	// process-wide per-host cap across all concurrently running manifests,
	// not an allowance handed out per manifest. Its limit is resized to
	// match whatever the UI last requested each time a batch starts.
	httpClient *http.Client
	// nextBatchPriority hands out a fresh, monotonically increasing
	// downloadSemaphore priority to each batch as it starts (lower value =
	// started earlier = favored for available slots). Read with
	// atomic.AddInt64 so concurrent RunCLIFetch calls each get a distinct
	// value.
	nextBatchPriority int64
}

func NewApp() *App {
	return &App{
		batches:           make(map[uint64]*DownloadBatch),
		pausedBatches:     make(map[string]*DownloadBatch),
		frontendReady:     make(chan struct{}),
		downloadSemaphore: app.NewWorkerSemaphore(8),
		httpClient:        app.NewSharedHTTPClient(8, app.HTTPVersion1_1),
	}
}

func (b *App) FrontendReady() {
	select {
	case <-b.frontendReady:
		// already closed, no-op
	default:
		close(b.frontendReady)
	}
}

// PauseManifest pauses a download by canceling its context and storing the batch for resume
func (b *App) PauseManifest(manifestPath string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	for id, batch := range b.batches {
		if batch.Manifest == manifestPath {
			batch.pausedByUser = true
			batch.Cancel() // Cancel the context to stop downloads
			b.pausedBatches[manifestPath] = batch
			delete(b.batches, id)
			wailsRuntime.EventsEmit(b.ctx, "manifest-paused", manifestPath)
			return nil
		}
	}
	return fmt.Errorf("no active download found for manifest: %s", manifestPath)
}

// ResumeManifest resumes a paused download by restarting with skip-existing enabled
func (b *App) ResumeManifest(manifestPath string) error {
	b.mu.Lock()
	pausedBatch, exists := b.pausedBatches[manifestPath]
	if exists {
		delete(b.pausedBatches, manifestPath)
	}
	b.mu.Unlock()

	if !exists {
		return fmt.Errorf("no paused download found for manifest: %s", manifestPath)
	}

	// Resume by re-running with skip-existing enabled
	_, err := b.RunCLIFetch(
		pausedBatch.Manifest,
		pausedBatch.OutputDir,
		pausedBatch.MaxConn,
		pausedBatch.MaxRetries,
		pausedBatch.Parallel,
		true, // skipExisting = true to resume from where we left off
		true, // downloadInParallel
		pausedBatch.AuthPath,
		pausedBatch.DirectoryMode,
		pausedBatch.Verbose,
		pausedBatch.CroissantIncludeIDs,
		pausedBatch.CroissantExcludeIDs,
		pausedBatch.ID,
	)
	if err != nil {
		return err
	}

	wailsRuntime.EventsEmit(b.ctx, "manifest-resumed", manifestPath)
	return nil
}

// guiLogSink forwards zap log lines to the GUI's per-run log panel via a
// Wails event. Each Write splits the buffer on newlines so the frontend
// gets one event per log entry. The runId is sent as a string (mirroring
// EmitEvent) so the frontend can route it with BigInt() without losing
// precision, letting concurrent runs keep separate log panels.
type guiLogSink struct {
	ctx      context.Context
	runIDStr string
}

func newGuiLogSink(ctx context.Context, batchID uint64) *guiLogSink {
	return &guiLogSink{ctx: ctx, runIDStr: fmt.Sprintf("%d", batchID)}
}

func (s *guiLogSink) Write(p []byte) (int, error) {
	if s == nil || s.ctx == nil {
		return len(p), nil
	}
	for _, line := range strings.Split(strings.TrimRight(string(p), "\n"), "\n") {
		if line == "" {
			continue
		}
		wailsRuntime.EventsEmit(s.ctx, "manifest-log", map[string]interface{}{"runId": s.runIDStr, "line": line})
	}
	return len(p), nil
}

type DownloadBatch struct {
	ID     uint64
	Ctx    context.Context
	Cancel context.CancelFunc
	// pausedByUser is set by PauseManifest (under App.mu) so the run's end
	// can be told apart from a cancellation.
	pausedByUser bool

	Manifest  string
	OutputDir string

	MaxConn             int
	MaxRetries          int
	Parallel            int
	SkipExist           bool
	AuthPath            string
	DirectoryMode       string
	Verbose             bool
	CroissantIncludeIDs []string
	CroissantExcludeIDs []string
	// Priority is this batch's downloadSemaphore priority — see
	// App.nextBatchPriority and Options.Priority.
	Priority int64
}

func (a *App) FetchFiles() string {
	return "Done!"
}

func (b *App) startup(ctx context.Context) {
	b.ctx = ctx
}

func (b *App) shutdown(ctx context.Context) {
	// Perform teardown here
}

func (b *App) Greet(name string) string {
	return fmt.Sprintf("Hello %s, It's show time!", name)
}

func (b *App) ShowDialog() {
	_, err := wailsRuntime.MessageDialog(b.ctx, wailsRuntime.MessageDialogOptions{
		Type:    wailsRuntime.InfoDialog,
		Title:   "Native Dialog from Go",
		Message: "This is a Native Dialog send from Go.",
	})

	if err != nil {
		panic(err)
	}
}
