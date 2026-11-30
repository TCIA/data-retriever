//go:build !cli

package main

import (
	"bufio"
	"context"
	"embed"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"TCIA_Data_Retriever/core/app"
	"github.com/wailsapp/wails/v2"
	"github.com/wailsapp/wails/v2/pkg/logger"
	"github.com/wailsapp/wails/v2/pkg/options"
	"github.com/wailsapp/wails/v2/pkg/options/mac"
	"github.com/wailsapp/wails/v2/pkg/options/windows"
)

//go:embed frontend/dist
var assets embed.FS

var (
	buildStamp  string
	gitHash     string
	goVersion   string
	version     string
	distChannel string // set via -ldflags "-X main.distChannel=appstore|msstore"; empty == GitHub build
)

func main() {

	cliMode := false
	for _, arg := range os.Args[1:] {
		if arg == "--cli" || arg == "-cli" {
			cliMode = true
			break
		}
	}

	if cliMode {
		runCLI()
		os.Exit(0)
	}

	// Create an instance of the app structure
	app := NewApp()

	// Windows and Linux pass the opened file as the first argument.
	// Store it before Wails starts so HandleFileOpen-equivalent logic works.
	if len(os.Args) > 1 && os.Args[1] != "--cli" {
		candidate := os.Args[1]
		app.pendingFileOpen = candidate
	}

	// Create application with options
	err := wails.Run(&options.App{
		Title:             "TCIA Data Retriever",
		Width:             650,
		Height:            500,
		MinWidth:          650,
		MaxWidth:          900,
		MinHeight:         500,
		DisableResize:     false,
		Fullscreen:        false,
		Frameless:         false,
		StartHidden:       false,
		HideWindowOnClose: false,
		// Pin the native window backing colour. Without this, macOS renders the
		// strip under the title bar using the Wails default (white), which shows
		// up as a white/translucent bar that varies by machine. The frontend
		// updates this to match the active light/dark theme on startup and on
		// every theme toggle via WindowSetBackgroundColour.
		BackgroundColour: &options.RGBA{R: 26, G: 26, B: 26, A: 1},
		Assets:           assets,
		LogLevel:         logger.DEBUG,
		OnStartup:        app.startup,
		OnShutdown:       app.shutdown,
		DragAndDrop: &options.DragAndDrop{
			EnableFileDrop: true,
		},
		Bind: []interface{}{
			app,
		},
		Windows: &windows.Options{
			WebviewIsTransparent: false,
			WindowIsTranslucent:  false,
			DisableWindowIcon:    false,
		},
		Mac: &mac.Options{
			OnFileOpen: func(filePath string) {
				app.HandleFileOpen(filePath)
			},
		},
	})
	if err != nil {
		log.Fatal(err)
	}
}

func runCLI() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	setupCloseHandler(cancel)

	options := app.InitOptions()
	options.CLI = true
	appLogger := app.Logger

	if options.CroissantList {
		plan, err := app.InspectCroissantManifest(options.Input)
		if err != nil {
			appLogger.Fatalf("Could not inspect Croissant manifest: %v", err)
		}
		fmt.Printf("Croissant download components: %s\n", plan.DatasetName)
		for _, item := range plan.Items {
			selection := "optional"
			if item.SelectedByDefault {
				selection = "default"
			}
			if !item.Supported {
				selection = "unsupported"
			}
			fmt.Printf("- [%s] %s | group=%s | id=%s", selection, item.FileName, item.Group, item.ID)
			if item.ContentSize != "" {
				fmt.Printf(" | size=%s", item.ContentSize)
			}
			if item.AccessLevel != "" {
				fmt.Printf(" | access=%s", item.AccessLevel)
			}
			if item.DownstreamSystem != "" {
				fmt.Printf(" | route=%s", item.DownstreamSystem)
			}
			fmt.Println()
		}
		return
	}

	if !options.AcceptDataPolicy {
		if !promptDataPolicy() {
			fmt.Fprintln(os.Stderr, "Data usage policy not accepted. Exiting.")
			os.Exit(1)
		}
	}

	if options.Version {
		appLogger.Infof("Current version: %s", version)
		appLogger.Infof("Git Commit Hash: %s", gitHash)
		appLogger.Infof("UTC Build Time : %s", buildStamp)
		appLogger.Infof("Golang Version : %s", goVersion)
		return
	}

	if info, err := (&App{}).CheckForUpdate(); err == nil && info.Available {
		appLogger.Warnf("A new version is available: %s (you have %s). Download it at %s", info.LatestVersion, version, info.URL)
	}

	if paths, err := app.EnsureParquetsUpToDate(); err != nil {
		appLogger.Warnf("parquet init failed: %v", err)
	} else {
		options.IDCParquetPath = paths.IDCIndex
		options.PriorParquetPath = paths.PriorVersions
	}

	var eventLog *app.TextEventLogger
	runStart := time.Now()

	if options.SaveLog {
		logPath := app.DefaultLogFilePath("progress.log")
		l, err := app.NewTextEventLogger(logPath, runStart, options.InterimUpdateInterval)
		if err != nil {
			appLogger.Warnf("Failed to initialise event log file: %v", err)
		} else {
			eventLog = l
			defer eventLog.Close()
		}
	}

	manifestReceived := false
	callbacks := app.Callbacks{
		Stdout: func(msg string) {
			fmt.Fprint(os.Stdout, msg)
			if eventLog != nil {
				eventLog.HandleStdout(msg)
			}
		},
		Stderr: func(msg string) {
			fmt.Fprint(os.Stderr, msg)
			if eventLog != nil {
				eventLog.HandleStderr(msg)
			}
		},
		Series: func(evt app.SeriesEvent) {
			if eventLog != nil {
				eventLog.HandleSeries(evt)
			}
		},
		Manifest: func(payload app.ManifestPayload) {
			manifestReceived = true
			if eventLog != nil {
				eventLog.HandleManifest(payload)
			}
		},
	}

	progress, progressErr := app.NewConsoleProgress(os.Stderr, options.ProgressMode)
	if progressErr != nil {
		appLogger.Fatal(progressErr)
	}
	options.ConsoleLogWriter = progress.Writer(os.Stdout)
	summary, err := runAppRecovered(ctx, options, progress.Wrap(callbacks))
	progressErr = err
	if ctx.Err() != nil {
		progressErr = ctx.Err()
	} else if err == nil && (!manifestReceived || summary == nil || summary.Total == 0) {
		progressErr = errors.New("no downloadable items")
	}
	progress.Finish(summary, progressErr)
	if eventLog != nil {
		eventLog.LogRunFinished(summary, err)
	}

	if err != nil {
		if errors.Is(err, context.Canceled) {
			appLogger.Info("Download cancelled by user")
		} else {
			appLogger.Fatalf("Download failed: %v", err)
		}
	} else if !manifestReceived {
		appLogger.Fatalf("No metadata can be found for this manifest: %s", options.Input)
	} else if summary != nil && summary.Failed > 0 {
		appLogger.Fatalf("Download completed with %d failed item(s)", summary.Failed)
	}
}

const duaText = `
=== TCIA Data Usage Agreement ===

Please review the TCIA Data Usage Policies and Restrictions before proceeding:

  https://www.cancerimagingarchive.net/data-usage-policies-and-restrictions/

You must agree to the terms of this policy to download data.

`

func promptDataPolicy() bool {
	fmt.Fprint(os.Stdout, duaText)
	fmt.Fprint(os.Stdout, "Do you agree to the TCIA Data Usage Agreement? [y/N]: ")
	scanner := bufio.NewScanner(os.Stdin)
	if scanner.Scan() {
		answer := strings.TrimSpace(strings.ToLower(scanner.Text()))
		return answer == "y" || answer == "yes"
	}
	return false
}

func setupCloseHandler(cancel context.CancelFunc) {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-c
		fmt.Println("\r- Ctrl+C pressed in Terminal")
		cancel()
	}()
}

func (a *App) AgreeToLicense() {
	// You can persist acceptance here (e.g. write a flag file) if you want
	// to skip the dialog on subsequent launches. For now it's session-only.
}

// DeclineLicense is called by the frontend when the user clicks "Decline".
// It exits the process cleanly.
func (a *App) DeclineLicense() {
	os.Exit(0)
}
