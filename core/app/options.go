package app

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/DavidGamba/go-getoptions"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// LogSink is an optional extra destination for formatted log lines (e.g. a
// GUI log panel). Run will tee the global logger into this writer when set.

var (
	// Default to production NBIA endpoints
	TokenUrl = "https://services.cancerimagingarchive.net/nbia-api/oauth/token"
	ImageUrl = "https://services.cancerimagingarchive.net/nbia-api/services/v4/getImage"
	MetaUrl  = "https://services.cancerimagingarchive.net/nbia-api/services/v4/getSeriesMetadata"
)

const (
	DefaultInterimUpdateInterval = 5 * time.Second
	DefaultRequestDelay          = time.Duration(0)
)

var ErrShowHelp = errors.New("show help")

// Options captures command line parameters shared between CLI and GUI.
type Options struct {
	idcRESTURL            string
	metadataResolver      *downloadMetadataResolver
	references            *citationRun
	idcVersions           *idcVersionReport
	Input                 string
	Output                string
	Proxy                 string
	Concurrent            int
	Meta                  bool
	Username              string
	Password              string
	Version               bool
	Debug                 bool
	Verbose               bool
	Help                  bool
	MetaUrl               string
	TokenUrl              string
	ImageUrl              string
	SaveLog               bool
	Prompt                bool
	Force                 bool
	SkipExisting          bool
	MaxRetries            int
	RetryDelay            time.Duration
	InterimUpdateInterval time.Duration
	S3Client              *s3.Client
	MaxConnsPerHost       int
	ServerFriendly        bool
	RequestDelay          time.Duration
	NoMD5                 bool
	NoDecompress          bool
	RefreshMetadata       bool
	MetadataWorkers       int
	Auth                  string
	DirectoryMode         string
	// HTTPVersion pins the download client's transport protocol: "1.1"
	// (default) forces HTTP/1.1 even against servers that advertise HTTP/2;
	// "2" lets the transport negotiate HTTP/2 via ALPN where the server
	// offers it. Intended for running the same manifest twice to compare
	// protocol performance; see HTTPVersion1_1/HTTPVersion2.
	HTTPVersion            string
	AuthGate               *AuthGate
	CLI                    bool
	AcceptDataPolicy       bool
	DOIResolverURL         string
	ReportJSON             string
	ProgressMode           string
	CroissantList          bool
	CroissantIncludeGroups []string
	CroissantIncludeIDs    []string
	CroissantExcludeIDs    []string
	LogSink                io.Writer
	// ConsoleLogWriter lets CLI renderers start a new line before primary
	// log messages. Nil preserves the existing stdout/GUI logging behavior.
	ConsoleLogWriter io.Writer
	// Semaphore, when set, bounds how many files may be actively processed
	// (pre-check through decompress) at once across ALL Run() calls sharing
	// it — not just this one. The GUI shares a single instance across
	// concurrently running manifests so "N simultaneous downloads" is a
	// process-wide total rather than a per-manifest allowance. The CLI
	// leaves this nil, in which case Concurrent alone governs parallelism
	// as before.
	Semaphore *WorkerSemaphore
	// SharedHTTPClient, when set, is reused for this Run() call instead of
	// building a fresh http.Client — mirroring Semaphore, so
	// MaxConnsPerHost becomes a process-wide per-host connection cap shared
	// by every manifest using this client rather than one allowance per
	// manifest. The GUI shares a single instance across concurrently
	// running manifests, resizing its MaxConnsPerHost the same way it
	// resizes Semaphore's limit. The CLI leaves this nil and gets its own
	// client built from Proxy/MaxConnsPerHost as before.
	SharedHTTPClient *http.Client
	// Priority decides which manifest's pending files win a Semaphore slot
	// when several concurrently running manifests are all waiting for one:
	// lower values are favored. The GUI assigns each batch a fresh,
	// monotonically increasing value when it starts, so an earlier-started
	// manifest's work is favored over a later one's — the goal being that
	// the first manifest queued tends to finish before a later one makes
	// much progress, rather than every running manifest advancing evenly.
	// Meaningless without a shared Semaphore, so the CLI leaves it at its
	// zero value.
	Priority int64

	opt *getoptions.GetOpt
}

// InitOptions parses command-line arguments and configures logging.
func InitOptions() *Options {
	opt, err := ParseOptions(os.Args[1:], os.Stdin)
	if err != nil {
		if errors.Is(err, ErrShowHelp) {
			fmt.Fprintf(os.Stderr, "%s", opt.opt.Help())
			os.Exit(1)
		}
		Logger.Fatal(err)
	}

	return opt
}

// ParseOptions parses CLI arguments and returns normalized options.
func ParseOptions(args []string, promptReader io.Reader) (*Options, error) {
	return parseOptions(args, promptReader, true)
}

// ParseHeadlessOptions parses the shared options without ever reading stdin.
func ParseHeadlessOptions(args []string) (*Options, error) {
	return parseOptions(args, nil, false)
}

// HelpText returns the usage text generated for the shared options.
func (o *Options) HelpText() string { return o.opt.Help() }

func parseOptions(args []string, promptReader io.Reader, interactive bool) (*Options, error) {
	if promptReader == nil {
		promptReader = os.Stdin
	}

	opt := &Options{
		opt:                   getoptions.New(),
		RetryDelay:            10 * time.Second,
		InterimUpdateInterval: DefaultInterimUpdateInterval,
		MaxConnsPerHost:       8,
		RequestDelay:          DefaultRequestDelay,
		MetadataWorkers:       20,
		HTTPVersion:           HTTPVersion1_1,
	}

	setLogger(false, false, "")

	opt.opt.BoolVar(&opt.Help, "help", false, opt.opt.Alias("h"), opt.opt.Description("show help information"))
	opt.opt.BoolVar(&opt.Debug, "debug", false, opt.opt.Description("enable debug-level logging (developer detail)"))
	opt.opt.BoolVar(&opt.Verbose, "verbose", false, opt.opt.Alias("V"), opt.opt.Description("enable verbose (info-level) logging"))
	opt.opt.BoolVar(&opt.SaveLog, "save-log", false, opt.opt.Description("save debug log info to file"))
	opt.opt.BoolVar(&opt.Version, "version", false, opt.opt.Alias("v"), opt.opt.Description("show version information"))
	opt.opt.StringVar(&opt.Input, "input", "", opt.opt.Alias("i"), opt.opt.Description("path to input manifest file (.tcia, .s5cmd, .csv/.tsv/.xlsx, .json/.jsonld Croissant)"))
	opt.opt.StringVar(&opt.Output, "output", "./", opt.opt.Alias("o"), opt.opt.Description("Output directory for downloaded files"))
	opt.opt.StringVar(&opt.Proxy, "proxy", "", opt.opt.Alias("x"), opt.opt.Description("the proxy to use [http, socks5://user:passwd@host:port]"))
	opt.opt.IntVar(&opt.Concurrent, "processes", 8, opt.opt.Alias("p"), opt.opt.Description("start how many download at same time"))
	opt.opt.BoolVar(&opt.Meta, "meta", false, opt.opt.Alias("m"), opt.opt.Description("get Meta info of all files"))
	opt.opt.StringVar(&opt.Username, "user", "nbia_guest", opt.opt.Alias("u"), opt.opt.Description("username for control data"))
	opt.opt.BoolVar(&opt.Prompt, "prompt", false, opt.opt.Alias("w"), opt.opt.Description("input password for control data"))
	opt.opt.StringVar(&opt.Password, "passwd", "", opt.opt.Description("set password for control data in command line"))
	opt.opt.StringVar(&opt.TokenUrl, "token-url", TokenUrl, opt.opt.Description("the api url of login token"))
	opt.opt.StringVar(&opt.DOIResolverURL, "doi-resolver-url", DefaultDOIResolverURL, opt.opt.Description("snapshot REST endpoint for resolving missing dataset DOIs"))
	opt.opt.StringVar(&opt.MetaUrl, "meta-url", MetaUrl, opt.opt.Description("the api url get meta data"))
	opt.opt.StringVar(&opt.ImageUrl, "image-url", ImageUrl, opt.opt.Description("the api url to download image data"))
	opt.opt.BoolVar(&opt.Force, "force", false, opt.opt.Alias("f"), opt.opt.Description("force re-download even if files exist"))
	opt.opt.BoolVar(&opt.SkipExisting, "skip-existing", false, opt.opt.Description("skip download if image file already exists"))
	opt.opt.IntVar(&opt.MaxRetries, "max-retries", 3, opt.opt.Description("maximum number of download retries"))
	opt.opt.IntVar(&opt.MaxConnsPerHost, "max-connections", 8, opt.opt.Description("maximum concurrent connections per host"))
	opt.opt.BoolVar(&opt.ServerFriendly, "server-friendly", false, opt.opt.Description("use extra conservative settings to avoid server issues"))
	opt.opt.BoolVar(&opt.NoMD5, "no-md5", false, opt.opt.Description("disable MD5 validation for downloaded files"))
	opt.opt.BoolVar(&opt.NoDecompress, "no-decompress", false, opt.opt.Description("keep downloaded files as ZIP archives (skip extraction)"))
	opt.opt.BoolVar(&opt.RefreshMetadata, "refresh-metadata", false, opt.opt.Description("force refresh all metadata from server (ignore cache)"))
	opt.opt.IntVar(&opt.MetadataWorkers, "metadata-workers", 20, opt.opt.Description("number of parallel metadata fetch workers"))
	opt.opt.StringVar(&opt.Auth, "auth", "",
		opt.opt.Description("path to JSON API key file for Gen3 authentication"))
	opt.opt.StringVar(&opt.DirectoryMode, "directory-mode", "descriptive",
		opt.opt.Description("Directory structure of saved files: classic or descriptive"))
	opt.opt.BoolVar(&opt.CLI, "cli", false, opt.opt.Description("Run in CLI mode"))
	opt.opt.StringVar(&opt.HTTPVersion, "http-version", HTTPVersion1_1, opt.opt.Description("HTTP protocol to use for downloads: 1.1 or 2 (for A/B performance testing)"))
	opt.opt.BoolVar(&opt.AcceptDataPolicy, "accept-data-policy", false, opt.opt.Description("accept the TCIA data usage policy without interactive prompt"))
	opt.opt.StringVar(&opt.ReportJSON, "report-json", "", opt.opt.Description("write a machine-readable completion report (headless tdr only)"))
	opt.opt.StringVar(&opt.ProgressMode, "progress", "auto", opt.opt.Description("progress display: auto, plain (newline snapshots), or terminal (one updating line)"))
	opt.opt.BoolVar(&opt.CroissantList, "croissant-list", false, opt.opt.Description("list selectable Croissant download components without downloading"))
	opt.opt.StringSliceVar(&opt.CroissantIncludeGroups, "croissant-include-group", 1, 99, opt.opt.Description("include a Croissant component group (for example isBasedOn); may be repeated"))
	opt.opt.StringSliceVar(&opt.CroissantIncludeIDs, "croissant-include", 1, 99, opt.opt.Description("include a Croissant component by ID; may be repeated"))
	opt.opt.StringSliceVar(&opt.CroissantExcludeIDs, "croissant-exclude", 1, 99, opt.opt.Description("exclude a Croissant component by ID; may be repeated"))

	if _, err := opt.opt.Parse(args); err != nil {
		return opt, err
	}

	if opt.ServerFriendly {
		opt.Concurrent = 1
		opt.MaxConnsPerHost = 2
		opt.RetryDelay = 30 * time.Second
		opt.RequestDelay = 2 * time.Second
		opt.MetadataWorkers = 5
		Logger.Info("Server-friendly mode: Using extra conservative settings")
	}

	if opt.Debug || opt.Verbose || opt.SaveLog {
		setLogger(opt.Debug, opt.Verbose, "")
	}

	if opt.opt.Called("help") || len(args) < 1 {
		return opt, ErrShowHelp
	}

	if !opt.NoMD5 && opt.NoDecompress {
		return opt, fmt.Errorf("MD5 validation (default) and --no-decompress are incompatible. Use --no-md5 with --no-decompress")
	}

	if opt.HTTPVersion != HTTPVersion1_1 && opt.HTTPVersion != HTTPVersion2 {
		return opt, fmt.Errorf("--http-version must be %q or %q, got %q", HTTPVersion1_1, HTTPVersion2, opt.HTTPVersion)
	}
	if opt.ProgressMode != "auto" && opt.ProgressMode != "plain" && opt.ProgressMode != "terminal" {
		return opt, fmt.Errorf("--progress must be auto, plain or terminal")
	}

	if opt.TokenUrl != "" && opt.TokenUrl != TokenUrl {
		TokenUrl = opt.TokenUrl
		Logger.Infof("Using custom token url: %s", TokenUrl)
	}

	if opt.MetaUrl != "" && opt.MetaUrl != MetaUrl {
		MetaUrl = opt.MetaUrl
		Logger.Infof("Using custom meta url: %s", MetaUrl)
	}

	if opt.ImageUrl != ImageUrl && opt.ImageUrl != "" {
		ImageUrl = opt.ImageUrl
		Logger.Infof("Using custom image url: %s", ImageUrl)
	}

	if opt.Prompt {
		if !interactive {
			return opt, fmt.Errorf("--prompt is unavailable in headless mode; supply credentials without an interactive prompt")
		}
		Logger.Infof("Please input password for %s: ", opt.Username)
		if _, err := fmt.Fscanln(promptReader, &opt.Password); err != nil {
			return opt, fmt.Errorf("failed to scan prompt: %w", err)
		}
	}

	return opt, nil
}
