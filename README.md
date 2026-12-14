# TCIA Data Retriever

> A cross-platform desktop GUI (and CLI) for downloading medical imaging data from the Cancer Imaging Archive

If you encounter any issues using the software, please email the [TCIA Helpdesk](mailto:help@cancerimagingarchive.net).

A headless entry point is available at `./cmd/tdr` (`make build-cli`). The
proposed standalone `tcia-data-retriever` Python package bundles this executable
in platform wheels. See the [Python package guide](python/README.md) and
[build, report contract, and release notes](docs/python-distribution.md).
Wheel CI produces review artifacts; it does not publish to PyPI.

[![Go Version](https://img.shields.io/badge/Go-1.24.4-blue.svg)](https://golang.org)
![Windows downloads](https://img.shields.io/github/downloads/TCIA/data-retriever/TCIA_Data_Retriever_windows_amd64.zip?label=Windows%20downloads&cacheSeconds=21600)
![Mac downloads](https://img.shields.io/github/downloads/TCIA/data-retriever/TCIA_Data_Retriever_mac.zip?label=Mac%20downloads&cacheSeconds=21600)
![Linux downloads](https://img.shields.io/github/downloads/TCIA/data-retriever/TCIA_Data_Retriever_linux_x86_64.zip?label=Linux%20downloads&cacheSeconds=21600)

## Table of Contents
- [Overview](#overview)
- [Features](#features)
- [Quick Start](#quick-start)
- [Installation](#installation)
- [GUI Usage](#gui-usage)
- [CLI Usage](#cli-usage)
- [Advanced Options](#advanced-options)
- [Directory Structure](#directory-structure)
- [Architecture](#architecture)
- [Building from Source](#building-from-source)
- [Troubleshooting](#troubleshooting)

---

## Overview

TCIA Data Retriever is a desktop application for downloading datasets from the [Cancer Imaging Archive (TCIA)](https://www.cancerimagingarchive.net/). It accepts TCIA manifest files (`.tcia`), s5cmd manifests (`.s5cmd`), spreadsheets (`.csv`, `.tsv`, `.xlsx`), and Croissant manifests (`.json`, `.jsonld`) and downloads the associated data with parallel workers, retry logic, and real-time progress tracking.

For spreadsheet manifests, DRS identifier columns can use `drs_uri`, `file_id`, `access`, or `GUID` (including case/format variants).

---

## Features

- **Desktop GUI** built with [Wails](https://wails.io/) (Go backend + Angular frontend) — native look on Windows, macOS, and Linux
- **Dual-mode** — launch with `--cli` to use the same binary as a command-line tool
- **Multiple manifest formats** — `.tcia`, `.s5cmd`, `.csv`, `.tsv`, `.xlsx`, `.json`, `.jsonld`
- **Parallel downloads** with configurable worker count and per-host connection limits
- **Real-time progress** — per-series status (queued → downloading → complete), bytes transferred 
- **Pause & resume** — pause an in-progress run and resume from where it left off using skip-existing logic, with resumed existing series counted as completed
- **Multiple concurrent runs** — queue several manifests simultaneously, each shown in its own card
- **CRDC / Gen3 authentication** — load a JSON credentials file for restricted datasets, with an in-app prompt if credentials are needed mid-run
- **Directory modes** — `classic` or `descriptive` naming
- **Automatic retry** with configurable backoff
- **Dark/light mode** with system preference detection

---

## Quick Start

### GUI

1. Download and launch the app for your platform (see [Installation](#installation)).
2. Drop a manifest file into the window, or click **+** to open the Manifest & Destination dialog.
3. Select your manifest file and a download directory.
4. Click **Fetch Files** — progress card will appear immediately.

### CLI

```bash
# Basic download
./TCIA_Data_Retriever --cli -i manifest.tcia -o ./output

# With authentication
./TCIA_Data_Retriever --cli -i manifest.tcia -o ./output --auth /path/to/credentials.json

# Resume an interrupted download
./TCIA_Data_Retriever --cli -i manifest.tcia -o ./output --skip-existing
```

---

## Installation

### Requirements

- **GUI**: no runtime dependencies — the frontend is embedded in the binary
- **CLI**: no runtime dependencies
- **Building from source**: Go 1.24.4+, Node.js 18+, [Wails v2 CLI](https://wails.io/docs/gettingstarted/installation)

### Option 1: Download Pre-built Binary

```bash

# Download the .zip for your platform from the Releases page
Apple App Store and Microsoft Store versions coming soon.

# Mac users may need to run the following command in the directory where you extracted the zip file:
xattr -d com.apple.quarantine TCIA_Data_Retriever.app
```

### Option 2: Build from Source

See [Building from Source](#building-from-source).

---

## GUI Usage

### Adding a Download

Drop one manifest file anywhere in the application window to open the Manifest & Destination dialog with that file selected, or click the **+** button in the header to browse. Review the destination and any Croissant components, then click **Fetch Files** to start. To add multiple manifests, drop and start each one separately.

Croissant component checklists appear from the local JSON immediately. Additional download details load from the TCIA snapshot REST API in the background. If the snapshot service is unavailable, TDR looks for exact download matches through the TCIA WordPress API. You can select components and start downloading while metadata loads. If metadata is unavailable, the checklist keeps the manifest information.

In the dialog:

- **Manifest file** — path to your `.tcia`, `.s5cmd`, `.csv`, `.tsv`, `.xlsx`, `.json`, or `.jsonld` file. You can also use 'Open With' to select the TCIA Data Retriever and open a manifest directly.
- **Download directory** — where the downloaded files will be saved. The app pre-fills this with your system Downloads folder. Note - Mac version requires the Download Directory to be specified with the Browse Files icon.

Click **Fetch Files** to start. The dialog closes and a new download card appears.

### Download Cards

Each manifest gets its own card showing:
- Overall progress bar and series count
- Per-series rows with status icons (queued, downloading, decompressing, complete, failed)
- Bytes downloaded and elapsed time
- Pause / Resume and Cancel buttons
- An **Open Folder** button when the run finishes

Multiple manifests can run simultaneously.

### Advanced Settings

Click the **⚙** button to open Advanced Settings:

| Setting | Default | Description |
|---|---|---|
| Max Connections | 8 | Concurrent HTTP connections per host |
| Max Retries | 3 | Retry attempts per series |
| Simultaneous Downloads | 8 | Parallel download workers |
| Skip Existing | on | Skip series that are already fully downloaded |
| Download in Parallel | on | Enable multi-worker downloads |
| CRDC Auth Path | — | JSON credentials file for restricted datasets |
| Directory Mode | Descriptive | `classic` or `descriptive` output folder naming |

### Authentication

For restricted TCIA datasets that require CRDC / Gen3 credentials:

1. Open **Advanced Settings → Authentication File** and select your downloaded JSON key file before starting a run, **or**
2. If auth is required mid-run, the app will show an **Authentication Required** dialog automatically — select your credentials file and click **Confirm** to resume. Click **Cancel** to continue without providing authentication.

---

## CLI Usage

Launch with `--cli` (or `-cli`) to skip the GUI entirely:

```bash
./TCIA_Data_Retriever --cli [OPTIONS]
```

### Options

| Option | Short | Default | Description |
|---|---|---|---|
| `--input` | `-i` | *required* | Path to manifest file (`.tcia`, `.s5cmd`, `.csv`, `.tsv`, `.xlsx`, `.json`, `.jsonld`) |
| `--output` | `-o` | `./` | Output directory |
| `--processes` | `-p` | `8` | Parallel download workers |
| `--max-connections` | | `8` | Max connections per host |
| `--max-retries` | | `3` | Retry attempts per series |
| `--skip-existing` | | off | Reuse already-downloaded series and count them as completed (resume-friendly) |
| `--force` | `-f` | off | Re-download even if files exist |
| `--auth` | | — | Path to Gen3/CRDC JSON credentials |
| `--directory-mode` | | `descriptive` | `classic` or `descriptive` |
| `--meta` | `-m` | off | Fetch metadata only (no images) |
| `--no-md5` | | off | Disable MD5 validation |
| `--no-decompress` | | off | Keep downloads as ZIP archives |
| `--doi-resolver-url` | | TCIA snapshot REST resolver | Resolve missing dataset DOIs through a compatible metadata service |
| `--refresh-metadata` | | off | Force re-fetch all metadata |
| `--metadata-workers` | | `20` | Parallel metadata fetch workers |
| `--server-friendly` | | off | Conservative settings to avoid rate-limiting |
| `--http-version` | | `1.1` | Download transport for A/B testing: `1.1` forces HTTP/1.1; `2` negotiates HTTP/2 and may fall back to HTTP/1.1. |
| `--proxy` | `-x` | — | HTTP or SOCKS5 proxy URL |
| `--prompt` | `-w` | off | Prompt for password interactively |
| `--save-log` | | off | Write progress log to file |
| `--accept-data-policy` | | off | Accept the TCIA data usage policy without interactive prompt |
| `--croissant-list` | | off | List selectable Croissant components and exit without downloading |
| `--croissant-include-group` | | — | Include an optional group such as `isBasedOn`; may be repeated |
| `--croissant-include` | | — | Include one Croissant component by the ID shown by `--croissant-list`; may be repeated |
| `--croissant-exclude` | | — | Exclude one Croissant component by ID; may be repeated |
| `--verbose` | `-V` | off | Info-level logging |
| `--debug` | | off | Verbose debug output |
| `--version` | `-v` | | Print version info |
| `--help` | `-h` | | Show help |

### HTTPS file manifests (CSV)

Use `contentUrl` for one HTTPS file URL per CSV record. When that column is
present, TDR downloads the listed files and records any supplied
`SeriesInstanceUID` as `SourceSeriesInstanceUID` in `metadata.csv`. Each file
is tracked separately, including multiple files from the same series. Missing,
invalid, or duplicate URLs produce a record-specific error.

An optional `objectUri` (for example, `s3://bucket/path/file.nii.gz` or
`gs://bucket/path/file.nii.gz`) is retained as metadata for use with cloud tools.
Each record still needs an HTTPS `contentUrl`. Optional `fileName`, `sizeBytes`,
`sha256`, `DatasetDOI`, `LicenseURI`, and `downloadID` columns supply the local
filename, integrity checks, and provenance. When `fileName` is absent, TDR uses
the filename from the decoded URL path. Descriptive mode keeps the full generated
file identifier in the output directory so files with the same name stay separate.

### Croissant Input Behavior

- Supported Croissant row roles: `data file`, `manifest`.
- `manifest` rows marked for **TCIA Data Retriever** are expanded through the linked nested manifest.
- Standard Croissant `RecordSet` fields backed by an external CSV `FileObject`
  are expanded automatically. The CSV must use a supported Data Retriever
  route column: `SeriesInstanceUID`, `imageUrl`, `drs_uri`, or `contentUrl`.
- Unsupported transfer-package rows (for example Aspera handoffs) are skipped with warnings.
- GUI users review a grouped checklist before downloading. Primary/derived
  components are selected by default; source-image components declared through
  `isBasedOn` are visible but opt-in.
- CLI runs keep the same safe default. Use `--croissant-list` to inspect the
  plan, `--croissant-include-group isBasedOn` to add all source-image
  components, or `--croissant-include ID` / `--croissant-exclude ID` for
  individual choices. These flags are non-interactive so scripts remain
  reproducible.

### Examples

```bash
# Public dataset
./TCIA_Data_Retriever --cli -i manifest.tcia -o /data/dicom

# Restricted dataset with credentials
./TCIA_Data_Retriever --cli -i manifest.tcia -o /data/dicom --auth ~/credentials.json

# Large dataset — maximize throughput
./TCIA_Data_Retriever --cli -i manifest.tcia -o /data/dicom -p 20 --max-connections 25

# Slow or unreliable connection
./TCIA_Data_Retriever --cli -i manifest.tcia -o /data/dicom --server-friendly --skip-existing --save-log

# Keep ZIP archives instead of extracting
./TCIA_Data_Retriever --cli -i manifest.tcia -o /data/zips --no-md5 --no-decompress

# Review a Croissant plan without downloading
./TCIA_Data_Retriever --cli -i dataset.croissant.jsonld --croissant-list

# Download the defaults plus every source-image component
./TCIA_Data_Retriever --cli -i dataset.croissant.jsonld -o /data/dataset \
  --croissant-include-group isBasedOn

# Add only one optional component by its stable ID
./TCIA_Data_Retriever --cli -i dataset.croissant.jsonld -o /data/dataset \
  --croissant-include source-image-access-46295
```

---

## Advanced Options

### Server-Friendly Mode

Pass `--server-friendly` (CLI) or lower the worker/connection counts in Advanced Settings (GUI) if you see HTTP 429 errors or connection resets. Server-friendly mode sets:

- 1 worker
- 2 max connections
- 30s retry delay
- 2s inter-request delay
- 5 metadata workers

Standard mode has no fixed delay between files; its 8-worker and 8-connection
limits bound concurrency. When a download server returns HTTP 429 or 503 with
`Retry-After`, retries wait for at least the interval requested by the server.


### Directory Modes

- **classic** —  The Classic Directory Name organizes the files in a child folder under the destination folder as follows: Collection Name > Patient ID > Study Instance UID > Series Instance UID
- **descriptive** —  The Descriptive Directory Name organizes the files in a child folder under the destination folder as follows: Collection Name > Patient ID > Study Date + Study ID + Study Description (54 char max) + last 5 digits of Study Instance UID > Series Number + Series Description (54 char max) + last 5 digits of Series Instance UID. Filesystem-invalid path characters in descriptive segments are sanitized to `_`.

---

## Building from Source

### Prerequisites

```bash
# Install Wails CLI
go install github.com/wailsapp/wails/v2/cmd/wails@latest

# Install frontend dependencies
cd frontend && npm install && cd ..
```

### GUI Binary

Build with `wails build`, passing `--platform` for your target and the version ldflag so `--version` reports correctly:

```bash
wails build --platform darwin/universal -ldflags "-X main.version=$(git describe --tags --always --dirty)"
# Output: build/bin/TCIA_Data_Retriever (or .exe / .app)
```

Set `--platform` to the target you want, for example:

```bash
# Windows from Linux/macOS
wails build --platform windows/amd64 -ldflags "-X main.version=$(git describe --tags --always --dirty)"

# macOS universal binary
wails build --platform darwin/universal -ldflags "-X main.version=$(git describe --tags --always --dirty)"
```


---

## Troubleshooting

| Symptom | Likely Cause | Fix |
|---|---|---|
| Auth modal keeps appearing | Credentials expired or rejected | Download a fresh key file from CRDC and confirm again |
| HTTP 429 errors | Server rate limiting | Use server-friendly mode / reduce workers |
| Series stuck at 0% | Network timeout | Increase max retries, check proxy settings |
| MD5 validation failed | Corrupted download | Delete the series folder and re-run |
| App won't open `.tcia` files | File association not set | Right-click the file → Open With → select the app |
| Scoped IDC lookup unavailable | TDR could not resolve the requested series | Check that `api.imaging.datacommons.cancer.gov` is reachable, then retry |
| Croissant manifest fails to decode | Invalid JSON-LD shape or no actionable rows | Validate JSON syntax and ensure rows include supported `data file` or `manifest` download URLs |
| Spreadsheet parse fails due to one malformed row | CSV/TSV row has an extra trailing delimiter | Retry with the latest build, which tolerates ragged rows such as a one-off trailing comma/tab |

### Debug Logging (CLI)

```bash
./TCIA_Data_Retriever --cli -i manifest.tcia --debug --save-log
tail -f progress.log
```

---

## Dataset reference exports

Every download run writes `references.txt`, `references.bib`, and a structured
`references.json` report under `metadata/references/<manifest-name>-<path-hash>/`.
The log prints the location. Separate directories preserve reports for different
manifests sharing a destination, including files with the same basename. A retry
updates that manifest's report instead of appending duplicate citations.

The exports include all datasets named in a Croissant manifest, including
excluded source datasets. Explicit selection is recorded separately from transfer
success/failure. When a manifest names source datasets without assigning them to
particular download components, the report states that the individual selection
is unresolved. This does not imply those data were downloaded or used in research.

Supplied citation text is preserved, including distinct supplied versions sharing
a DOI. DOI variants are normalized and deduplicated. **Known DOIs go directly to
citation-formatting services**: no WordPress catalog or separate DataCite REST
metadata lookup is required.

When a DOI is missing, the retriever submits exact public file locators to the
snapshot REST `POST /v2/files/resolve-dois` endpoint in batches of up to 200.
Supported mappings are DRS URIs, file IDs, controlled series UIDs, and public
PathDB file URLs. Each file keeps its own identity until uniquely resolved, so a
bare manifest can contain multiple datasets. Matched responses record the
snapshot release fingerprint in `references.json`. Unmatched, ambiguous and
unavailable results remain unresolved; the retriever does not guess from a
filename or replace a failed exact match with a collection-name guess.

When only a dataset short title is available, including provider metadata that
identifies a collection but lacks a DOI, the compact snapshot dataset endpoint
can resolve one unique dataset identity. If the snapshot service is unavailable,
TDR tries the TCIA WordPress API for an exact dataset identity. For pending
files with a dataset hint, WordPress can also confirm an exact published
download URL. WordPress generally lists manifests and packages, so individual
DRS objects and PathDB URLs may remain unresolved during an outage. Signed
URLs, credentials and query strings are not forwarded to the file resolver.
TDR reports unavailable citations or resolver metadata alongside the transfer
results. Cancellation skips remote lookup. Successful DOI formatting is cached
for five minutes within the process.

The [reference smoke manifests](test-manifests/reference-smoke/README.md) provide
one DOI-free entry per source (IDC, NBIA, CTDC, General Commons and PathDB),
with metadata-only commands for checking references without imaging transfers.

The default resolver is `https://tcia.duckdns.org/v2/files/resolve-dois`.
`--doi-resolver-url` selects another compatible endpoint, including a local test
service. The new endpoint requires the resolver-enabled skill server and rebuilt
research-detail indexes; older deployments produce an explicit warning and
unresolved references. Existing download-license enrichment and the Croissant
review UI retain their separate metadata behavior.

BibTeX comes from the DOI service's current metadata. Standard DOI content
negotiation is used as a fallback for publishers outside the DataCite formatter. When its BibTeX omits a
version, an explicit `(Version ...)` in that service's current citation supplies
the version field. Supplied version-specific text remains in `references.txt`
and `references.json`; it never populates the cross-run DOI cache. JSON exposes
`citation_version` and `bibtex_version` separately. Citation versions describe
metadata and do not independently verify the versions of downloaded files.
Cite the datasets and versions actually used in your research.

## Reviewing Croissant downloads

The desktop review shows each download's title, data categories/types, file
types, license, and estimated payload size, plus a DOI/dataset link for details.
Long metadata lists wrap. Source images remain optional and off by default.
Public WordPress download metadata can fill missing display details; previewing
does not fetch nested manifests or payloads, and embedded details work offline.

Manifest CSV/FileObject sizes are never shown as payload size. Missing sizes are
explicit, and a selected total with incomplete coverage includes `+ unknown size`.
WordPress totals are used for an external recordset only when its declared row
count matches the download's corresponding count, or it references the original
published manifest URL. Inventory-only or separately retrieved packages are
disabled with an explanation.

## Download licenses and dataset provenance

`metadata/metadata.csv` preserves license names/URLs and dataset DOI/citation
columns supplied in CSV, TSV, XLSX, or Croissant manifests. Croissant component
terms follow the files expanded from that component. A dataset-wide list of
licenses is not applied to every component. IDC/NBIA license values take
precedence; conflicting component URLs are recorded in `LicenseConflict`.

For direct/DRS downloads with missing terms, the retriever makes a bounded,
best-effort lookup in TCIA's WordPress download records during finalization,
after payload transfer. Matching uses an explicit
`downloadID` (also accepted as `WordPressDownloadID` or `download_id`), an original
`ManifestURL`, or a unique original
manifest filename, in that order. A renamed file without identifying metadata or
an ambiguous filename may remain unresolved. A filename match is identified as
such in `LicenseSource`; it is not a verification of the manifest's contents.
Unavailable metadata does not prevent downloading. `DatasetDOI` identifies the
manifest's dataset separately from IDC's `source_DOI`.

## License

This project is licensed under the [Apache License 2.0](LICENSE).

You may use, reproduce, modify, and distribute this software under the terms of the Apache 2.0 License. It is provided "as is" without warranties or conditions of any kind. See the [LICENSE](LICENSE) file for the full license text, or visit [apache.org/licenses/LICENSE-2.0](https://www.apache.org/licenses/LICENSE-2.0).

## Testing

The CLI now includes automated tests focused on command-line option behavior.

### What is tested

- **Option parsing and normalization** in `core/app/options_test.go`
	- Validates defaults, aliases, and all supported CLI flags.
	- Verifies option interactions (for example, `--no-decompress` incompatibility with default MD5 validation).
	- Confirms special mode overrides (for example, `--server-friendly` values).
	- Covers prompt-based password input without interactive terminal dependency.

- **CLI process behavior** in `main_cli_test.go`
	- Verifies expected exit behavior for `--help`, `--version`, invalid flags, and invalid option combinations.
	- Uses a helper-process pattern so tests execute the real `main()` flow safely.

### Test design notes

- Tests are deterministic and do not require external network access.
- Option parsing uses a test seam (`ParseOptions(args, promptReader)`) so tests can validate behavior without mutating global process arguments.
- Existing CLI runtime behavior is preserved; `InitOptions()` still handles user-facing exit paths.

### Run tests locally

- Run option parser tests:

	```bash
	go test ./core/app -v
	```

- Run all Go tests (including CLI subprocess tests):

	```bash
	go test ./...
	```

## Acknowledgments

- [Grigory Evko](https://github.com/GrigoryEvko) for the original Go CLI NBIA retriever implementation 
- [Wails](https://wails.io/) for the Go + web desktop framework
- [Angular](https://angular.io/) for the frontend framework
- Portions of this codebase were developed with the assistance of AI tools (Claude by Anthropic, ChatGPT by OpenAI, etc).
