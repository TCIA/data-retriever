# TCIA Data Retriever for Python

Use a manifest to download files from The Cancer Imaging Archive (TCIA) in a
Python script, notebook, or terminal. The package includes the command-line
retriever and uses the same transfer engine as the desktop app. It runs without
a desktop session and has no Python runtime dependencies.

Visit the [TCIA Data Retriever page](https://www.cancerimagingarchive.net/tcia-data-retriever/)
for desktop downloads and help.

## Install

The package requires Python 3.10 or later. Wheels are available for Windows
(x86-64), Linux (x86-64 with glibc 2.17 or later), and macOS 11 or later
(Intel and Apple silicon).

```bash
python -m pip install --only-binary=:all: tcia-data-retriever
tcia-data-retriever --help
```

## Download from a manifest

Review the [TCIA data usage policy](https://www.cancerimagingarchive.net/data-usage-policies-and-restrictions/)
before setting `accept_data_policy=True` in Python or passing
`--accept-data-policy` on the command line.

```python
from tcia_data_retriever import download

report = download("manifest.csv", "./images", accept_data_policy=True)
print(report["downloaded"], report["failed"])
```

```bash
tcia-data-retriever --input manifest.csv --output ./images --accept-data-policy
```

`download()` streams progress in terminals and notebooks and returns a summary
on success. A failed or partial download raises `DownloadError`. Inspect its
`report` attribute for the summary when one is available. Optional arguments
include `processes` (default 8), `max_retries` (default 3), `skip_existing`
(default `False`), and `directory_mode` (`"descriptive"` or `"classic"`).
Use `progress="plain"` for line-by-line logs.

## Download controlled-access data

You need approved access and your own JSON credential file. Pass the file path
as `credential_file` in Python or `--auth` on the command line.

```python
from tcia_data_retriever import download

report = download(
    "controlled_manifest.csv",
    "./images",
    accept_data_policy=True,
    credential_file="/path/to/credentials.json",
)
```

The Python and command-line interfaces read the supplied key for the current
run. Supply the path on each controlled-access run.

## Command-line and build details

Run `tcia-data-retriever --help` or `python -m tcia_data_retriever --help` to list
command-line options. In Python, `build_info()` returns the package version,
source commit, and executable SHA-256 checksum. `executable()` returns the path
to the bundled executable.

See [CLI progress and credential handling](https://github.com/TCIA/data-retriever/blob/main/docs/cli-progress-and-credentials.md#credentials)
for more details.
