package app

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// IDC stores each DICOM instance as <CRDC instance UUID>.dcm under a
// series-version prefix. When IDC publishes a new version of a series it gets
// a new prefix, and changed or removed instances are absent from the new
// listing. Without intervention, files from the earlier version would stay in
// the series folder beside the current ones.
var idcInstanceFileName = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.dcm$`)

// idcVersionReport collects the series whose local files came from a
// different IDC version during one run.
type idcVersionReport struct {
	mu     sync.Mutex
	series int
	files  int
	emit   func(string)
}

func (r *idcVersionReport) record(line string, files int) {
	if r == nil {
		logger.Warnf("%s", line)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.series++
	r.files += files
	if r.emit != nil {
		r.emit(line)
	} else {
		logger.Warnf("%s", line)
	}
}

// summary returns a closing line for the run, or "" when nothing changed.
func (r *idcVersionReport) summary() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.series == 0 {
		return ""
	}
	return fmt.Sprintf("IDC has updated %d previously downloaded series; %d files from earlier versions were moved into the %q folder. Nothing was deleted.",
		r.series, r.files, legacyDownloadsDir)
}

// legacyDownloadsDir sits beside "metadata" in the output folder and holds
// every file set aside from an earlier IDC version of a series.
const legacyDownloadsDir = "legacy_downloads"

// supersededBase returns where files from an earlier version of seriesDir are
// kept: the series' path relative to outputDir, mirrored under
// <outputDir>/legacy_downloads, so files from different series never collide.
// A series folder outside outputDir keeps only its own name.
func supersededBase(outputDir, seriesDir string) string {
	root := filepath.Join(outputDir, legacyDownloadsDir)
	rel, err := filepath.Rel(outputDir, seriesDir)
	if outputDir == "" || err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		rel = filepath.Base(filepath.Clean(seriesDir))
	}
	return filepath.Join(root, rel)
}

// moveSupersededIDCFiles moves IDC instance files in seriesDir that are not in
// the current version's listing into a new folder under
// <outputDir>/legacy_downloads. Other files, such as partial downloads or
// anything a user added, are left alone, and nothing is deleted. It returns
// the folder used and the number of files moved.
func moveSupersededIDCFiles(outputDir, seriesDir string, current map[string]struct{}, now time.Time) (string, int, error) {
	entries, err := os.ReadDir(seriesDir)
	if os.IsNotExist(err) {
		return "", 0, nil
	}
	if err != nil {
		return "", 0, err
	}
	var stale []string
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !idcInstanceFileName.MatchString(name) {
			continue
		}
		if _, ok := current[name]; !ok {
			stale = append(stale, name)
		}
	}
	if len(stale) == 0 {
		return "", 0, nil
	}
	dest, err := newSupersededDir(supersededBase(outputDir, seriesDir), now)
	if err != nil {
		return "", 0, err
	}
	for i, name := range stale {
		if err := os.Rename(filepath.Join(seriesDir, name), filepath.Join(dest, name)); err != nil {
			return dest, i, err
		}
	}
	return dest, len(stale), nil
}

// newSupersededDir creates <base>--superseded-<timestamp> (and any missing
// parent folders), adding a counter if a folder with that name already exists.
func newSupersededDir(base string, now time.Time) (string, error) {
	if err := os.MkdirAll(filepath.Dir(base), 0755); err != nil {
		return "", err
	}
	base = filepath.Clean(base) + "--superseded-" + now.Format("20060102-150405")
	dest := base
	for i := 2; ; i++ {
		err := os.Mkdir(dest, 0755)
		if err == nil {
			return dest, nil
		}
		if !os.IsExist(err) {
			return "", err
		}
		dest = fmt.Sprintf("%s-%d", base, i)
	}
}
