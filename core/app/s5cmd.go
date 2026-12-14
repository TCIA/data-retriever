package app

import (
	"bufio"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

func loadS5cmdSeriesMapFromCSVs(outputDir string) (map[string]string, error) {
	seriesMap := make(map[string]string)
	metaDir := filepath.Join(outputDir, "metadata")

	files, err := os.ReadDir(metaDir)
	if err != nil {
		if os.IsNotExist(err) {
			return seriesMap, nil // No metadata dir yet, so no map.
		}
		return nil, fmt.Errorf("could not read metadata directory: %w", err)
	}

	for _, file := range files {
		if file.IsDir() || !strings.HasSuffix(file.Name(), "metadata.csv") {
			continue
		}

		filePath := filepath.Join(metaDir, file.Name())
		f, err := os.Open(filePath)
		if err != nil {
			logger.Warnf("Could not open metadata CSV %s: %v", filePath, err)
			continue
		}
		defer func() { _ = f.Close() }()

		reader := csv.NewReader(f)
		header, err := reader.Read()
		if err != nil {
			logger.Warnf("Could not read header from CSV %s: %v", filePath, err)
			continue
		}

		uriIndex, uidIndex := -1, -1
		for i, colName := range header {
			switch colName {
			case "OriginalS5cmdURI":
				uriIndex = i
			case "SeriesInstanceUID":
				uidIndex = i
			}
		}

		if uriIndex == -1 {
			continue // Ordinary download metadata has no IDC locators.
		}
		if uidIndex == -1 {
			logger.Warnf("Could not find required columns in %s", filePath)
			continue
		}

		for {
			record, err := reader.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				logger.Warnf("Error reading record from %s: %v", filePath, err)
				continue
			}
			if len(record) > uriIndex && len(record) > uidIndex {
				seriesMap[record[uriIndex]] = record[uidIndex]
			}
		}
	}

	return seriesMap, nil
}

// buildS5cmdFileInfo constructs a FileInfo for a single IDC s3 URI using the
// resolved IDC metadata map. Returns (fi, isNewJob, found). When found is
// false the URI was not in the IDC lookup and the caller should route the source
// (e.g. a SeriesInstanceUID) through the TCIA fallback instead.
func buildS5cmdFileInfo(originalURI string, seriesMeta map[string]*SeriesMetadata, outputDir string, processedSeries map[string]string, options *Options) (*FileInfo, bool, bool) {
	meta, ok := seriesMeta[originalURI]
	if !ok {
		return nil, false, false
	}

	var fi *FileInfo
	isNewJob := false
	if seriesUID, exists := processedSeries[originalURI]; exists {
		logger.Infof("Queueing sync job for existing series: %s", originalURI)
		fi = &FileInfo{
			DownloadURL:       originalURI,
			SeriesInstanceUID: seriesUID,
			OriginalS5cmdURI:  originalURI,
			IsSyncJob:         true,
		}
	} else {
		isNewJob = true
		logger.Infof("Queueing new copy job for series: %s", originalURI)
		fi = &FileInfo{
			DownloadURL:       originalURI,
			SeriesInstanceUID: originalURI,
			OriginalS5cmdURI:  originalURI,
			IsSyncJob:         false,
		}
	}

	fi.SeriesInstanceUID = meta.SeriesInstanceUID
	fi.FileSize = strconv.FormatInt(int64(meta.SeriesSizeMB*1000*1000), 10)
	fi.PatientID = meta.PatientID
	fi.PatientAge = meta.PatientAge
	fi.PatientSex = meta.PatientSex
	fi.StudyInstanceUID = meta.StudyInstanceUID
	fi.Collection = meta.CollectionID
	fi.StudyDate = meta.StudyDate
	fi.StudyDesc = meta.StudyDescription
	fi.BodyPartExamined = meta.BodyPartExamined
	fi.Modality = meta.Modality
	fi.SOPClassUID = meta.SOPClassUID
	fi.SOPClassName = meta.SOPClassName
	fi.TransferSyntaxUID = meta.TransferSyntaxUID
	fi.TransferSyntaxName = meta.TransferSyntaxName
	fi.Manufacturer = meta.Manufacturer
	fi.ManufacturerModelName = meta.ManufacturerModelName
	fi.SeriesDate = meta.SeriesDate
	fi.SeriesNumber = meta.SeriesNumber
	fi.SeriesDescription = meta.SeriesDescription
	fi.InstanceCount = meta.InstanceCount
	fi.LicenseShortName = meta.LicenseShortName
	fi.AWSBucket = meta.AWSBucket
	fi.CRDCSeriesUUID = meta.CRDCSeriesUUID
	fi.SourceDOI = meta.SourceDOI
	fi.AnalysisResultID = meta.AnalysisResultID
	if meta.historical {
		// This DOI identifies the dataset selected by the historical locator.
		fi.DatasetDOI = normalizeDatasetDOI(meta.SourceDOI)
	}

	var finalDirPath string
	// The history index carries UIDs but omits dates and descriptions.
	if options.DirectoryMode == "descriptive" && !meta.historical {
		collection, patientID, studySegment, seriesSegment := descriptiveOutputSegments(
			fi.Collection,
			fi.PatientID,
			fi.StudyDate,
			fi.StudyDesc,
			fi.StudyInstanceUID,
			fi.SeriesNumber,
			fi.SeriesDescription,
			fi.SeriesInstanceUID,
		)
		finalDirPath = filepath.Join(outputDir, collection, patientID, studySegment, seriesSegment)
	} else {
		finalDirPath = filepath.Join(outputDir, sanitizePathSegment(fi.Collection),
			sanitizePathSegment(fi.PatientID), sanitizePathSegment(fi.StudyInstanceUID), fi.SeriesInstanceUID)
	}
	if meta.historical {
		// Different IDC revisions can share a DICOM SeriesInstanceUID.
		finalDirPath += "--" + meta.CRDCSeriesUUID
	}

	// The transfer worker creates this directory when it starts the job.
	fi.S5cmdManifestPath = finalDirPath

	return fi, isNewJob, true
}

// decodeS5cmd parses an s5cmd or .tcia manifest. Bare SeriesInstanceUID lines
// that don't resolve via the IDC lookup are returned as tciaFallbackUIDs so
// the caller can route them through the TCIA streaming/batch path. When the
// fallback list is empty the function writes metadata.csv and initializes
// completion status itself, preserving prior behavior for pure IDC inputs;
// when there are fallback UIDs the caller is responsible for writing combined
// metadata after the TCIA side completes.
func decodeS5cmd(ctx context.Context, client *http.Client, filePath string, outputDir string, processedSeries map[string]string, callbacks Callbacks, options *Options) ([]*FileInfo, int, []string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("open manifest: %w", err)
	}
	defer func() { _ = file.Close() }()

	type manifestEntry struct {
		uri string
		uid string
	}
	var entries []manifestEntry
	requestedUIDs := make(map[string]struct{})
	requestedURIs := make(map[string]struct{})
	numDotRe := regexp.MustCompile(`^[0-9][0-9.]*$`)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		parts := strings.Fields(scanner.Text())
		switch {
		case len(parts) >= 2 && parts[0] == "cp":
			entries = append(entries, manifestEntry{uri: parts[1]})
			requestedURIs[parts[1]] = struct{}{}
		case len(parts) == 1 && strings.HasPrefix(parts[0], "s3://"):
			entries = append(entries, manifestEntry{uri: parts[0]})
			requestedURIs[parts[0]] = struct{}{}
		case len(parts) == 1 && numDotRe.MatchString(parts[0]):
			entries = append(entries, manifestEntry{uid: parts[0]})
			requestedUIDs[parts[0]] = struct{}{}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, 0, nil, fmt.Errorf("read manifest: %w", err)
	}
	if len(entries) > 0 {
		defer callbacks.reportIDCPreparation("")
	}
	seriesMeta, nbiaLookup, err := loadIDCMetadata(ctx, client, callbacks, requestedUIDs, requestedURIs, options)
	if err != nil {
		return nil, 0, nil, err
	}

	var jobsToProcess []*FileInfo
	var tciaFallbackUIDs []string
	var newJobs int
	if len(entries) > 0 {
		callbacks.reportIDCPreparation(fmt.Sprintf("Preparing download jobs · %d manifest entries", len(entries)))
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, 0, nil, err
		}
		uri := entry.uri
		if entry.uid != "" {
			uri = nbiaLookup[entry.uid]
		}
		fi, isNew, found := buildS5cmdFileInfo(uri, seriesMeta, outputDir, processedSeries, options)
		if !found {
			if entry.uid != "" {
				tciaFallbackUIDs = append(tciaFallbackUIDs, entry.uid)
				continue
			}
			callbacks.emitStderr("An S3 location in the manifest is absent from both the current and historical IDC indexes. Verify the manifest before retrying.\n")
			return nil, 0, nil, fmt.Errorf("a manifest location is absent from both IDC indexes")
		}
		if isNew {
			newJobs++
		}
		jobsToProcess = append(jobsToProcess, fi)
	}

	if len(tciaFallbackUIDs) == 0 {
		csvPath := filepath.Join(outputDir, "metadata", "metadata.csv")
		if err := WriteAllMetadataToCSV(jobsToProcess, csvPath); err != nil {
			logger.Errorf("Failed to save combined CSV: %v", err)
		} else {
			callbacks.emitStdout(fmt.Sprintf("Saved metadata for %d files to %s\n", len(jobsToProcess), csvPath))
		}
		if err := InitCompletionStatus(outputDir, jobsToProcess); err != nil {
			logger.Errorf("Failed to init completion status: %v", err)
		}
	}

	logger.Infof("Found %d s5cmd jobs to process (%d new, %d existing); %d UIDs deferred to TCIA",
		len(jobsToProcess), newJobs, len(jobsToProcess)-newJobs, len(tciaFallbackUIDs))
	return jobsToProcess, newJobs, tciaFallbackUIDs, nil
}

// decodeSpreadsheetSplit reads SeriesInstanceUIDs from a CSV/TSV/XLSX file and
// partitions them: UIDs present in the IDC lookup become s5cmd FileInfos;
// the rest are returned for the caller to feed through the TCIA path. Never
// writes metadata.csv itself — the caller is expected to combine s5cmd and
// TCIA results and write once.
func decodeSpreadsheetSplit(ctx context.Context, client *http.Client, filePath string, outputDir string, processedSeries map[string]string, callbacks Callbacks, options *Options) ([]*FileInfo, int, []string, error) {
	seriesUIDs, err := getSeriesInstanceUIDsFromSpreadsheet(filePath)
	if err != nil {
		return nil, 0, nil, err
	}

	requestedUIDs := make(map[string]struct{}, len(seriesUIDs))
	for i, uid := range seriesUIDs {
		seriesUIDs[i] = strings.TrimSpace(uid)
		if seriesUIDs[i] != "" {
			requestedUIDs[seriesUIDs[i]] = struct{}{}
		}
	}
	if len(requestedUIDs) > 0 {
		defer callbacks.reportIDCPreparation("")
	}
	seriesMeta, nbiaLookup, err := loadIDCMetadata(ctx, client, callbacks, requestedUIDs, nil, options)
	if err != nil {
		return nil, 0, nil, err
	}

	var jobsToProcess []*FileInfo
	var tciaFallbackUIDs []string
	var newJobs int
	seen := make(map[string]struct{})
	if len(requestedUIDs) > 0 {
		callbacks.reportIDCPreparation(fmt.Sprintf("Preparing download jobs · %d series", len(requestedUIDs)))
	}
	for _, uid := range seriesUIDs {
		if err := ctx.Err(); err != nil {
			return nil, 0, nil, err
		}
		if uid == "" {
			continue
		}
		if _, dup := seen[uid]; dup {
			continue
		}
		seen[uid] = struct{}{}

		originalURI := nbiaLookup[uid]
		if originalURI == "" {
			tciaFallbackUIDs = append(tciaFallbackUIDs, uid)
			continue
		}
		fi, isNew, found := buildS5cmdFileInfo(originalURI, seriesMeta, outputDir, processedSeries, options)
		if !found {
			tciaFallbackUIDs = append(tciaFallbackUIDs, uid)
			continue
		}
		if isNew {
			newJobs++
		}
		jobsToProcess = append(jobsToProcess, fi)
	}

	logger.Infof("Spreadsheet split: %d s5cmd jobs (%d new), %d UIDs deferred to TCIA",
		len(jobsToProcess), newJobs, len(tciaFallbackUIDs))
	return jobsToProcess, newJobs, tciaFallbackUIDs, nil
}
