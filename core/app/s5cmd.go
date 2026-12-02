package app

import (
	"bufio"
	"context"
	"encoding/csv"
	"fmt"
	"github.com/apache/arrow/go/v14/arrow"
	"github.com/apache/arrow/go/v14/arrow/array"
	"github.com/apache/arrow/go/v14/arrow/memory"
	"github.com/apache/arrow/go/v14/parquet/file"
	pqarrow "github.com/apache/arrow/go/v14/parquet/pqarrow"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type SeriesMetadata struct {
	SeriesInstanceUID     string
	series_aws_url        string
	series_size_MB        float64
	collection_id         string
	analysis_result_id    string
	PatientID             string
	PatientAge            string
	PatientSex            string
	StudyInstanceUID      string
	StudyDate             string
	StudyDescription      string
	BodyPartExamined      string
	Modality              string
	SOPClassUID           string
	sop_class_name        string
	TransferSyntaxUID     string
	transfer_syntax_name  string
	Manufacturer          string
	ManufacturerModelName string
	SeriesDate            string
	SeriesDescription     string
	SeriesNumber          string
	instanceCount         int64
	license_short_name    string
	aws_bucket            string
	crdc_series_uuid      string
	source_DOI            string
}

// stringArray is satisfied by both *array.String (utf8) and
// *array.LargeString (large_utf8) — different parquet writers pick
// different offset widths for the same logical string column.
type stringArray interface {
	IsNull(i int) bool
	Value(i int) string
}

func safeStringCol(schema *arrow.Schema, cols []arrow.Array, name string) stringArray {
	idxs := schema.FieldIndices(name)
	if len(idxs) == 0 {
		return nil
	}
	switch col := cols[idxs[0]].(type) {
	case *array.String:
		return col
	case *array.LargeString:
		return col
	default:
		return nil
	}
}

func safeFloat64Col(schema *arrow.Schema, cols []arrow.Array, name string) *array.Float64 {
	idxs := schema.FieldIndices(name)
	if len(idxs) == 0 {
		return nil
	}
	col, _ := cols[idxs[0]].(*array.Float64)
	return col
}

// stringVal returns "" if the column is missing or the cell is null.
func stringVal(col stringArray, i int) string {
	if col == nil || col.IsNull(i) {
		return ""
	}
	return col.Value(i)
}

// float64Val returns nil if the column is missing or the cell is null.
func float64Val(col *array.Float64, i int) *float64 {
	if col == nil || col.IsNull(i) {
		return nil
	}
	v := col.Value(i)
	return &v
}

func safeInt64Col(schema *arrow.Schema, cols []arrow.Array, name string) *array.Int64 {
	idxs := schema.FieldIndices(name)
	if len(idxs) == 0 {
		return nil
	}
	col, _ := cols[idxs[0]].(*array.Int64)
	return col
}

func int64Val(col *array.Int64, i int) *int64 {
	if col == nil || col.IsNull(i) {
		return nil
	}
	v := col.Value(i)
	return &v
}

func loadSeriesMetadataFromParquet(
	ctx context.Context,
	section *io.SectionReader,
	requestedUIDs, requestedURIs map[string]struct{},
	meta map[string]*SeriesMetadata,
	metaFromSeries map[string]string,
	report func(int64, int64),
) error {
	pqReader, err := file.NewParquetReader(section)
	if err != nil {
		return fmt.Errorf("open Parquet index: %w", err)
	}
	defer pqReader.Close()
	total := pqReader.NumRows()
	var scanned int64
	lastReport := time.Now()

	mem := memory.NewGoAllocator()

	props := pqarrow.ArrowReadProperties{
		BatchSize: 8192, // THIS is where batch size goes
	}

	arrowReader, err := pqarrow.NewFileReader(pqReader, props, mem)
	if err != nil {
		return fmt.Errorf("failed to create Arrow reader: %w", err)
	}

	recReader, err := arrowReader.GetRecordReader(
		ctx,
		nil, // all columns
		nil, // all row groups
	)

	if err != nil {
		return fmt.Errorf("failed to get record reader: %w", err)
	}
	defer recReader.Release()

	logger.Debugf("record reader schema: %v", recReader.Schema())
	schema := recReader.Schema()
	for _, f := range schema.Fields() {
		logger.Debugf("Column: %s, Type: %v", f.Name, f.Type)
	}

	logger.Debugf("parquet row groups: %d", pqReader.NumRowGroups())
	for recReader.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec := recReader.Record()
		schema := rec.Schema()
		cols := rec.Columns()

		uidCol := safeStringCol(schema, cols, "SeriesInstanceUID")
		urlCol := safeStringCol(schema, cols, "series_aws_url")
		fileSizeCol := safeFloat64Col(schema, cols, "series_size_MB")
		collectionIDCol := safeStringCol(schema, cols, "collection_id")
		analysisResultCol := safeStringCol(schema, cols, "analysis_result_id")
		patientIDCol := safeStringCol(schema, cols, "PatientID")
		patientAgeCol := safeStringCol(schema, cols, "PatientAge")
		patientSexCol := safeStringCol(schema, cols, "PatientSex")
		studyUIDCol := safeStringCol(schema, cols, "StudyInstanceUID")
		studyDateCol := safeStringCol(schema, cols, "StudyDate")
		studyDescCol := safeStringCol(schema, cols, "StudyDescription")
		bodyPartCol := safeStringCol(schema, cols, "BodyPartExamined")
		modalityCol := safeStringCol(schema, cols, "Modality")
		sopClassUIDCol := safeStringCol(schema, cols, "SOPClassUID")
		sopClassNameCol := safeStringCol(schema, cols, "sop_class_name")
		transferSyntaxUIDCol := safeStringCol(schema, cols, "TransferSyntaxUID")
		transferSyntaxNameCol := safeStringCol(schema, cols, "transfer_syntax_name")
		manufacturerCol := safeStringCol(schema, cols, "Manufacturer")
		manufacturerModelCol := safeStringCol(schema, cols, "ManufacturerModelName")
		seriesDateCol := safeStringCol(schema, cols, "SeriesDate")
		seriesNumCol := safeStringCol(schema, cols, "SeriesNumber")
		seriesDescCol := safeStringCol(schema, cols, "SeriesDescription")
		instanceCountCol := safeInt64Col(schema, cols, "instanceCount")
		licenseCol := safeStringCol(schema, cols, "license_short_name")
		awsBucketCol := safeStringCol(schema, cols, "aws_bucket")
		crdcUUIDCol := safeStringCol(schema, cols, "crdc_series_uuid")
		sourceDOICol := safeStringCol(schema, cols, "source_DOI")

		if uidCol == nil || urlCol == nil {
			return fmt.Errorf("parquet file missing required column 'SeriesInstanceUID' or 'series_aws_url'")
		}

		rows := int(rec.NumRows())
		for i := 0; i < rows; i++ {
			if uidCol.IsNull(i) || urlCol.IsNull(i) {
				continue
			}
			uid := uidCol.Value(i)
			url := urlCol.Value(i)
			_, wantsUID := requestedUIDs[uid]
			_, wantsURI := requestedURIs[url]
			if !wantsUID && !wantsURI {
				continue
			}

			// Skip if already present — preserves existing entries
			if _, exists := meta[url]; exists {
				continue
			}

			fileSize := float64Val(fileSizeCol, i)
			instanceCnt := int64Val(instanceCountCol, i)

			entry := SeriesMetadata{
				SeriesInstanceUID:     uid,
				series_aws_url:        url,
				collection_id:         stringVal(collectionIDCol, i),
				analysis_result_id:    stringVal(analysisResultCol, i),
				PatientID:             stringVal(patientIDCol, i),
				PatientAge:            stringVal(patientAgeCol, i),
				PatientSex:            stringVal(patientSexCol, i),
				StudyInstanceUID:      stringVal(studyUIDCol, i),
				StudyDate:             stringVal(studyDateCol, i),
				StudyDescription:      stringVal(studyDescCol, i),
				BodyPartExamined:      stringVal(bodyPartCol, i),
				Modality:              stringVal(modalityCol, i),
				SOPClassUID:           stringVal(sopClassUIDCol, i),
				sop_class_name:        stringVal(sopClassNameCol, i),
				TransferSyntaxUID:     stringVal(transferSyntaxUIDCol, i),
				transfer_syntax_name:  stringVal(transferSyntaxNameCol, i),
				Manufacturer:          stringVal(manufacturerCol, i),
				ManufacturerModelName: stringVal(manufacturerModelCol, i),
				SeriesDate:            stringVal(seriesDateCol, i),
				SeriesNumber:          stringVal(seriesNumCol, i),
				SeriesDescription:     stringVal(seriesDescCol, i),
				license_short_name:    stringVal(licenseCol, i),
				aws_bucket:            stringVal(awsBucketCol, i),
				crdc_series_uuid:      stringVal(crdcUUIDCol, i),
				source_DOI:            stringVal(sourceDOICol, i),
			}
			if fileSize != nil {
				entry.series_size_MB = *fileSize
			}
			if instanceCnt != nil {
				entry.instanceCount = *instanceCnt
			}

			meta[url] = &entry
			metaFromSeries[uid] = url
		}
		scanned += rec.NumRows()
		if scanned == total || time.Since(lastReport) >= 500*time.Millisecond {
			report(scanned, total)
			lastReport = time.Now()
		}
	}

	if err := recReader.Err(); err != nil && err != io.EOF {
		return fmt.Errorf("read Parquet records: %w", err)
	}

	return nil
}

// loadS5cmdSeriesMapFromCSVs scans all '*-metadata.csv' files in the metadata
// directory to build a map of previously downloaded s5cmd series.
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

		if uriIndex == -1 || uidIndex == -1 {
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

// loadParquetMetadata resolves the manifest against the current and historical
// indexes in their existing order. It retains only rows needed by this run.
func loadParquetMetadata(ctx context.Context, client *http.Client, callbacks Callbacks, requestedUIDs, requestedURIs map[string]struct{}, options *Options) (map[string]*SeriesMetadata, map[string]string, error) {
	seriesMeta := make(map[string]*SeriesMetadata)
	nbiaLookup := make(map[string]string)
	if len(requestedUIDs)+len(requestedURIs) == 0 {
		return seriesMeta, nbiaLookup, nil
	}

	report := callbacks.reportIDCPreparation
	report("Preparing IDC series metadata…")
	dir := options.idcIndexCacheDir
	if dir == "" {
		base, err := os.UserCacheDir()
		if err != nil {
			return nil, nil, fmt.Errorf("locate IDC index cache: %w", err)
		}
		dir = filepath.Join(base, "net.cancerimagingarchive.tciadataretriever", "idc-gcs")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, nil, fmt.Errorf("create IDC index cache: %w", err)
	}
	indexes := []struct{ label, name string }{
		{"current", "idc_index.parquet"},
		{"historical", "prior_versions_index.parquet"},
	}
	for _, index := range indexes {
		path := filepath.Join(dir, index.name+".cache")
		f, data, err := openIDCIndex(ctx, client, idcIndexURL+index.name, path, index.label, report)
		if err != nil {
			if ctx.Err() == nil {
				callbacks.emitStderr(fmt.Sprintf("Could not validate the IDC %s index. Check access to storage.googleapis.com and retry.\n", index.label))
			}
			return nil, nil, fmt.Errorf("check IDC %s index: %w", index.label, err)
		}
		report(fmt.Sprintf("Matching manifest against the IDC %s index…", index.label))
		err = loadSeriesMetadataFromParquet(ctx, data, requestedUIDs, requestedURIs, seriesMeta, nbiaLookup, func(scanned, total int64) {
			report(fmt.Sprintf("Matching IDC %s index · %d / %d rows", index.label, scanned, total))
		})
		_ = f.Close()
		if err != nil {
			return nil, nil, fmt.Errorf("read IDC %s index: %w", index.label, err)
		}
	}
	return seriesMeta, nbiaLookup, nil
}

// buildS5cmdFileInfo constructs a FileInfo for a single IDC s3 URI using the
// parquet-derived metadata map. Returns (fi, isNewJob, found). When found is
// false the URI was not in the parquet and the caller should route the source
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
	fi.FileSize = strconv.FormatInt(int64(meta.series_size_MB*1000*1000), 10)
	fi.PatientID = meta.PatientID
	fi.PatientAge = meta.PatientAge
	fi.PatientSex = meta.PatientSex
	fi.StudyInstanceUID = meta.StudyInstanceUID
	fi.Collection = meta.collection_id
	fi.StudyDate = meta.StudyDate
	fi.StudyDesc = meta.StudyDescription
	fi.BodyPartExamined = meta.BodyPartExamined
	fi.Modality = meta.Modality
	fi.SOPClassUID = meta.SOPClassUID
	fi.SOPClassName = meta.sop_class_name
	fi.TransferSyntaxUID = meta.TransferSyntaxUID
	fi.TransferSyntaxName = meta.transfer_syntax_name
	fi.Manufacturer = meta.Manufacturer
	fi.ManufacturerModelName = meta.ManufacturerModelName
	fi.SeriesDate = meta.SeriesDate
	fi.SeriesNumber = meta.SeriesNumber
	fi.SeriesDescription = meta.SeriesDescription
	fi.InstanceCount = meta.instanceCount
	fi.LicenseShortName = meta.license_short_name
	fi.AWSBucket = meta.aws_bucket
	fi.CRDCSeriesUUID = meta.crdc_series_uuid
	fi.SourceDOI = meta.source_DOI
	fi.AnalysisResultID = meta.analysis_result_id

	var finalDirPath string
	if options.DirectoryMode == "descriptive" {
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
		finalDirPath = filepath.Join(outputDir, fi.Collection, fi.PatientID, fi.StudyInstanceUID, fi.SeriesInstanceUID)
	}

	// The transfer worker creates this directory when it starts the job.
	fi.S5cmdManifestPath = finalDirPath

	return fi, isNewJob, true
}

// decodeS5cmd parses an s5cmd or .tcia manifest. Bare SeriesInstanceUID lines
// that don't resolve via the parquet index are returned as tciaFallbackUIDs so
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
	defer file.Close()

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
	seriesMeta, nbiaLookup, err := loadParquetMetadata(ctx, client, callbacks, requestedUIDs, requestedURIs, options)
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
			callbacks.emitStderr("An S3 location in the manifest is absent from the current and historical IDC indexes. Verify the manifest before retrying.\n")
			return nil, 0, nil, fmt.Errorf("a manifest location is absent from the current and historical IDC indexes")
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
// partitions them: UIDs present in the parquet index become s5cmd FileInfos;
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
	seriesMeta, nbiaLookup, err := loadParquetMetadata(ctx, client, callbacks, requestedUIDs, nil, options)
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
