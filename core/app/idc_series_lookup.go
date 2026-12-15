package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"time"
)

type SeriesMetadata struct {
	SeriesInstanceUID     string  `json:"SeriesInstanceUID"`
	SeriesAWSURL          string  `json:"series_aws_url"`
	SeriesSizeMB          float64 `json:"series_size_MB"`
	CollectionID          string  `json:"collection_id"`
	AnalysisResultID      string  `json:"analysis_result_id"`
	PatientID             string  `json:"PatientID"`
	PatientAge            string  `json:"PatientAge"`
	PatientSex            string  `json:"PatientSex"`
	StudyInstanceUID      string  `json:"StudyInstanceUID"`
	StudyDate             string  `json:"StudyDate"`
	StudyDescription      string  `json:"StudyDescription"`
	BodyPartExamined      string  `json:"BodyPartExamined"`
	Modality              string  `json:"Modality"`
	SOPClassUID           string  `json:"SOPClassUID"`
	SOPClassName          string  `json:"sop_class_name"`
	TransferSyntaxUID     string  `json:"TransferSyntaxUID"`
	TransferSyntaxName    string  `json:"transfer_syntax_name"`
	Manufacturer          string  `json:"Manufacturer"`
	ManufacturerModelName string  `json:"ManufacturerModelName"`
	SeriesDate            string  `json:"SeriesDate"`
	SeriesDescription     string  `json:"SeriesDescription"`
	SeriesNumber          string  `json:"SeriesNumber"`
	InstanceCount         int64   `json:"instanceCount"`
	LicenseShortName      string  `json:"license_short_name"`
	AWSBucket             string  `json:"aws_bucket"`
	CRDCSeriesUUID        string  `json:"crdc_series_uuid"`
	SourceDOI             string  `json:"source_DOI"`
	historical            bool
}

const (
	idcPublicSQLURL   = "https://api.imaging.datacommons.cancer.gov/v3/sql"
	idcRESTBatchSize  = 200
	idcHistoryColumns = "SeriesInstanceUID,series_aws_url,series_size_MB,collection_id,PatientID,StudyInstanceUID,Modality,aws_bucket,crdc_series_uuid"
)

// A current identity can supply citation fields absent from the history index.
// If the matching current rows disagree, the historical row has no inferred citation.
const idcHistoryCitationJoin = `) h
LEFT JOIN LATERAL (
	SELECT MIN(c.source_DOI) AS source_DOI, MIN(c.analysis_result_id) AS analysis_result_id
	FROM "index" c
	WHERE c.SeriesInstanceUID = h.SeriesInstanceUID
	  AND c.collection_id = h.collection_id
	  AND c.StudyInstanceUID = h.StudyInstanceUID
	  AND c.PatientID = h.PatientID
	  AND c.Modality = h.Modality
	HAVING COUNT(DISTINCT (c.source_DOI, c.analysis_result_id)) = 1
) citation ON TRUE`

var (
	idcUIDPattern        = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+)+$`)
	idcBucketPattern     = regexp.MustCompile(`^idc-open-data(?:-[a-z0-9-]+)?$`)
	idcSeriesUUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$`)
)

// idcLookup names the IDC table a scoped query reads and how it picks rows.
type idcLookup int

const (
	// idcCurrent reads the current release.
	idcCurrent idcLookup = iota
	// idcExactRevision reads the revision named by an exact storage locator.
	idcExactRevision
	// idcRetainedRevision reads the newest revision IDC retained for a
	// SeriesInstanceUID that is no longer in the current release.
	idcRetainedRevision
)

// idcNewestRetainedRevision keeps one prior_versions_index row per requested
// UID: the revision that stayed in IDC through the latest release. A row with
// no recorded release never outranks one that has it, whatever the database's
// default null ordering. The other keys only make the choice deterministic.
const idcNewestRetainedRevision = "ROW_NUMBER() OVER (PARTITION BY SeriesInstanceUID " +
	"ORDER BY max_idc_version DESC NULLS LAST, min_idc_version DESC NULLS LAST, crdc_series_uuid) AS idc_revision_rank"

type idcSelector struct {
	Kind  string
	Value string
}

func validIDCStorageURL(value string) bool {
	u, err := url.Parse(value)
	return err == nil && u.Scheme == "s3" && idcBucketPattern.MatchString(u.Hostname()) && u.Port() == "" &&
		u.User == nil && u.Path != "" && u.Path != "/" && u.RawQuery == "" && !u.ForceQuery &&
		!strings.ContainsAny(value, "# \t\r\n")
}

func loadIDCMetadata(ctx context.Context, client *http.Client, callbacks Callbacks, uids, uris map[string]struct{}, options *Options) (_ map[string]*SeriesMetadata, _ map[string]string, lookupErr error) {
	defer func() {
		if lookupErr != nil && ctx.Err() == nil {
			callbacks.emitStderr(lookupErr.Error() + "\n")
		}
	}()
	metadata := make(map[string]*SeriesMetadata)
	byUID := make(map[string]string)
	selectors := make([]idcSelector, 0, len(uids)+len(uris))
	for uid := range uids {
		if len(uid) <= 64 && idcUIDPattern.MatchString(uid) {
			selectors = append(selectors, idcSelector{"uid", uid})
		}
	}
	for uri := range uris {
		if !validIDCStorageURL(uri) {
			return nil, nil, fmt.Errorf("invalid IDC S3 series locator")
		}
		selectors = append(selectors, idcSelector{"s3_uri", uri})
	}
	if len(selectors) == 0 {
		return metadata, byUID, nil
	}
	sort.Slice(selectors, func(i, j int) bool {
		a, b := selectors[i], selectors[j]
		return a.Kind < b.Kind || a.Kind == b.Kind && a.Value < b.Value
	})
	sqlURL := options.idcRESTURL
	if sqlURL == "" {
		sqlURL = idcPublicSQLURL
	}
	if client == nil {
		client = http.DefaultClient
	}
	callbacks.reportIDCPreparation("Resolving IDC series metadata…")
	retained := 0
	for offset := 0; offset < len(selectors); offset += idcRESTBatchSize {
		end := min(offset+idcRESTBatchSize, len(selectors))
		batch := selectors[offset:end]
		if err := queryIDCScopedREST(ctx, client, sqlURL, batch, idcCurrent, metadata, byUID); err != nil {
			return nil, nil, err
		}
		var missingLocators, missingUIDs []idcSelector
		for _, selector := range batch {
			switch {
			case selector.Kind == "s3_uri" && metadata[selector.Value] == nil:
				missingLocators = append(missingLocators, selector)
			case selector.Kind == "uid" && byUID[selector.Value] == "":
				missingUIDs = append(missingUIDs, selector)
			}
		}
		if len(missingLocators) > 0 {
			if err := queryIDCScopedREST(ctx, client, sqlURL, missingLocators, idcExactRevision, metadata, byUID); err != nil {
				return nil, nil, fmt.Errorf("historical IDC series: %w", err)
			}
		}
		// A UID that left the current release still resolves to the revision
		// IDC retained for it. Only a UID that neither index knows is returned
		// unresolved, which is what sends it to NBIA; a failed query stops the
		// run instead, so an IDC outage never reroutes series to NBIA.
		if len(missingUIDs) > 0 {
			if err := queryIDCScopedREST(ctx, client, sqlURL, missingUIDs, idcRetainedRevision, metadata, byUID); err != nil {
				return nil, nil, fmt.Errorf("historical IDC series: %w", err)
			}
			for _, selector := range missingUIDs {
				if uri := byUID[selector.Value]; uri != "" {
					retained++
					logger.Infof("Series %s is not in the current IDC release; using the newest revision IDC retained: %s",
						selector.Value, uri)
				}
			}
		}
		callbacks.reportIDCPreparation(fmt.Sprintf("Resolved IDC metadata · %d / %d selectors checked", end, len(selectors)))
	}
	if retained > 0 {
		callbacks.emitStdout(fmt.Sprintf("%d %s not in the current IDC release; downloading the newest revision IDC retained for %s.\n",
			retained, pluralIDC(retained, "series is", "series are"), pluralIDC(retained, "it", "each")))
	}
	return metadata, byUID, nil
}

func pluralIDC(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func queryIDCScopedREST(ctx context.Context, client *http.Client, endpoint string, inputs []idcSelector, lookup idcLookup, metadata map[string]*SeriesMetadata, byUID map[string]string) error {
	historical := lookup != idcCurrent
	var conditions []string
	var params []string
	for _, key := range []struct{ kind, column string }{{"uid", "SeriesInstanceUID"}, {"s3_uri", "series_aws_url"}} {
		var placeholders []string
		for _, input := range inputs {
			if input.Kind == key.kind {
				placeholders = append(placeholders, "?")
				params = append(params, input.Value)
			}
		}
		if len(placeholders) != 0 {
			conditions = append(conditions, key.column+" IN ("+strings.Join(placeholders, ",")+")")
		}
	}
	fields := reflect.TypeFor[SeriesMetadata]()
	var columns []string
	for i := 0; i < fields.NumField(); i++ {
		if field, ok := fields.Field(i).Tag.Lookup("json"); ok {
			columns = append(columns, field)
		}
	}
	where := strings.Join(conditions, " OR ")
	query := "SELECT " + strings.Join(columns, ",") + ` FROM "index" WHERE ` + where
	switch lookup {
	case idcExactRevision:
		// The same stored revision can span multiple release intervals.
		query = "SELECT DISTINCT h.*, citation.source_DOI, citation.analysis_result_id FROM (SELECT " +
			idcHistoryColumns + " FROM prior_versions_index WHERE " + where + idcHistoryCitationJoin
	case idcRetainedRevision:
		query = "SELECT DISTINCT h.*, citation.source_DOI, citation.analysis_result_id FROM (SELECT " +
			idcHistoryColumns + " FROM (SELECT " + idcHistoryColumns + ", " + idcNewestRetainedRevision +
			" FROM prior_versions_index WHERE " + where + ") ranked WHERE idc_revision_rank = 1" + idcHistoryCitationJoin
	}
	request := map[string]any{
		"sql":      query,
		"params":   params,
		"max_rows": 1000,
	}
	var response struct {
		Rows      []*SeriesMetadata `json:"rows"`
		RowCount  int               `json:"row_count"`
		Truncated *bool             `json:"truncated"`
	}
	if err := postIDCJSON(ctx, client, endpoint, request, &response, 15*time.Second); err != nil {
		return fmt.Errorf("scoped IDC REST lookup failed: %w", err)
	}
	if response.Rows == nil || response.Truncated == nil || *response.Truncated || response.RowCount != len(response.Rows) {
		return fmt.Errorf("IDC REST returned incomplete series results")
	}
	requested := make(map[idcSelector]bool, len(inputs))
	for _, input := range inputs {
		requested[input] = true
	}
	seen := make(map[idcSelector]bool, len(inputs))
	for _, row := range response.Rows {
		if row == nil || len(row.SeriesInstanceUID) > 64 || !idcUIDPattern.MatchString(row.SeriesInstanceUID) ||
			!validIDCStorageURL(row.SeriesAWSURL) || historical && !idcSeriesUUIDPattern.MatchString(row.CRDCSeriesUUID) {
			return fmt.Errorf("IDC REST returned inconsistent series metadata")
		}
		uid := idcSelector{"uid", row.SeriesInstanceUID}
		locator := idcSelector{"s3_uri", row.SeriesAWSURL}
		if !requested[uid] && !requested[locator] {
			return fmt.Errorf("IDC REST returned a series outside the requested selectors")
		}
		for _, key := range []idcSelector{uid, locator} {
			if requested[key] {
				if seen[key] {
					return fmt.Errorf("IDC REST found an ambiguous series; use an exact storage locator")
				}
				seen[key] = true
			}
		}
		row.historical = historical
		if previous := metadata[row.SeriesAWSURL]; previous != nil && *previous != *row {
			return fmt.Errorf("IDC REST returned conflicting metadata for the same series locator")
		}
		metadata[row.SeriesAWSURL] = row
		if requested[uid] {
			byUID[row.SeriesInstanceUID] = row.SeriesAWSURL
		}
	}
	return nil
}

func postIDCJSON(ctx context.Context, client *http.Client, endpoint string, request, response any, timeout time.Duration) error {
	ctxRequest, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	data, err := json.Marshal(request)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctxRequest, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("invalid IDC lookup endpoint")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	lookupClient := *client
	lookupClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := lookupClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("IDC REST is unavailable; retry this manifest")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusTooManyRequests {
		return fmt.Errorf("IDC lookup is busy; retry this manifest shortly")
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("IDC lookup failed (HTTP %d)", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
	if err != nil || len(raw) > 8<<20 || json.Unmarshal(raw, response) != nil {
		return fmt.Errorf("invalid IDC lookup response")
	}
	return nil
}
