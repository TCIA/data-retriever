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
}

const (
	idcPublicSQLURL  = "https://api.imaging.datacommons.cancer.gov/v3/sql"
	idcRESTBatchSize = 200
)

var (
	idcUIDPattern    = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+)+$`)
	idcBucketPattern = regexp.MustCompile(`^idc-open-data(?:-[a-z0-9-]+)?$`)
)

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
	for offset := 0; offset < len(selectors); offset += idcRESTBatchSize {
		end := min(offset+idcRESTBatchSize, len(selectors))
		if err := queryIDCScopedREST(ctx, client, sqlURL, selectors[offset:end], metadata, byUID); err != nil {
			return nil, nil, err
		}
		callbacks.reportIDCPreparation(fmt.Sprintf("Resolved IDC metadata · %d / %d selectors checked", end, len(selectors)))
	}
	return metadata, byUID, nil
}

func queryIDCScopedREST(ctx context.Context, client *http.Client, endpoint string, inputs []idcSelector, metadata map[string]*SeriesMetadata, byUID map[string]string) error {
	// Resolve current public IDC series only. A history match cannot establish
	// that a missing current series is still eligible for transfer.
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
	columns := make([]string, fields.NumField())
	for i := range columns {
		columns[i] = fields.Field(i).Tag.Get("json")
	}
	request := map[string]any{
		"sql":      "SELECT " + strings.Join(columns, ",") + ` FROM "index" WHERE ` + strings.Join(conditions, " OR "),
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
			!validIDCStorageURL(row.SeriesAWSURL) {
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
	defer resp.Body.Close()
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
