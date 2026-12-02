package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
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
	idcTCIABatchSize = 50
	idcRESTBatchSize = 200
)

var (
	idcUIDPattern             = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+)+$`)
	idcBucketPattern          = regexp.MustCompile(`^idc-open-data(?:-[a-z0-9-]+)?$`)
	errIDCResolverUnavailable = errors.New("IDC resolver unavailable")
)

type idcSelector struct {
	Kind  string `json:"kind"`
	Value string `json:"value"`
}

type idcLookupResult struct {
	idcSelector
	Status   string          `json:"status"`
	Metadata *SeriesMetadata `json:"metadata"`
}

func validIDCStorageURL(value string) bool {
	u, err := url.Parse(value)
	return err == nil && u.Scheme == "s3" && idcBucketPattern.MatchString(u.Hostname()) && u.Port() == "" &&
		u.User == nil && u.Path != "" && u.Path != "/" && u.RawQuery == "" && !u.ForceQuery &&
		!strings.ContainsAny(value, "# \t\r\n")
}

func validIDCLookupEndpoint(value string) bool {
	u, err := url.Parse(value)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return false
	}
	switch u.Scheme {
	case "https":
		return true
	case "http":
		return u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"
	default:
		return false
	}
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
	primaryURL := strings.TrimSpace(options.IDCLookupURL)
	if primaryURL == "" {
		primaryURL = strings.TrimSpace(os.Getenv("TDR_IDC_LOOKUP_URL"))
	}
	if primaryURL != "" && !validIDCLookupEndpoint(primaryURL) {
		return nil, nil, fmt.Errorf("TCIA IDC lookup requires HTTPS or a loopback test endpoint")
	}
	sqlURL := options.idcRESTURL
	if sqlURL == "" {
		sqlURL = idcPublicSQLURL
	}
	if client == nil {
		client = http.DefaultClient
	}
	callbacks.reportIDCPreparation("Resolving IDC series metadata…")
	generation := ""
	for offset := 0; offset < len(selectors); {
		size := idcRESTBatchSize
		if primaryURL != "" {
			size = idcTCIABatchSize
		}
		end := min(offset+size, len(selectors))
		batch := selectors[offset:end]
		fallback := batch
		if primaryURL != "" {
			results, current, err := queryTCIAIDC(ctx, client, primaryURL, batch)
			switch {
			case errors.Is(err, errIDCResolverUnavailable):
				primaryURL = ""
			case err != nil:
				return nil, nil, err
			default:
				if generation != "" && current != generation {
					return nil, nil, fmt.Errorf("IDC lookup generation changed during manifest preparation; retry")
				}
				generation = current
				fallback = nil
				for _, result := range results {
					if result.Status == "unavailable" {
						fallback = append(fallback, result.idcSelector)
						continue
					}
					if err := recordIDCResult(result, metadata, byUID); err != nil {
						return nil, nil, err
					}
				}
			}
		}
		if len(fallback) != 0 {
			callbacks.reportIDCPreparation("Resolving requested series through IDC REST…")
			results, err := queryIDCScopedREST(ctx, client, sqlURL, fallback)
			if err != nil {
				return nil, nil, err
			}
			for _, result := range results {
				if err := recordIDCResult(result, metadata, byUID); err != nil {
					return nil, nil, err
				}
			}
		}
		callbacks.reportIDCPreparation(fmt.Sprintf("Resolved IDC metadata · %d / %d selectors checked", end, len(selectors)))
		offset = end
	}
	return metadata, byUID, nil
}

func recordIDCResult(result idcLookupResult, metadata map[string]*SeriesMetadata, byUID map[string]string) error {
	switch result.Status {
	case "matched":
		row := result.Metadata
		if row == nil || len(row.SeriesInstanceUID) > 64 || !idcUIDPattern.MatchString(row.SeriesInstanceUID) ||
			!validIDCStorageURL(row.SeriesAWSURL) ||
			(result.Kind == "uid" && result.Value != row.SeriesInstanceUID) ||
			(result.Kind == "s3_uri" && result.Value != row.SeriesAWSURL) {
			return fmt.Errorf("IDC lookup returned inconsistent series metadata")
		}
		metadata[row.SeriesAWSURL] = row
		// A locator match must not decide the answer for an explicitly requested UID.
		if result.Kind == "uid" {
			byUID[row.SeriesInstanceUID] = row.SeriesAWSURL
		}
	case "unmatched":
		return nil
	case "withdrawn", "denied":
		return fmt.Errorf("IDC lookup blocked a withdrawn or denied series; verify the manifest")
	case "ambiguous":
		return fmt.Errorf("IDC lookup found an ambiguous series; use an exact storage locator")
	default:
		return fmt.Errorf("IDC lookup returned an invalid result status")
	}
	return nil
}

func queryTCIAIDC(ctx context.Context, client *http.Client, endpoint string, inputs []idcSelector) ([]idcLookupResult, string, error) {
	var response struct {
		Generation string            `json:"generation"`
		Results    []idcLookupResult `json:"results"`
	}
	if err := postIDCJSON(ctx, client, endpoint, map[string]any{"selectors": inputs}, &response, 3*time.Second); err != nil {
		return nil, "", err
	}
	if response.Generation == "" || len(response.Results) != len(inputs) {
		return nil, "", fmt.Errorf("TCIA IDC lookup returned incomplete results")
	}
	for i, item := range response.Results {
		if item.idcSelector != inputs[i] {
			return nil, "", fmt.Errorf("TCIA IDC lookup returned out-of-order or mismatched results")
		}
	}
	return response.Results, response.Generation, nil
}

func queryIDCScopedREST(ctx context.Context, client *http.Client, endpoint string, inputs []idcSelector) ([]idcLookupResult, error) {
	// A fallback to historical rows could resurrect an entry withdrawn from the
	// current index. Only the deployment lookup can authorize historical rows.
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
		return nil, fmt.Errorf("scoped IDC REST lookup failed: %w", err)
	}
	if response.Rows == nil || response.Truncated == nil || *response.Truncated || response.RowCount != len(response.Rows) {
		return nil, fmt.Errorf("IDC REST returned incomplete series results")
	}
	results := make([]idcLookupResult, len(inputs))
	index := make(map[idcSelector]int, len(inputs))
	for i, input := range inputs {
		index[input] = i
		results[i] = idcLookupResult{idcSelector: input, Status: "unmatched"}
	}
	for _, row := range response.Rows {
		if row == nil {
			return nil, fmt.Errorf("IDC REST returned a null series")
		}
		matched := false
		for _, key := range []idcSelector{{"uid", row.SeriesInstanceUID}, {"s3_uri", row.SeriesAWSURL}} {
			if i, ok := index[key]; ok {
				matched = true
				if results[i].Status == "unmatched" {
					results[i].Metadata, results[i].Status = row, "matched"
				} else {
					results[i].Metadata, results[i].Status = nil, "ambiguous"
				}
			}
		}
		if !matched {
			return nil, fmt.Errorf("IDC REST returned a series outside the requested selectors")
		}
	}
	return results, nil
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
		return errIDCResolverUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		return fmt.Errorf("IDC lookup is busy; retry this manifest shortly")
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode >= 500 {
		return errIDCResolverUnavailable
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
