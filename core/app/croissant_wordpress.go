package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
)

var croissantWordPressSlug = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

func croissantWordPressDownloads(ctx context.Context, client *http.Client, base string, scope croissantReviewScope) ([]map[string]interface{}, error) {
	slug := scope.slug
	if slug == "" {
		slug = strings.ToLower(scope.name)
	}
	if !croissantWordPressSlug.MatchString(slug) {
		return nil, nil
	}
	kinds := []struct{ endpoint, prefix, kind string }{
		{"collections", "collection", "collection"},
		{"analysis-results", "result", "analysis-result"},
	}
	var matchingDownloads []interface{}
	matches := 0
	for _, kind := range kinds {
		if scope.kind != "" && scope.kind != kind.kind {
			continue
		}
		query := url.Values{"slug": {slug}, "per_page": {"2"}}
		endpoint := strings.TrimRight(base, "/") + "/" + kind.endpoint + "/?" + query.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("WordPress download metadata unavailable")
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || len(data) > 4<<20 {
			return nil, fmt.Errorf("WordPress download metadata unavailable")
		}
		var page struct {
			Total   *int                     `json:"total"`
			Results []map[string]interface{} `json:"results"`
		}
		if json.Unmarshal(data, &page) != nil || page.Total == nil || page.Results == nil || *page.Total != len(page.Results) {
			return nil, fmt.Errorf("incomplete WordPress download metadata")
		}
		for _, record := range page.Results {
			if metadataText(record, "slug") != slug ||
				(scope.kind == "" && !strings.EqualFold(scope.name, metadataText(record, kind.prefix+"_short_title"))) {
				continue
			}
			matches++
			// An Analysis Result's collection_downloads describe its sources.
			matchingDownloads = croissantSlice(record[kind.prefix+"_downloads"])
		}
	}
	if matches != 1 {
		return nil, nil
	}
	var downloads []map[string]interface{}
	for _, raw := range matchingDownloads {
		if record := croissantMap(raw); record != nil {
			downloads = append(downloads, map[string]interface{}{
				"id": record["id"], "download_title": record["download title"], "download_url": record["download url"],
				"download_type": record["download type"], "data_type": record["data type"], "file_type": record["file type"],
				"data_license": record["license"], "series_count": record["series"], "image_count": record["images"],
				"download_size": record["download size"], "download_size_unit": record["download size unit"],
			})
		}
	}
	return downloads, nil
}
