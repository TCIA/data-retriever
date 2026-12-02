package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const snapshotReviewAPI = "https://tcia.duckdns.org/v2"

var snapshotReviewCache = struct {
	sync.Mutex
	entries map[string]snapshotReviewEntry
}{entries: make(map[string]snapshotReviewEntry)}

type snapshotReviewEntry struct {
	records []map[string]interface{}
	created time.Time
}

func inspectCroissantSnapshot(ctx context.Context, path, base, wpBase string, client *http.Client) (CroissantDownloadPlan, error) {
	doc, err := readCroissantDocument(path)
	if err != nil {
		return CroissantDownloadPlan{}, err
	}
	rows := extractCroissantRows(doc)
	plan := croissantPlan(croissantDatasetFromDoc(doc), rows)
	if ctx == nil {
		ctx = context.Background()
	}
	snapshotCtx, cancelSnapshot := context.WithTimeout(ctx, 10*time.Second)
	defer cancelSnapshot()
	var fallbackCtx context.Context
	var records []map[string]interface{}
	for _, scope := range croissantSnapshotNames(doc) {
		if fallbackCtx == nil {
			requestCtx, cancel := context.WithTimeout(snapshotCtx, 3*time.Second)
			downloads, err := snapshotReviewDownloads(requestCtx, client, base, scope.name)
			cancel()
			if err == nil {
				records = append(records, downloads...)
				continue
			}
			var cancelFallback context.CancelFunc
			fallbackCtx, cancelFallback = context.WithTimeout(ctx, 8*time.Second)
			defer cancelFallback()
		}
		downloads, err := croissantWordPressDownloads(fallbackCtx, client, wpBase, scope)
		if err != nil {
			if len(records) == 0 {
				return plan, err
			}
			break
		}
		records = append(records, downloads...)
	}
	for i := range rows {
		row := &rows[i]
		var matches []map[string]interface{}
		for _, record := range records {
			if row.DownloadID != "" {
				if row.DownloadID == metadataText(record, "id") {
					matches = append(matches, record)
				}
			} else if row.DownloadURL != "" && canonicalCroissantURL(row.DownloadURL) == canonicalCroissantURL(metadataText(record, "download_url")) {
				matches = append(matches, record)
			}
		}
		if len(matches) == 1 {
			applyCroissantReviewMetadata(row, matches[0])
		}
	}
	enriched := croissantPlan(croissantDatasetFromDoc(doc), rows)
	// A title change must never change hash-derived selection IDs.
	for i := range enriched.Items {
		enriched.Items[i].ID = plan.Items[i].ID
	}
	return enriched, nil
}

type croissantReviewScope struct {
	name, slug, kind string
}

func croissantSnapshotNames(doc map[string]interface{}) []croissantReviewScope {
	var names []croissantReviewScope
	seen := make(map[string]bool)
	add := func(object map[string]interface{}) {
		scope := croissantReviewScope{name: metadataText(object, "alternateName")}
		page, err := url.Parse(safeMetadataURL(metadataText(object, "url")))
		if err == nil && page.Port() == "" && (page.Hostname() == "www.cancerimagingarchive.net" || page.Hostname() == "cancerimagingarchive.net") {
			parts := strings.Split(strings.Trim(page.Path, "/"), "/")
			if len(parts) == 2 && (parts[0] == "collection" || parts[0] == "analysis-result") {
				scope = croissantReviewScope{name: parts[1], slug: parts[1], kind: parts[0]}
			}
		}
		if scope.name != "" && !strings.ContainsAny(scope.name, "/\\?#") && !seen[strings.ToLower(scope.name)] {
			seen[strings.ToLower(scope.name)] = true
			names = append(names, scope)
		}
	}
	add(doc)
	for _, raw := range croissantSlice(doc["isBasedOn"]) {
		object := croissantMap(raw)
		if object == nil || !croissantTypeIncludesDataDownload(object["@type"]) {
			continue
		}
		for _, parent := range croissantSlice(object["isPartOf"]) {
			if dataset := croissantMap(parent); dataset != nil {
				add(dataset)
			}
		}
	}
	return names
}

func snapshotReviewDownloads(ctx context.Context, client *http.Client, base, name string) ([]map[string]interface{}, error) {
	key := base + "|" + strings.ToLower(name)
	snapshotReviewCache.Lock()
	cached, ok := snapshotReviewCache.entries[key]
	snapshotReviewCache.Unlock()
	if ok && time.Since(cached.created) < 5*time.Minute {
		return cached.records, nil
	}
	var records []map[string]interface{}
	cursor := ""
	seen := make(map[string]bool)
	for {
		query := url.Values{"limit": {"200"}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		endpoint := strings.TrimRight(base, "/") + "/datasets/" + url.PathEscape(name) + "/downloads?" + query.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("snapshot download metadata unavailable")
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			return nil, nil
		}
		if readErr != nil || resp.StatusCode != http.StatusOK || len(body) > 4<<20 {
			return nil, fmt.Errorf("snapshot download metadata unavailable")
		}
		var page struct {
			Downloads []map[string]interface{} `json:"downloads"`
			HasMore   bool                     `json:"has_more"`
			Cursor    string                   `json:"next_cursor"`
		}
		if json.Unmarshal(body, &page) != nil || page.Downloads == nil {
			return nil, fmt.Errorf("invalid snapshot download metadata")
		}
		for _, record := range page.Downloads {
			// Adapt the compact snapshot fields to the existing metadata merge;
			// preserve its license and subset-size safeguards.
			record["id"] = record["download_id"]
			record["download_type"] = record["download_types"]
			record["data_type"] = record["data_types"]
			record["file_type"] = record["file_types"]
			record["data_license"] = map[string]interface{}{"url": record["license_url"], "label": record["license_label"]}
			record["series_count"] = record["series"]
			record["image_count"] = record["images"]
			records = append(records, record)
		}
		if !page.HasMore {
			break
		}
		if page.Cursor == "" || seen[page.Cursor] {
			return nil, fmt.Errorf("incomplete snapshot download metadata")
		}
		seen[page.Cursor] = true
		cursor = page.Cursor
	}
	snapshotReviewCache.Lock()
	snapshotReviewCache.entries[key] = snapshotReviewEntry{records, time.Now()}
	snapshotReviewCache.Unlock()
	return records, nil
}
