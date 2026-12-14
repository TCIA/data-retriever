package app

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const snapshotRequestTimeout = 3 * time.Second
const wordPressFallbackTimeout = 8 * time.Second

var wordPressDatasetSlug = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

func wordPressDatasetScope(page string) (slug, pageType string) {
	u, err := url.Parse(safeMetadataURL(page))
	if err != nil || u.Port() != "" || (u.Hostname() != "cancerimagingarchive.net" && u.Hostname() != "www.cancerimagingarchive.net") {
		return "", ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) == 2 && (parts[0] == "collection" || parts[0] == "analysis-result") && wordPressDatasetSlug.MatchString(parts[1]) {
		return parts[1], parts[0]
	}
	return "", ""
}

type wordPressDataset struct {
	referenceResolverMatch
	downloadURLs []string
}

// A dataset page identifies its type. For name-only lookup, require an exact
// short title and check both types before deciding that the match is unique.
func lookupWordPressDataset(ctx context.Context, client *http.Client, base, name, page string) (wordPressDataset, error) {
	if base == "" {
		base = wordPressAPI
	}
	slug, pageType := wordPressDatasetScope(page)
	shortTitle := strings.ReplaceAll(strings.TrimSpace(name), "/", "-")
	if slug == "" {
		slug = strings.ToLower(shortTitle)
	}
	if !wordPressDatasetSlug.MatchString(slug) {
		return wordPressDataset{}, nil
	}
	kinds := []struct{ endpoint, prefix, pageType string }{
		{"collections", "collection", "collection"},
		{"analysis-results", "result", "analysis-result"},
	}
	var matches []wordPressDataset
	for _, kind := range kinds {
		if pageType != "" && kind.pageType != pageType {
			continue
		}
		query := url.Values{"slug": {slug}, "per_page": {"2"}}
		endpoint := strings.TrimRight(base, "/") + "/" + kind.endpoint + "/?" + query.Encode()
		var response struct {
			Total   *int                     `json:"total"`
			Results []map[string]interface{} `json:"results"`
		}
		_, err := resolverJSON(ctx, client, http.MethodGet, endpoint, nil, &response)
		if err != nil {
			return wordPressDataset{}, err
		}
		if response.Total == nil || response.Results == nil || *response.Total != len(response.Results) {
			return wordPressDataset{}, fmt.Errorf("incomplete WordPress dataset response")
		}
		for _, record := range response.Results {
			title := metadataText(record, kind.prefix+"_short_title")
			recordPage := metadataText(record, "url")
			recordSlug, recordType := wordPressDatasetScope(recordPage)
			if metadataText(record, "slug") != slug || recordSlug != slug || recordType != kind.pageType ||
				(pageType == "" && !strings.EqualFold(shortTitle, title)) {
				continue
			}
			match := wordPressDataset{referenceResolverMatch: referenceResolverMatch{
				Name: title, DOI: normalizeDatasetDOI(metadataText(record, kind.prefix+"_doi")), Page: recordPage,
			}}
			// An Analysis Result's collection_downloads belong to its sources.
			for _, raw := range croissantSlice(record[kind.prefix+"_downloads"]) {
				if link := metadataText(croissantMap(raw), "download url"); link != "" {
					match.downloadURLs = append(match.downloadURLs, link)
				}
			}
			matches = append(matches, match)
		}
	}
	if len(matches) != 1 {
		return wordPressDataset{}, nil
	}
	return matches[0], nil
}
