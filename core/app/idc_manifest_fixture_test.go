package app

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
)

// mockIDCManifestLookup resolves only the fixture UIDs requested by the manifest.
func mockIDCManifestLookup(t *testing.T, req *http.Request, uids []string) (*http.Response, bool) {
	t.Helper()
	if req.URL.String() != idcPublicSQLURL {
		return nil, false
	}
	var query struct {
		SQL    string
		Params []string
	}
	if err := json.NewDecoder(req.Body).Decode(&query); err != nil {
		t.Errorf("invalid IDC lookup request: %v", err)
	}
	if req.Method != http.MethodPost || !strings.Contains(query.SQL, `FROM "index" WHERE SeriesInstanceUID IN (`) {
		t.Errorf("unexpected IDC manifest lookup: %s %s", req.Method, query.SQL)
	}
	rows := make([]SeriesMetadata, 0, len(query.Params))
	for _, uid := range query.Params {
		if slices.Contains(uids, uid) {
			rows = append(rows, SeriesMetadata{
				SeriesInstanceUID: uid,
				SeriesAWSURL:      "s3://idc-open-data/" + uid + "/*",
			})
		}
	}
	body, err := json.Marshal(map[string]any{"rows": rows, "row_count": len(rows), "truncated": false})
	if err != nil {
		t.Errorf("encode IDC lookup fixture: %v", err)
	}
	return &http.Response{
		StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body)),
		Header: make(http.Header), ContentLength: int64(len(body)), Request: req,
	}, true
}
