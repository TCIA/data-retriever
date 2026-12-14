package app

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

// fakeIDCRESTResponse answers the scoped IDC REST lookup for offline tests.
// It returns ok=false for any other request so callers can handle their own
// fixtures. resolve maps a requested SeriesInstanceUID to an IDC row; a nil
// resolver (or a nil row) reports the UID as absent from IDC, which routes it
// through the TCIA/NBIA fallback. History-index queries always return no rows.
func fakeIDCRESTResponse(req *http.Request, resolve func(uid string) *SeriesMetadata) (*http.Response, bool) {
	if req.Method != http.MethodPost || req.URL.String() != idcPublicSQLURL {
		return nil, false
	}
	var request struct {
		SQL    string   `json:"sql"`
		Params []string `json:"params"`
	}
	rows := []*SeriesMetadata{}
	if req.Body != nil && json.NewDecoder(req.Body).Decode(&request) == nil &&
		!strings.Contains(request.SQL, "prior_versions_index") && resolve != nil {
		for _, param := range request.Params {
			if idcUIDPattern.MatchString(param) {
				if row := resolve(param); row != nil {
					rows = append(rows, row)
				}
			}
		}
	}
	body, _ := json.Marshal(map[string]any{"rows": rows, "row_count": len(rows), "truncated": false})
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    req,
	}, true
}
