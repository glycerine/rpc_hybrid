package brief

import (
	"os"
	"testing"
)

// TestOS_SecurityDLSGolden replays test_vectors/os_security_dls: roles
// with document-level security (dls), field-level security (fls, include
// and ~exclude) and masked fields, and users mapped to them searching,
// getting, counting, aggregating and querying hidden fields. To
// re-record against OpenSearch 3.10.1 with security on (as
// TestOS_SecurityGolden):
//
//	OS_SEC_RECORD=https://127.0.0.1:9279 go test -count=1 -run TestOS_SecurityDLSGolden .
func TestOS_SecurityDLSGolden(t *testing.T) {
	var cases []osSecCase
	readJSON(t, "test_vectors/os_security_dls/cases.json", &cases)
	const golden = "test_vectors/os_security_dls/golden.json"
	if rec := os.Getenv("OS_SEC_RECORD"); rec != "" {
		osSecRecordTo(t, rec, cases, golden, func(do func(method, path, body string)) {
			api := "/_plugins/_security/api/"
			for _, u := range []string{"dlsu", "flsu", "flsxu", "masku", "bothu"} {
				do("DELETE", api+"internalusers/"+u, "")
			}
			for _, r := range []string{"r_dls", "r_fls", "r_flsx", "r_mask", "r_both"} {
				do("DELETE", api+"rolesmapping/"+r, "")
				do("DELETE", api+"roles/"+r, "")
			}
			do("DELETE", "/dls-1", "")
		})
	}
	osSecReplay(t, cases, golden)
}
