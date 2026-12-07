package brief

import (
	"net/http"
	"net/url"
	"testing"
)

// The notifications plugin (OPENSEARCH_DASH_SPEC §6 item 4): channel
// configs, features, channels and test messages, replayed against goldens
// recorded from OpenSearch 3.10.1 (test_vectors/os_notifications/).

func TestOS_NotifGoldens(t *testing.T) {
	env := newAlertEnv(t)
	replayGolden(t, env, "test_vectors/os_notifications/configs.json", nil)
}

// notifyRedirect sends every request to target, keeping the path.
type notifyRedirect struct{ target *url.URL }

func (r notifyRedirect) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.URL.Scheme, req.URL.Host = r.target.Scheme, r.target.Host
	req.Host = r.target.Host
	return http.DefaultTransport.RoundTrip(req)
}

// TestOS_NotifChatChannels: Slack, Chime and Teams messages are JSON
// posts to the channel's URL (the recorder cannot reach those services).
func TestOS_NotifChatChannels(t *testing.T) {
	env := newAlertEnv(t)
	u, _ := url.Parse(env.hook.URL)
	old := notifyHTTPClient
	notifyHTTPClient = &http.Client{Transport: notifyRedirect{u}}
	defer func() { notifyHTTPClient = old }()
	env.must(200, "POST", "/_plugins/_notifications/configs", `{"config_id":"alert-sl","config":{"name":"sl","config_type":"slack","slack":{"url":"https://hooks.slack.com/services/x/y"}}}`)
	env.must(200, "POST", "/_plugins/_notifications/configs", `{"config_id":"alert-ch","config":{"name":"ch","config_type":"chime","chime":{"url":"https://hooks.chime.aws/incomingwebhooks/x?token=t"}}}`)
	env.must(200, "POST", "/_plugins/_notifications/configs", `{"config_id":"alert-tm","config":{"name":"tm","config_type":"microsoft_teams","microsoft_teams":{"url":"https://x.webhook.office.com/webhookb2/y"}}}`)
	want := map[string]string{
		"alert-sl": `{"text":"Test Message Title-alert-sl\n\nTest message content body for config id alert-sl"}`,
		"alert-ch": `{"Content":"Test Message Title-alert-ch\n\nTest message content body for config id alert-ch"}`,
		"alert-tm": `{"text":"Test Message Title-alert-tm\n\nTest message content body for config id alert-tm"}`,
	}
	for _, id := range []string{"alert-sl", "alert-ch", "alert-tm"} {
		r := env.must(200, "POST", "/_plugins/_notifications/feature/test/"+id, "")
		if get(r, "status_list.0.delivery_status.status_code") != "200" {
			t.Fatalf("%s: %v", id, r)
		}
		h := env.takeHooks()
		if len(h) != 1 || h[0]["method"] != "POST" || h[0]["body"] != want[id] {
			t.Fatalf("%s: hooks %v", id, h)
		}
	}
}
