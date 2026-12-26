package main

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestWorkToolQueryAndHeadersAlignWebIdentity(t *testing.T) {
	resetWebSessions()
	t.Cleanup(resetWebSessions)

	now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	c := credential{
		UID:      "2162111285311419",
		Country:  "CN",
		DeviceID: "2512808981570147",
		WebID:    "7723665948604171791",
		TTWid:    "ttwid-sample",
		Cookies: []cookieRecord{
			{Name: "sessionid", Value: "sess-1", Domain: ".doubao.com", Path: "/", Secure: true},
			{Name: "s_v_web_id", Value: "verify_sample_fp", Domain: ".www.doubao.com", Path: "/"},
			{Name: "passport_csrf_token", Value: "csrf-1", Domain: ".doubao.com", Path: "/", Secure: true},
		},
	}

	// Simulate rolling x-ms-token received from upstream.
	absorbWebSessionHeaders(c.UID, http.Header{"X-Ms-Token": {"rolling-ms-token-1"}})

	q := workToolQueryParams(c, map[string]string{"sand_box_id": "sb-1"})
	if got := q.Get("aid"); got != webAID {
		t.Fatalf("aid = %q, want %q", got, webAID)
	}
	if got := q.Get("real_aid"); got != webAID {
		t.Fatalf("real_aid = %q, want %q", got, webAID)
	}
	if got := q.Get("pc_version"); got != "" {
		t.Fatalf("pc_version = %q, want empty for web identity", got)
	}
	if got := q.Get("device_id"); got != c.WebID {
		t.Fatalf("device_id = %q, want web_id %q", got, c.WebID)
	}
	if got := q.Get("web_id"); got != c.WebID {
		t.Fatalf("web_id = %q, want %q", got, c.WebID)
	}
	if got := q.Get("tea_uuid"); got != c.WebID {
		t.Fatalf("tea_uuid = %q, want %q", got, c.WebID)
	}
	if got := q.Get("fp"); got != "verify_sample_fp" {
		t.Fatalf("fp = %q, want verify_sample_fp", got)
	}
	if got := q.Get("ttwid"); got != "ttwid-sample" {
		t.Fatalf("ttwid = %q, want ttwid-sample", got)
	}
	if got := q.Get("msToken"); got != "rolling-ms-token-1" {
		t.Fatalf("msToken = %q, want rolling-ms-token-1", got)
	}
	if got := q.Get("web_tab_id"); got == "" {
		t.Fatal("web_tab_id must be non-empty")
	}
	if got := q.Get("sand_box_id"); got != "sb-1" {
		t.Fatalf("sand_box_id = %q, want sb-1", got)
	}

	endpoint := webHost + chatCompletionPath + "?" + q.Encode()
	hdrs := workToolHeaders(c, endpoint, "text/event-stream", now)
	if got := hdrs.Get("Referer"); got != webHost+"/chat/" {
		t.Fatalf("Referer = %q, want %q", got, webHost+"/chat/")
	}
	if got := hdrs.Get("Sec-Fetch-Site"); got != "same-origin" {
		t.Fatalf("Sec-Fetch-Site = %q, want same-origin", got)
	}
	if got := hdrs.Get("Sec-Ch-Ua"); got == "" {
		t.Fatal("Sec-Ch-Ua must be non-empty")
	}
	if got := hdrs.Get("Accept-Language"); got != "zh-CN,zh;q=0.9" {
		t.Fatalf("Accept-Language = %q", got)
	}
	if got := hdrs.Get("Last-Event-Id"); got != "undefined" {
		t.Fatalf("Last-Event-Id = %q, want undefined", got)
	}
	if got := hdrs.Get("X-Flow-Trace"); !strings.HasSuffix(got, "-01") {
		t.Fatalf("X-Flow-Trace = %q, want -01 suffix", got)
	}
	if got := hdrs.Get("X-Tt-Passport-Csrf-Token"); got != "csrf-1" {
		t.Fatalf("X-Tt-Passport-Csrf-Token = %q, want csrf-1", got)
	}
	cookieHdr := hdrs.Get("Cookie")
	if !strings.Contains(cookieHdr, "msToken=rolling-ms-token-1") {
		t.Fatalf("Cookie header missing rotated msToken: %q", cookieHdr)
	}
	if !strings.Contains(cookieHdr, "s_v_web_id=verify_sample_fp") {
		t.Fatalf("Cookie header missing s_v_web_id: %q", cookieHdr)
	}
}

func TestEnsureWebSessionBootstrapsLaunchAndRotatesMSToken(t *testing.T) {
	resetWebSessions()
	t.Cleanup(resetWebSessions)

	baseNow := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	origNow := nowFunc
	nowFunc = func() time.Time { return baseNow }
	t.Cleanup(func() { nowFunc = origNow })

	calls := 0
	sender := backgroundSender(func(req pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		calls++
		u, err := url.Parse(req.URL)
		if err != nil || u.Path != userLaunchPath {
			t.Fatalf("unexpected request URL %q", req.URL)
		}
		return pluginapi.HTTPResponse{
			StatusCode: 200,
			Headers:    http.Header{"X-Ms-Token": {"bootstrapped-ms-token"}},
			Body:       []byte(`{"code":0,"data":{"assistant_bot_id":"7338286299411103781","country":"CN","config":{"web_id":"7723665948604171791"}}}`),
		}, nil
	})

	// Credential without s_v_web_id should not trigger bootstrap (preserves synthetic tests).
	noFP := credential{UID: "1001", DeviceID: "123456"}
	ensureWebSession(sender, noFP, baseNow)
	if calls != 0 {
		t.Fatalf("expected 0 launch calls without s_v_web_id, got %d", calls)
	}

	// Browser credential with stale DeviceID/WebID bootstraps live web_id + msToken once.
	browserCred := credential{
		UID:      "2162111285311419",
		Country:  "CN",
		DeviceID: "2512808981570147",
		WebID:    "7723369412304881206",
		Cookies: []cookieRecord{
			{Name: "sessionid", Value: "sess-1", Domain: ".doubao.com", Path: "/"},
			{Name: "s_v_web_id", Value: "verify_fp_1", Domain: ".www.doubao.com", Path: "/"},
		},
	}
	ensureWebSession(sender, browserCred, baseNow)
	if calls != 1 {
		t.Fatalf("expected 1 launch call, got %d", calls)
	}
	if got := browserCred.effectiveLiveWebID(); got != "7723665948604171791" {
		t.Fatalf("effectiveLiveWebID = %q, want 7723665948604171791", got)
	}
	if got := browserCred.effectiveMSToken(); got != "bootstrapped-ms-token" {
		t.Fatalf("effectiveMSToken = %q, want bootstrapped-ms-token", got)
	}

	// Second call within TTL must hit cache without calling /alice/user/launch again.
	ensureWebSession(sender, browserCred, baseNow.Add(5*time.Minute))
	if calls != 1 {
		t.Fatalf("expected cached session within TTL, got %d calls", calls)
	}

	// Subsequent response header rotates msToken immediately, even with lowercase JSON header key.
	absorbWebSessionHeaders(browserCred.UID, http.Header{"x-ms-token": {"rotated-ms-token-2"}})
	if got := browserCred.effectiveMSToken(); got != "rotated-ms-token-2" {
		t.Fatalf("rotated msToken = %q, want rotated-ms-token-2", got)
	}
}
