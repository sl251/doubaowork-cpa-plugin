package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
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

	// Credential without s_v_web_id should also bootstrap /alice/user/launch without sending an empty fp.
	noFP := credential{UID: "1001", DeviceID: "123456"}
	var noFPQuery url.Values
	noFPSender := backgroundSender(func(req pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		calls++
		u, err := url.Parse(req.URL)
		if err != nil || u.Path != userLaunchPath {
			t.Fatalf("unexpected request URL %q", req.URL)
		}
		noFPQuery = u.Query()
		return pluginapi.HTTPResponse{
			StatusCode: 200,
			Headers:    http.Header{"X-Ms-Token": {"nofp-ms-token"}},
			Body:       []byte(`{"code":0,"data":{"assistant_bot_id":"7338286299411103781","country":"CN","config":{"web_id":"7723000000000000001"}}}`),
		}, nil
	})
	ensureWebSession(noFPSender, noFP, baseNow)
	if calls != 1 {
		t.Fatalf("expected 1 launch call without s_v_web_id, got %d", calls)
	}
	if noFPQuery.Has("fp") {
		t.Fatalf("expected no fp param without s_v_web_id, got %q", noFPQuery.Get("fp"))
	}
	if got := noFP.effectiveLiveWebID(); got != "7723000000000000001" {
		t.Fatalf("noFP effectiveLiveWebID = %q", got)
	}
	if got := noFP.effectiveMSToken(); got != "nofp-ms-token" {
		t.Fatalf("noFP effectiveMSToken = %q", got)
	}
	calls = 0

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

func TestFetchLaunchInfoPersistsMSTokenCookie(t *testing.T) {
	resetWebSessions()
	t.Cleanup(resetWebSessions)

	now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	c := credential{
		UID:      "launch-ms-1",
		DeviceID: "123456789",
		Cookies: []cookieRecord{
			{Name: "sessionid", Value: "sess-1", Domain: ".doubao.com", Path: "/", Secure: true},
			{Name: "msToken", Value: "old-www-ms", Domain: "www.doubao.com", Path: "/"},
			{Name: "msToken", Value: "old-empty-ms", Domain: "", Path: "/"},
		},
	}
	sender := fakeSender(func(req pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		return pluginapi.HTTPResponse{
			StatusCode: 200,
			Headers:    http.Header{"X-Ms-Token": {"header-only-ms-token"}},
			Body:       []byte(`{"code":0,"data":{"assistant_bot_id":"7338286299411103781","country":"CN","config":{"web_id":"7723999999999999999"}}}`),
		}, nil
	})
	_, cookies, err := fetchLaunchInfo(sender, c, now)
	if err != nil {
		t.Fatalf("fetchLaunchInfo error: %v", err)
	}
	var msCookies []cookieRecord
	for _, rec := range cookies {
		if rec.Name == "msToken" {
			msCookies = append(msCookies, rec)
		}
	}
	if len(msCookies) != 1 {
		t.Fatalf("expected 1 msToken cookie, got %d: %#v", len(msCookies), msCookies)
	}
	if msCookies[0].Value != "header-only-ms-token" || msCookies[0].Domain != ".doubao.com" || msCookies[0].Path != "/" || !msCookies[0].Secure {
		t.Fatalf("unexpected msToken cookie: %#v", msCookies[0])
	}
}

func TestEffectiveMSTokenAndCookiesMultiDomain(t *testing.T) {
	resetWebSessions()
	t.Cleanup(resetWebSessions)

	now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)

	// Empty-domain msToken must not beat www.doubao.com or .doubao.com.
	c := credential{
		UID:      "multi-ms-1",
		DeviceID: "123456",
		Cookies: []cookieRecord{
			{Name: "sessionid", Value: "sess-1", Domain: ".doubao.com", Path: "/", Secure: true},
			{Name: "msToken", Value: "empty-ms", Domain: "", Path: "/"},
			{Name: "msToken", Value: "root-ms", Domain: ".doubao.com", Path: "/", Secure: true},
			{Name: "msToken", Value: "www-ms", Domain: "www.doubao.com", Path: "/"},
		},
	}
	if got := c.effectiveMSToken(); got != "www-ms" {
		t.Fatalf("effectiveMSToken = %q, want www-ms", got)
	}
	rootOnly := credential{
		UID: "multi-ms-2",
		Cookies: []cookieRecord{
			{Name: "msToken", Value: "empty-ms", Domain: "", Path: "/"},
			{Name: "msToken", Value: "root-ms", Domain: ".doubao.com", Path: "/"},
		},
	}
	if got := rootOnly.effectiveMSToken(); got != "root-ms" {
		t.Fatalf("rootOnly effectiveMSToken = %q, want root-ms", got)
	}
	emptyOnly := credential{
		UID: "multi-ms-3",
		Cookies: []cookieRecord{
			{Name: "msToken", Value: "empty-ms", Domain: "", Path: "/"},
		},
	}
	if got := emptyOnly.effectiveMSToken(); got != "empty-ms" {
		t.Fatalf("emptyOnly effectiveMSToken = %q, want empty-ms", got)
	}

	// Rolling msToken replaces all existing msToken domains so Cookie header and query match.
	absorbWebSessionHeaders(c.UID, http.Header{"X-Ms-Token": {"fresh-rolling-ms"}})
	q := c.webQueryParams()
	hdrs := c.webHeaders(webHost+"/chat/completion", nil, now)
	if got := q.Get("msToken"); got != "fresh-rolling-ms" {
		t.Fatalf("query msToken = %q, want fresh-rolling-ms", got)
	}
	cookieHdr := hdrs.Get("Cookie")
	if !strings.Contains(cookieHdr, "msToken=fresh-rolling-ms") {
		t.Fatalf("Cookie header missing fresh msToken: %q", cookieHdr)
	}
	if strings.Contains(cookieHdr, "www-ms") || strings.Contains(cookieHdr, "root-ms") || strings.Contains(cookieHdr, "empty-ms") {
		t.Fatalf("Cookie header retained stale msToken: %q", cookieHdr)
	}
	if strings.Count(cookieHdr, "msToken=") != 1 {
		t.Fatalf("Cookie header has duplicate msToken: %q", cookieHdr)
	}
}

func TestCookieDomainMatchesEmptyDomain(t *testing.T) {
	cases := []struct {
		cookieDomain string
		reqHost      string
		want         bool
	}{
		{"", "doubao.com", true},
		{"", "www.doubao.com", true},
		{"", "accounts.doubao.com", false},
		{"", "example.com", false},
		{".doubao.com", "", false},
		{"", "", false},
		{".doubao.com", "accounts.doubao.com", true},
		{".doubao.com", "www.doubao.com", true},
	}
	for _, tc := range cases {
		if got := cookieDomainMatches(tc.cookieDomain, tc.reqHost); got != tc.want {
			t.Fatalf("cookieDomainMatches(%q, %q) = %v, want %v", tc.cookieDomain, tc.reqHost, got, tc.want)
		}
	}
}

func TestPreserveBrowserIdentityOnRelogin(t *testing.T) {
	testStore(t)
	now := time.Now().UTC()
	oldCred := testCredential()
	oldCred.UserAgent = "CustomUA/1.0"
	oldCred.SecChUA = `"Custom";v="1"`
	oldCred.Cookies = append(oldCred.Cookies, cookieRecord{
		Name:    "s_v_web_id",
		Value:   "verify_keep_me",
		Domain:  ".www.doubao.com",
		Path:    "/",
		Expires: now.Add(24 * time.Hour).Unix(),
	})
	rawOld, _ := json.Marshal(oldCred)
	ctl := testControl(t, map[string][]byte{"acct.json": rawOld})

	freshCred := testCredential()
	freshCred.UserAgent = ""
	freshCred.SecChUA = ""
	freshCred.Cookies = []cookieRecord{
		{Name: "sessionid", Value: "new-sess", Domain: ".doubao.com", Path: "/", Expires: now.Add(30 * 24 * time.Hour).Unix(), Secure: true},
	}
	mergedAuth, err := ctl.mergeLogin(authFor(freshCred))
	if err != nil {
		t.Fatalf("mergeLogin error: %v", err)
	}
	merged, err := readCredential(mergedAuth.StorageJSON)
	if err != nil {
		t.Fatalf("readCredential error: %v", err)
	}
	if merged.UserAgent != "CustomUA/1.0" || merged.SecChUA != `"Custom";v="1"` {
		t.Fatalf("lost browser headers: ua=%q ch=%q", merged.UserAgent, merged.SecChUA)
	}
	if got := merged.sVWebID(); got != "verify_keep_me" {
		t.Fatalf("lost s_v_web_id: %q", got)
	}
	if got := findCookie(merged.Cookies, "sessionid"); got != "new-sess" {
		t.Fatalf("expected new sessionid, got %q", got)
	}

	// Expired old s_v_web_id must not be carried forward.
	expiredOld := oldCred
	expiredOld.Cookies = []cookieRecord{
		{Name: "sessionid", Value: "old-sess", Domain: ".doubao.com", Path: "/"},
		{Name: "s_v_web_id", Value: "verify_expired", Domain: ".www.doubao.com", Path: "/", Expires: now.Add(-time.Hour).Unix()},
	}
	gotExpired := preserveBrowserIdentity(expiredOld, freshCred, now)
	if gotExpired.sVWebID() != "" {
		t.Fatalf("expired s_v_web_id should not be preserved, got %q", gotExpired.sVWebID())
	}

	// Non-empty new UA/SecChUA must win over old values.
	overrideNew := freshCred
	overrideNew.UserAgent = "NewUA/2.0"
	overrideNew.SecChUA = `"New";v="2"`
	gotOverride := preserveBrowserIdentity(oldCred, overrideNew, now)
	if gotOverride.UserAgent != "NewUA/2.0" || gotOverride.SecChUA != `"New";v="2"` {
		t.Fatalf("new UA/SecChUA overwritten: %q / %q", gotOverride.UserAgent, gotOverride.SecChUA)
	}
}

func TestAttachmentUsesEffectiveWebHeadersAndCookies(t *testing.T) {
	resetWebSessions()
	t.Cleanup(resetWebSessions)

	var buf bytes.Buffer
	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, color.RGBA{255, 0, 0, 255})
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	dataURI := "data:image/png;base64," + base64.StdEncoding.EncodeToString(buf.Bytes())
	payload := []byte(`{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"` + dataURI + `"}}]}]}`)

	c := testCredential()
	c.UserAgent = "AttachmentUA/9.9"
	c.SecChUA = `"Attach";v="9"`
	c.Cookies = append(c.Cookies, cookieRecord{Name: "msToken", Value: "stale-www-ms", Domain: "www.doubao.com", Path: "/"})
	absorbWebSessionHeaders(c.UID, http.Header{"X-Ms-Token": {"attach-fresh-ms"}})

	var seen pluginapi.HTTPRequest
	_, err := prepareImages(payload, c, fakeSender(func(req pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		seen = req
		return pluginapi.HTTPResponse{StatusCode: 500, Body: []byte(`{"code":1}`)}, nil
	}))
	if err == nil {
		t.Fatal("expected error from synthetic 500")
	}
	u, parseErr := url.Parse(seen.URL)
	if parseErr != nil || u.Query().Get("msToken") != "attach-fresh-ms" || seen.Headers.Get("Content-Type") != "application/json" || !strings.HasSuffix(seen.Headers.Get("X-Flow-Trace"), "-01") {
		t.Fatal("missing upload token, JSON content type or trace")
	}
	if seen.Headers.Get("User-Agent") != "AttachmentUA/9.9" {
		t.Fatalf("User-Agent = %q", seen.Headers.Get("User-Agent"))
	}
	if seen.Headers.Get("Sec-Ch-Ua") != `"Attach";v="9"` {
		t.Fatalf("Sec-Ch-Ua = %q", seen.Headers.Get("Sec-Ch-Ua"))
	}
	if seen.Headers.Get("X-Tt-Passport-Csrf-Token") != "csrf-val-1" {
		t.Fatalf("CSRF header missing: %q", seen.Headers.Get("X-Tt-Passport-Csrf-Token"))
	}
	cookieHdr := seen.Headers.Get("Cookie")
	if !strings.Contains(cookieHdr, "msToken=attach-fresh-ms") || strings.Contains(cookieHdr, "stale-www-ms") {
		t.Fatalf("unexpected attachment Cookie header: %q", cookieHdr)
	}
}

func TestHostContextDoneIgnoresRPCError(t *testing.T) {
	hostRPCCall := func(method string, payload any, result any) error {
		result.(*pluginapi.HostContextDoneResponse).Done = true
		return errors.New("unsupported method")
	}
	if hostContextDone("cb-1", hostRPCCall) {
		t.Fatal("RPC error must not be treated as canceled")
	}

	hostRPCCall = func(method string, payload any, result any) error {
		out := result.(*pluginapi.HostContextDoneResponse)
		out.Done = false
		return nil
	}
	if hostContextDone("cb-1", hostRPCCall) {
		t.Fatal("Done=false must return false")
	}

	hostRPCCall = func(method string, payload any, result any) error {
		out := result.(*pluginapi.HostContextDoneResponse)
		out.Done = true
		return nil
	}
	if !hostContextDone("cb-1", hostRPCCall) {
		t.Fatal("Done=true must return true")
	}
}

func TestLaunchSingleFlightAndRetry(t *testing.T) {
	resetWebSessions()
	t.Cleanup(resetWebSessions)
	c := credential{UID: "launch-concurrent", DeviceID: "device"}
	now := nowFunc()
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	sender := fakeSender(func(req pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return pluginapi.HTTPResponse{}, errors.New("offline")
	})
	var group sync.WaitGroup
	group.Go(func() { ensureWebSession(sender, c, now) })
	<-started
	for range 32 {
		group.Go(func() { ensureWebSession(sender, c, now) })
	}
	close(release)
	group.Wait()
	ensureWebSession(sender, c, now.Add(launchRetryBackoff-time.Nanosecond))
	if n := calls.Load(); n != 1 {
		t.Fatalf("launch calls during backoff = %d", n)
	}
	ensureWebSession(sender, c, now.Add(launchRetryBackoff))
	if n := calls.Load(); n != 2 {
		t.Fatalf("launch calls after backoff = %d", n)
	}
}

func TestTokenExpiryAndRequestSnapshot(t *testing.T) {
	resetWebSessions()
	t.Cleanup(resetWebSessions)
	now := nowFunc()
	c := credential{UID: "rotate", Cookies: []cookieRecord{
		{Name: "msToken", Value: "expired", Domain: ".www.doubao.com", Expires: now.Unix() - 1},
		{Name: "msToken", Value: "empty"},
		{Name: "msToken", Value: "other", Domain: "accounts.doubao.com"},
	}}
	q := c.webQueryParams()
	if q.Get("msToken") != "other" {
		t.Fatal("invalid token precedence")
	}
	absorbWebSessionHeaders(c.UID, http.Header{"Set-Cookie": {"msToken=root; Domain=.doubao.com", "msToken=web; Max-Age=60; Secure"}})
	if c.effectiveMSToken() != "web" {
		t.Fatal("host-only token must win")
	}
	if h := c.webHeaders(webHost+"/?"+q.Encode(), nil, now).Get("Cookie"); h != "msToken=other" {
		t.Fatalf("token changed between query and headers: %s", h)
	}
	if got := c.webToken(now.Add(time.Minute * 2)).Value; got != "other" {
		t.Fatal("expired rolling token reused")
	}
}

func TestRefreshIdentityBoundaries(t *testing.T) {
	prev := testCredential()
	prev.UserAgent = "old-browser"
	prev.SecChUA = "old-hints"
	prev.Cookies = append(prev.Cookies, cookieRecord{Name: "s_v_web_id", Value: "valid", Domain: ".doubao.com"})
	next := testCredential()
	next.Cookies = []cookieRecord{{Name: "sessionid", Value: "new"}, {Name: "s_v_web_id", Value: "expired", Expires: 1}, {Name: "msToken", Value: "expired", Expires: 1}}
	req := pluginapi.AuthRefreshRequest{StorageJSON: authFor(prev).StorageJSON}
	merged := func() credential {
		t.Helper()
		got, err := readCredential(buildRefreshResponse(req, next).Auth.StorageJSON)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := merged(); got.sVWebID() != "valid" || len(got.Cookies) != 2 || findCookie(got.Cookies, "sessionid") != "new" || got.UserAgent != prev.UserAgent || got.SecChUA != prev.SecChUA {
		t.Fatal("wrong same-UID identity or session")
	}
	next.UID = "different"
	if got := merged(); got.sVWebID() != "" || got.UserAgent != "" || got.SecChUA != "" {
		t.Fatal("cross-UID browser identity")
	}
}

func TestLaunchChallengeStopsChat(t *testing.T) {
	req := chatFixture(t)
	calls := 0
	sender := fakeSender(func(r pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		calls++
		if !strings.HasPrefix(r.URL, webHost+userLaunchPath+"?") {
			t.Fatalf("unexpected downstream call: %s", r.URL)
		}
		return pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(`{"code":710022004}`)}, nil
	})
	for range 2 {
		if _, err := execute(req, sender); statusOf(err) != 403 {
			t.Fatalf("expected verification block: %v", err)
		}
	}
	if calls != 1 {
		t.Fatalf("launch challenge retried %d times", calls)
	}
}
