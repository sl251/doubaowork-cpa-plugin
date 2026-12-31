package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	// credentialProvider is the single provider key every credential this plugin
	// writes carries, and the identifier CPA routes auth, models, quota, and
	// executions by.
	credentialProvider = "doubaowork"

	// defaultClientVersion is the Doubao CLI client build announced to Passport
	// and the desktop action-bar model catalog endpoint.
	defaultClientVersion = "2.38.4"
	defaultRuntimeVer    = "3.46.10"

	// defaultBotID is Doubao Work's primary assistant bot ID returned by
	// /alice/user/launch when not overridden by the account's launch payload.
	defaultBotID = "7338286299411103781"

	cliAID    = "1072024"
	webAID    = "497858"
	cliAppKey = "2094abfcccefaeaffd24c622475fba10"

	accountsHost       = "https://accounts.doubao.com"
	deviceRegisterHost = "https://api-normal.doubao.com"
	webHost            = "https://www.doubao.com"

	webUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0"
	webSecChUA   = `"Microsoft Edge";v="159", "Chromium";v="159", "Not=A?Brand";v="24"`

	msTokenRefreshTTL  = 15 * time.Minute
	launchRetryBackoff = 30 * time.Second
)

func cliUserAgent() string {
	return "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36 DoubaoCli/" + getConfig().ClientVersion
}

// credential is the persisted auth storage for one Doubao Work account.
// It stores the Passport session cookies and device identity produced by native
// QR sign-in so all subsequent model discovery, chat, and quota requests run
// over plain HTTP without any external CLI binary.
type credential struct {
	Type           string         `json:"type,omitempty"`
	UID            string         `json:"uid"`
	Name           string         `json:"name,omitempty"`
	BotID          string         `json:"bot_id,omitempty"`
	Country        string         `json:"country,omitempty"`
	DeviceID       string         `json:"device_id"`
	InstallID      string         `json:"install_id,omitempty"`
	WebID          string         `json:"web_id,omitempty"`
	TTWid          string         `json:"ttwid,omitempty"`
	UserAgent      string         `json:"user_agent,omitempty"`
	SecChUA        string         `json:"sec_ch_ua,omitempty"`
	Cookies        []cookieRecord `json:"cookies"`
	SessionExpires int64          `json:"session_expires,omitempty"`
	UpdatedAt      credentialTime `json:"updated_at,omitempty"`
}

// CPA's auth watcher decodes updated_at as time.Time. Keep accepting old Unix seconds.
type credentialTime int64

func (v credentialTime) MarshalJSON() ([]byte, error) {
	return time.Unix(int64(v), 0).UTC().MarshalJSON()
}

func (v *credentialTime) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		var t time.Time
		if err := t.UnmarshalJSON(b); err != nil {
			return err
		}
		*v = credentialTime(t.Unix())
		return nil
	}
	var sec int64
	if err := json.Unmarshal(b, &sec); err != nil {
		return err
	}
	if year := time.Unix(sec, 0).UTC().Year(); year < 0 || year > 9999 {
		return errors.New("invalid credential timestamp")
	}
	*v = credentialTime(sec)
	return nil
}

// Normalize legacy timestamps on parse and metadata-only saves without dropping unknown fields.
func normalizeCredentialTime(raw []byte) []byte {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return raw
	}
	b := obj["updated_at"]
	if len(b) == 0 || b[0] == '"' || string(b) == "null" {
		return raw
	}
	var t credentialTime
	if json.Unmarshal(b, &t) != nil {
		return raw
	}
	obj["updated_at"], _ = t.MarshalJSON()
	out, _ := json.Marshal(obj)
	return out
}

func readCredential(b []byte) (credential, error) {
	var c credential
	if json.Unmarshal(b, &c) != nil {
		return c, errors.New("invalid Doubao Work credential")
	}
	if c.Type != "" && !strings.EqualFold(strings.TrimSpace(c.Type), credentialProvider) {
		return c, errors.New("invalid Doubao Work credential")
	}
	if strings.TrimSpace(c.UID) == "" || strings.TrimSpace(c.DeviceID) == "" {
		return c, errors.New("invalid Doubao Work credential")
	}
	if !c.hasSessionCookie() {
		return c, errors.New("invalid Doubao Work credential")
	}
	return c, nil
}

func (c credential) hasSessionCookie() bool {
	return findCookie(c.Cookies, "sessionid", "sessionid_ss", "sid_tt") != ""
}

func (c credential) label() string {
	if n := strings.TrimSpace(c.Name); n != "" {
		return n
	}
	return strings.TrimSpace(c.UID)
}

func (c credential) effectiveBotID() string {
	if id := strings.TrimSpace(c.BotID); id != "" {
		return id
	}
	return defaultBotID
}

func (c credential) effectiveWebID() string {
	if id := strings.TrimSpace(c.WebID); id != "" {
		return id
	}
	return strings.TrimSpace(c.DeviceID)
}

func (c credential) effectiveTTWid() string {
	if id := strings.TrimSpace(c.TTWid); id != "" {
		return id
	}
	return findCookie(c.Cookies, "ttwid")
}

func (c credential) csrfToken() string {
	return findCookie(c.Cookies, "passport_csrf_token", "passport_csrf_token_default")
}

func (c credential) sVWebID() string {
	return webFingerprint(c.Cookies, nowFunc()).Value
}

func webFingerprint(cookies []cookieRecord, now time.Time) cookieRecord {
	for _, rec := range cookies {
		if rec.Name == "s_v_web_id" && !cookieExpired(rec, now) && strings.TrimSpace(rec.Value) != "" && cookieDomainMatches(rec.Domain, "www.doubao.com") {
			return rec
		}
	}
	return cookieRecord{}
}

func (c credential) sessionExpiry() time.Time {
	exp := c.SessionExpires
	if exp <= 0 {
		exp = earliestSessionExpiry(c.Cookies)
	}
	if exp <= 0 {
		return time.Time{}
	}
	return time.Unix(exp, 0).UTC()
}

type webSessionState struct {
	msToken          cookieRecord
	launchDone       chan struct{}
	msTokenUpdatedAt time.Time
	liveWebID        string
	launchCheckedAt  time.Time
}

var (
	webSessionMu sync.RWMutex
	webSessions  = map[string]webSessionState{}
)

func resetWebSessions() {
	webSessionMu.Lock()
	webSessions = map[string]webSessionState{}
	webSessionMu.Unlock()
}

func headerValueFold(headers http.Header, name string) string {
	for k, vals := range headers {
		if strings.EqualFold(k, name) {
			for _, v := range vals {
				if s := strings.TrimSpace(v); s != "" {
					return s
				}
			}
		}
	}
	return ""
}

func absorbWebSessionHeaders(uid string, headers http.Header) {
	uid = strings.TrimSpace(uid)
	if uid == "" || headers == nil {
		return
	}
	now := nowFunc()
	updates := parseSetCookieHeaders(headers, webHost+"/", now)
	ms := selectMSToken(mergeCookies(nil, updates, now), now)
	if v := headerValueFold(headers, "x-ms-token"); v != "" {
		ms = cookieRecord{Name: "msToken", Value: v}
	} else if ms.Value == "" {
		// An explicit deletion must also invalidate the rolling token.
		deleted := false
		for _, rec := range updates {
			if rec.Name == "msToken" {
				deleted = true
				break
			}
		}
		if !deleted {
			return
		}
	}
	webSessionMu.Lock()
	st := webSessions[uid]
	st.msToken = ms
	st.msTokenUpdatedAt = now
	webSessions[uid] = st
	webSessionMu.Unlock()
}

func recordLiveWebID(uid, webID string) {
	uid = strings.TrimSpace(uid)
	webID = strings.TrimSpace(webID)
	if uid == "" || webID == "" {
		return
	}
	now := nowFunc()
	webSessionMu.Lock()
	st := webSessions[uid]
	st.liveWebID = webID
	st.launchCheckedAt = now
	webSessions[uid] = st
	webSessionMu.Unlock()
}

// ensureWebSession bootstraps a browser-verified web session via read-only
// /alice/user/launch so the request carries the live config.web_id and a fresh
// rolling x-ms-token in both URL query and Cookie header.
func ensureWebSession(sender httpSender, c credential, now time.Time) error {
	uid := strings.TrimSpace(c.UID)
	if sender == nil || uid == "" {
		return nil
	}
	webSessionMu.Lock()
	st := webSessions[uid]
	if st.launchDone != nil {
		webSessionMu.Unlock()
		<-st.launchDone
		return guardSession(c)
	}
	fresh := st.msToken.Value != "" && !cookieExpired(st.msToken, now) && now.Sub(st.msTokenUpdatedAt) < msTokenRefreshTTL
	if (fresh && st.liveWebID != "") || (!st.launchCheckedAt.IsZero() && now.Sub(st.launchCheckedAt) < launchRetryBackoff) {
		webSessionMu.Unlock()
		return guardSession(c)
	}
	done := make(chan struct{})
	st.launchDone = done
	st.launchCheckedAt = now
	webSessions[uid] = st
	webSessionMu.Unlock()

	defer func() {
		webSessionMu.Lock()
		if current := webSessions[uid]; current.launchDone == done {
			current.launchDone = nil
			webSessions[uid] = current
		}
		close(done)
		webSessionMu.Unlock()
	}()
	_, _, err := fetchLaunchInfo(sender, c, now)
	if launchBlocked(err) {
		return err
	}
	return guardSession(c)
}

func newFlowTrace() string {
	return strings.ReplaceAll(newUUID(), "-", "") + "-" + strings.ReplaceAll(newUUID(), "-", "") + "-01"
}

func (c credential) effectiveLiveWebID() string {
	if uid := strings.TrimSpace(c.UID); uid != "" {
		webSessionMu.RLock()
		live := webSessions[uid].liveWebID
		webSessionMu.RUnlock()
		if live != "" {
			return live
		}
	}
	return c.effectiveWebID()
}

func (c credential) effectiveMSToken() string {
	return c.webToken(nowFunc()).Value
}

func (c credential) webToken(now time.Time) cookieRecord {
	webSessionMu.RLock()
	ms := webSessions[strings.TrimSpace(c.UID)].msToken
	webSessionMu.RUnlock()
	if ms.Value != "" && !cookieExpired(ms, now) {
		return ms
	}
	return selectMSToken(c.Cookies, now)
}

func selectMSToken(cookies []cookieRecord, now time.Time) cookieRecord {
	var best cookieRecord
	rank := 4
	for _, rec := range cookies {
		if rec.Name != "msToken" || cookieExpired(rec, now) {
			continue
		}
		rec.Value = strings.TrimSpace(rec.Value)
		if rec.Value == "" {
			continue
		}
		priority := 2
		switch strings.ToLower(strings.TrimSpace(rec.Domain)) {
		case ".www.doubao.com", "www.doubao.com":
			priority = 0
		case ".doubao.com":
			priority = 1
		case "":
			priority = 3
		}
		if priority < rank {
			best, rank = rec, priority
		}
	}
	return best
}

func replaceMSTokenCookies(cookies []cookieRecord, ms cookieRecord, now time.Time) []cookieRecord {
	filtered := make([]cookieRecord, 0, len(cookies)+1)
	for _, rec := range cookies {
		if rec.Name != "msToken" && !cookieExpired(rec, now) {
			filtered = append(filtered, rec)
		}
	}
	if ms.Value != "" {
		filtered = append(filtered, cookieRecord{Name: "msToken", Value: ms.Value, Expires: ms.Expires, Domain: ".doubao.com", Path: "/", Secure: true})
	}
	return filtered
}

func preserveBrowserIdentity(prev, next credential, now time.Time) credential {
	if prev.UID == "" || prev.UID != next.UID {
		return next
	}
	if strings.TrimSpace(next.UserAgent) == "" {
		next.UserAgent = prev.UserAgent
	}
	if strings.TrimSpace(next.SecChUA) == "" {
		next.SecChUA = prev.SecChUA
	}
	next.Cookies = mergeCookies(next.Cookies, nil, now)
	if webFingerprint(next.Cookies, now).Value == "" {
		if sv := webFingerprint(prev.Cookies, now); sv.Value != "" {
			next.Cookies = mergeCookies(next.Cookies, []cookieRecord{sv}, now)
		}
	}
	return next
}

func (c credential) effectiveWebUserAgent() string {
	if ua := strings.TrimSpace(c.UserAgent); ua != "" {
		return ua
	}
	return webUserAgent
}

func (c credential) effectiveWebSecChUA() string {
	if ch := strings.TrimSpace(c.SecChUA); ch != "" {
		return ch
	}
	return webSecChUA
}

func (c credential) effectiveWebCookies(now time.Time) []cookieRecord {
	return replaceMSTokenCookies(c.Cookies, c.webToken(now), now)
}

func (c credential) webQueryParams() url.Values {
	return c.webQueryWithToken(c.effectiveMSToken())
}

func (c credential) webQueryWithToken(ms string) url.Values {
	webID := c.effectiveLiveWebID()
	region := firstNonEmpty(c.Country, "CN")
	q := url.Values{
		"aid":                    {webAID},
		"real_aid":               {webAID},
		"device_platform":        {"web"},
		"doubao_device_platform": {"web"},
		"version_code":           {"20800"},
		"language":               {"zh"},
		"samantha_web":           {"1"},
		"use-olympus-account":    {"1"},
		"pkg_type":               {"release_version"},
		"web_platform":           {"browser"},
		"device_id":              {webID},
		"web_id":                 {webID},
		"tea_uuid":               {webID},
		"tz_name":                {"Asia/Shanghai"},
		"region":                 {region},
		"sys_region":             {region},
		"web_tab_id":             {newUUID()},
	}
	if ttwid := c.effectiveTTWid(); ttwid != "" {
		q.Set("ttwid", ttwid)
	}
	if fp := c.sVWebID(); fp != "" {
		q.Set("fp", fp)
	}
	if ms != "" {
		q.Set("msToken", ms)
	}
	return q
}

func (c credential) cliQueryParams() url.Values {
	ver := getConfig().ClientVersion
	region := firstNonEmpty(c.Country, "CN")
	return url.Values{
		"aid":                    {cliAID},
		"real_aid":               {cliAID},
		"device_platform":        {"web"},
		"doubao_device_platform": {"desktop"},
		"version_code":           {"20800"},
		"language":               {"zh"},
		"samantha_web":           {"1"},
		"use-olympus-account":    {"1"},
		"pkg_type":               {"inhouse_version"},
		"web_platform":           {"desktop"},
		"client_platform":        {"pc_client"},
		"pc_version":             {ver},
		"doubao_pc_version":      {ver},
		"device_id":              {c.DeviceID},
		"region":                 {region},
		"sys_region":             {region},
		"runtime":                {"web"},
		"runtime_version":        {defaultRuntimeVer},
	}
}

func (c credential) webHeaders(rawURL string, extra map[string]string, now time.Time) http.Header {
	h := http.Header{}
	h.Set("Accept", "application/json")
	h.Set("Accept-Language", "zh-CN,zh;q=0.9")
	h.Set("Agw-Js-Conv", "str")
	h.Set("Origin", webHost)
	h.Set("Referer", webHost+"/chat/")
	h.Set("User-Agent", c.effectiveWebUserAgent())
	h.Set("Sec-Ch-Ua", c.effectiveWebSecChUA())
	h.Set("Sec-Ch-Ua-Mobile", "?0")
	h.Set("Sec-Ch-Ua-Platform", `"Windows"`)
	h.Set("Sec-Fetch-Dest", "empty")
	h.Set("Sec-Fetch-Mode", "cors")
	h.Set("Sec-Fetch-Site", "same-origin")
	h.Set("X-Flow-Trace", newFlowTrace())
	// A concurrent response may have rotated the token since URL construction.
	var cookies []cookieRecord
	if u, err := url.Parse(rawURL); err == nil && u.RawQuery != "" {
		cookies = replaceMSTokenCookies(c.Cookies, cookieRecord{Value: u.Query().Get("msToken")}, now)
	} else {
		cookies = c.effectiveWebCookies(now)
	}
	if cookie := cookieHeaderFor(cookies, rawURL, now); cookie != "" {
		h.Set("Cookie", cookie)
	}
	for k, v := range extra {
		h.Set(k, v)
	}
	return h
}

func (c credential) cliHeaders(rawURL string, extra map[string]string, now time.Time) http.Header {
	h := http.Header{
		"Accept":      {"application/json"},
		"Agw-Js-Conv": {"str"},
		"Origin":      {webHost},
		"Referer":     {webHost + "/"},
		"User-Agent":  {cliUserAgent()},
	}
	if cookie := cookieHeaderFor(c.Cookies, rawURL, now); cookie != "" {
		h.Set("Cookie", cookie)
	}
	for k, v := range extra {
		h.Set(k, v)
	}
	return h
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
