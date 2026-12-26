package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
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

	webUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36"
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
	return findCookie(c.Cookies, "s_v_web_id")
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

func (c credential) webQueryParams() url.Values {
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
		"device_id":              {c.DeviceID},
		"web_id":                 {c.effectiveWebID()},
		"tea_uuid":               {c.effectiveWebID()},
		"tz_name":                {"Asia/Shanghai"},
	}
	if ttwid := c.effectiveTTWid(); ttwid != "" {
		q.Set("ttwid", ttwid)
	}
	if country := strings.TrimSpace(c.Country); country != "" {
		q.Set("region", country)
		q.Set("sys_region", country)
	}
	if fp := c.sVWebID(); fp != "" {
		q.Set("fp", fp)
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
	h := http.Header{
		"Accept":      {"application/json"},
		"Agw-Js-Conv": {"str"},
		"Origin":      {webHost},
		"Referer":     {webHost + "/"},
		"User-Agent":  {webUserAgent},
	}
	if cookie := cookieHeaderFor(c.Cookies, rawURL, now); cookie != "" {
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
