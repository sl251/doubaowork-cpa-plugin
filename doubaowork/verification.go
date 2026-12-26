package main

import (
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
)

// CPA treats 403 as a 30-minute payment block. For inference only, report
// a credential-wide temporary cooldown that follows the next probe deadline.
func executorCooldown(err error) error {
	var e *pluginabi.Error
	if !errors.As(err, &e) || e.HTTPStatus != 403 {
		return err
	}
	out := *e
	switch e.Code {
	case "captcha_required", "forbidden":
		out.RetryAfterSeconds = getConfig().VerificationCooldownSec
	case "verification_required":
	default:
		return err
	}
	out.HTTPStatus = 429
	out.CredentialScoped = true
	return &out
}

func (o *accountObservation) resetVerification() {
	o.verificationSince = time.Time{}
	o.nextProbe = time.Time{}
	o.probeFailures = 0
	o.Cooldown = time.Time{}
}

func (o accountObservation) probeDue(now time.Time) bool {
	return o.Status == "verification_required" && !o.probing && !now.Before(o.nextProbe)
}

func probeVerifications(ctl control, stop <-chan struct{}) {
	now := nowFunc()
	accountsRuntime.Lock()
	due := false
	for _, o := range accountsRuntime.byKey {
		if o.probeDue(now) {
			due = true
			break
		}
	}
	accountsRuntime.Unlock()
	if !due {
		return
	}
	accounts, err := ctl.accounts()
	if err != nil {
		return
	}
	for _, a := range accounts {
		select {
		case <-stop:
			return
		default:
		}
		if a.disabled() {
			continue
		}
		key := a.key()
		accountsRuntime.Lock()
		o := accountsRuntime.byKey[key]
		if !o.probeDue(nowFunc()) {
			accountsRuntime.Unlock()
			continue
		}
		since := o.verificationSince
		o.probing = true
		accountsRuntime.byKey[key] = o
		accountsRuntime.Unlock()

		status := probeAccount(ctl.sender, a.c)
		accountsRuntime.Lock()
		o = accountsRuntime.byKey[key]
		o.probing = false
		recovered := false
		if o.Status == "verification_required" && o.verificationSince == since {
			switch status {
			case 200:
				o.resetVerification()
				o.Status = "ready"
				recovered = true
			case 401:
				o.resetVerification()
				o.Status = "reauth_required"
			default:
				delay := min(300, 30<<min(o.probeFailures, 4))
				o.probeFailures++
				o.nextProbe = nowFunc().Add(time.Duration(delay) * time.Second)
			}
		}
		accountsRuntime.byKey[key] = o
		accountsRuntime.Unlock()
		if recovered {
			slog.Info("verification recovered", "account", key, "status", "ready")
		}
	}
}

// Reuse Passport's identity GET, without refreshing tokens or applying
// Set-Cookie. A successful HTTP status alone is insufficient.
func probeAccount(sender httpSender, c credential) int {
	now := nowFunc()
	if exp := c.sessionExpiry(); !exp.IsZero() && !now.Before(exp) {
		return 401
	}
	r, err := sender.Do(accountInfoRequest(c.DeviceID, c.InstallID, c.Cookies, now))
	if err != nil {
		return 503
	}
	if r.StatusCode == 401 {
		return 401
	}
	var body struct {
		Code    int    `json:"code"`
		Error   int    `json:"error_code"`
		Status  int    `json:"status_code"`
		Message string `json:"message"`
		Data    struct {
			Error   int         `json:"error_code"`
			UID     string      `json:"user_id_str"`
			ID      json.Number `json:"user_id"`
			Visitor bool        `json:"is_visitor_account"`
		} `json:"data"`
	}
	if json.Unmarshal(r.Body, &body) != nil {
		return 502
	}
	failed := false
	for _, code := range []int{body.Code, body.Error, body.Data.Error, body.Status} {
		switch code {
		case 710012000, 710012001, 8, 1009:
			return 401
		case 0:
		default:
			failed = true
		}
	}
	if body.Data.Visitor {
		return 401
	}
	if failed || r.StatusCode != 200 || (body.Message != "" && body.Message != "success") || firstNonEmpty(body.Data.UID, body.Data.ID.String()) != c.UID {
		return 403
	}
	return 200
}
