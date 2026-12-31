package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestVerificationRequiresExplicitLoginAcrossRestart(t *testing.T) {
	env := stickyEnv(t)
	c := testCredential()
	raw, _ := json.Marshal(c)
	clock := time.Now()
	nowFunc = func() time.Time { return clock }
	t.Cleanup(func() { nowFunc = time.Now })
	observeChatFailure(c.UID, classifyUpstream(200, nil, []byte(`{"code":710022004}`)))
	req := pluginapi.ExecutorRequest{StorageJSON: raw, Model: "doubao-auto", Payload: []byte(`{"messages":[{"role":"user","content":"hi"}]}`)}
	calls := 0
	noUpstream := fakeSender(func(r pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		calls++
		return pluginapi.HTTPResponse{}, errors.New("unexpected upstream request")
	})
	check := func() {
		t.Helper()
		_, err := execute(req, noUpstream)
		e, ok := executorFailClosed(err).(*pluginabi.Error)
		if !ok || e.HTTPStatus != 403 || !e.IsRequestScoped() || e.Retryable || e.RetryAfterSeconds != 0 || calls != 0 {
			t.Fatalf("manual restriction was not terminal: err=%v calls=%d", err, calls)
		}
	}
	check()
	clock = clock.Add(48 * time.Hour)
	// A successful account or quota metadata observation cannot prove
	// generation is permitted. No elapsed cooldown clears verification.
	observeBalance(c.UID, pluginapi.QuotaFetchResponse{}, doubaoQuotaSummaryData{})
	check()
	dir := getConfig().StateDir
	accountsRuntime.Lock()
	clear(accountsRuntime.byKey)
	accountsRuntime.Unlock()
	if err := loadJournal(dir); err != nil {
		t.Fatal(err)
	}
	check()
	if policySnapshot().Blocked[accountKey(c.UID)] != "verification_required" {
		t.Fatal("missing persistent restriction")
	}
	// This hook represents the successful explicit auth.login.poll path;
	// not a periodic Passport GET or an automatic test generation.
	if err := restoredLogin(c.UID); err != nil {
		t.Fatal(err)
	}
	if guardSession(c) != nil || len(policySnapshot().Blocked) != 0 {
		t.Fatal("explicit sign-in did not clear local restriction")
	}
	storeList(c.UID, fallbackModels())
	if _, err := execute(req, env.sender()); err != nil || len(env.compReqs) != 1 {
		t.Fatalf("explicit sign-in did not permit normal fixture turn: %v", err)
	}
	observeError(c.UID, 401)
	observeError(c.UID, 403) // cannot downgrade an expired sign-in
	accountsRuntime.Lock()
	clear(accountsRuntime.byKey)
	accountsRuntime.Unlock()
	if err := loadJournal(dir); err != nil {
		t.Fatal(err)
	}
	if statusOf(guardSession(c)) != 401 {
		t.Fatal("expired credential guard was lost")
	}
}

func TestExecutionErrorsStopHostRotation(t *testing.T) {
	for _, status := range []int{401, 403, 409, 429, 500, 502, 503, 504} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			e := pluginabi.NewError("test_reason", "synthetic failure", status)
			e.CredentialScoped = true
			e.Retryable = true
			e.RetryAfterSeconds = 90
			got := executorFailClosed(e).(*pluginabi.Error)
			if got.HTTPStatus != status || !got.IsRequestScoped() || got.Retryable || got.CredentialScoped || !strings.Contains(got.Message, "test_reason") || !e.CredentialScoped {
				t.Fatalf("wrong terminal detail: %+v", got)
			}
			if (status == http.StatusUnauthorized || status == http.StatusForbidden) && got.RetryAfterSeconds != 0 {
				t.Fatal("auth restriction must not advertise timed retry")
			}
		})
	}
}
