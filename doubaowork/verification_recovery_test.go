package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestVerificationCooldownAndRecovery(t *testing.T) {
	env := stickyEnv(t)
	c := testCredential()
	raw, _ := json.Marshal(c)
	ctl := testControl(t, map[string][]byte{"mock.json": raw})
	clock := time.Now()
	nowFunc = func() time.Time { return clock }
	t.Cleanup(func() { nowFunc = time.Now })
	calls := 0
	body := `{"code":710022004}`
	ctl.sender = fakeSender(func(r pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		calls++
		if r.Method != "GET" || !strings.Contains(r.URL, passportAccountInfoPath) || !strings.Contains(r.URL, c.DeviceID) || r.Headers.Get("Cookie") == "" || r.Headers.Get("User-Agent") == "" || len(r.Body) != 0 {
			t.Fatal("unexpected probe")
		}
		probeVerifications(ctl, nil) // no duplicate in flight
		return pluginapi.HTTPResponse{StatusCode: 200, Body: []byte(body)}, nil
	})
	observeChatFailure(c.UID, classifyUpstream(200, nil, []byte(body)))
	req := pluginapi.ExecutorRequest{StorageJSON: raw, Model: "doubao-auto", Payload: []byte(`{"messages":[{"role":"user","content":"hi"}]}`)}
	_, err := execute(req, env.sender())
	e, ok := executorCooldown(err).(*pluginabi.Error)
	if !ok || e.HTTPStatus != 429 || !e.CredentialScoped || e.RetryAfterSeconds != 300 || len(env.compReqs) != 0 {
		t.Fatal("credential cooldown missing", err)
	}
	clock = clock.Add(299 * time.Second)
	probeVerifications(ctl, nil)
	if calls != 0 {
		t.Fatal("early probe")
	}
	clock = clock.Add(time.Second)
	for i, delay := range []int{30, 60, 120, 240, 300, 300} {
		probeVerifications(ctl, nil)
		o := observation(c.UID)
		if o.Status != "verification_required" || o.nextProbe.Sub(clock) != time.Duration(delay)*time.Second || o.probeFailures != i+1 {
			t.Fatal("wrong verification backoff", o)
		}
		clock = o.nextProbe.Add(-time.Second)
		probeVerifications(ctl, nil)
		if calls != i+1 {
			t.Fatal("duplicate probe")
		}
		clock = o.nextProbe
	}
	body = fmt.Sprintf(`{"message":"success","data":{"user_id_str":%q}}`, c.UID)
	probeVerifications(ctl, nil)
	if o := observation(c.UID); o.Status != "ready" || o.probeFailures != 0 || !o.nextProbe.IsZero() || guardSession(c) != nil {
		t.Fatal("still blocked")
	}
	storeList(c.UID, fallbackModels()) // The synthetic backoff advanced past the catalog TTL.
	if _, err := execute(req, env.sender()); err != nil || len(env.compReqs) != 1 {
		t.Fatal("chat blocked", err)
	}
	if err := configure([]byte("state_dir: " + getConfig().StateDir + "\nread_only: true")); err != nil {
		t.Fatal(err)
	}
	observeError(c.UID, 403)
	body = `{"data":{"error_code":710012001}}`
	clock = clock.Add(5 * time.Minute)
	probeVerifications(ctl, nil)
	if observation(c.UID).Status != "reauth_required" || statusOf(guardSession(c)) != 401 {
		t.Fatal("expired account still probing")
	}
}
