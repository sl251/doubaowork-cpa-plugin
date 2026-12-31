package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestCredentialWatcherTime(t *testing.T) {
	testStore(t)
	c := testCredential()
	c.SessionExpires = time.Now().Add(time.Hour).Unix()
	raw, _ := json.Marshal(c)
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(raw, &fields)
	const sec = 1770000000
	for _, stamp := range []string{"1770000000", time.Unix(sec, 0).UTC().Format(`"2006-01-02T15:04:05Z07:00"`)} {
		fields["updated_at"] = json.RawMessage(stamp)
		fields["note"] = json.RawMessage(`"preserved"`)
		b, _ := json.Marshal(fields)
		got, err := readCredential(b)
		if err != nil || got.UpdatedAt != sec || got.UID != c.UID {
			t.Fatalf("read %s: %v", stamp, err)
		}
		parsed := parseAuth(pluginapi.AuthParseRequest{RawJSON: b})
		refreshed := buildRefreshResponse(pluginapi.AuthRefreshRequest{StorageJSON: b}, got)
		for name, stored := range map[string][]byte{"login": authFor(got).StorageJSON, "parse": parsed.Auth.StorageJSON, "refresh": refreshed.Auth.StorageJSON} {
			var host struct {
				Updated time.Time `json:"updated_at"`
				Expires int64     `json:"session_expires"`
				Note    string    `json:"note"`
			}
			if err := json.Unmarshal(stored, &host); err != nil || host.Updated.Unix() != sec || host.Expires != c.SessionExpires || name != "login" && host.Note != "preserved" {
				t.Fatalf("%s watcher incompatible: %v", name, err)
			}
		}
	}
}

func TestGateCancellationTimeoutAndRelease(t *testing.T) {
	testStore(t)
	for _, s := range []string{"queue_timeout_sec: 0", "queue_timeout_sec: 301"} {
		if configure([]byte(s)) == nil {
			t.Fatalf("accepted %s", s)
		}
	}
	if getConfig().QueueTimeoutSec != 30 {
		t.Fatal("queue default")
	}
	release, err := acquireSlot("busy", time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = acquireSlot("busy", 10*time.Millisecond, nil)
	var e *pluginabi.Error
	if !errors.As(err, &e) || e.HTTPStatus != 503 || e.Code != pluginabi.ErrorCodeRequestScoped || e.RetryAfterSeconds != 2 || e.CredentialScoped {
		t.Fatalf("timeout: %v", err)
	}
	var canceled atomic.Bool
	started := make(chan struct{})
	signal := sync.OnceFunc(func() { close(started) })
	done := make(chan error, 1)
	go func() {
		free, err := acquireSlot("busy", 2*time.Second, func() bool { signal(); return canceled.Load() })
		if free != nil {
			free()
		}
		done <- err
	}()
	<-started
	canceled.Store(true)
	select {
	case err := <-done:
		if statusOf(err) != 499 {
			t.Fatalf("cancel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter blocked after cancellation")
	}
	release()
	release()
	var active atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Go(func() {
			free, err := acquireSlot("busy", 3*time.Second, nil)
			if err != nil {
				t.Errorf("slot: %v", err)
				return
			}
			if active.Add(1) != 1 {
				t.Error("concurrency limit exceeded")
			}
			time.Sleep(time.Millisecond)
			active.Add(-1)
			free()
			free()
		})
	}
	wg.Wait()
	gateMu.Lock()
	defer gateMu.Unlock()
	if gates["busy"] != nil || active.Load() != 0 {
		t.Fatal("gate leaked")
	}
}

func TestCatalogFailureIsNotNegativeLookup(t *testing.T) {
	testStore(t)
	c := testCredential()
	fail := fakeSender(func(pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		return pluginapi.HTTPResponse{}, errors.New("offline")
	})
	if _, err := findModel(fail, c, "doubao-auto"); statusOf(err) != 503 {
		t.Fatalf("cold: %v", err)
	}
	storeList(c.UID, fallbackModels())
	if _, err := findModel(fail, c, "missing"); statusOf(err) != 400 {
		t.Fatalf("fresh: %v", err)
	}
	modelCacheMu.Lock()
	v := modelCache[c.UID]
	v.at = nowFunc().Add(-time.Hour)
	modelCache[c.UID] = v
	modelCacheMu.Unlock()
	if _, err := findModel(fail, c, "doubao-auto"); err != nil {
		t.Fatalf("stale positive: %v", err)
	}
	if _, err := findModel(fail, c, "missing"); statusOf(err) != 503 {
		t.Fatalf("stale miss: %v", err)
	}
}

func TestChatRateLimitScope(t *testing.T) {
	testStore(t)
	c := testCredential()
	f := classifyUpstream(429, http.Header{"Retry-After": {"90"}}, nil)
	observeChatFailure(c.UID, f)
	e := decisionError(f).(*pluginabi.Error)
	if e.Code != pluginabi.ErrorCodeTransientRateLimit || e.CredentialScoped || e.RetryAfterSeconds != 90 || statusOf(guardQuota(c)) != 429 || observation(c.UID).Paused {
		t.Fatal("model 429 must stop the account temporarily without claiming quota exhaustion")
	}
	f = classifyUpstream(200, nil, []byte(`{"code":710012004}`))
	observeChatFailure(c.UID, f)
	if !f.CredentialScoped || statusOf(guardQuota(c)) != 429 {
		t.Fatal("credential limit ignored")
	}
}

func TestCleanupOperationStopsWithWorker(t *testing.T) {
	stop := make(chan struct{})
	cancel := make(chan struct{})
	sender := cleanupSender{stop: stop, call: func(method string, payload, out any) error {
		switch method {
		case pluginabi.MethodHostHTTPOperationOpen:
			return json.Unmarshal([]byte(`{"operation_id":"op"}`), out)
		case pluginabi.MethodHostHTTPDo:
			close(stop)
			select {
			case <-cancel:
				return errors.New("canceled")
			case <-time.After(time.Second):
				t.Fatal("cancel timeout")
			}
		case pluginabi.MethodHostHTTPCancel:
			b, _ := json.Marshal(payload)
			if !strings.Contains(string(b), `"operation_id":"op"`) {
				t.Error("wrong cancellation handle")
			}
			close(cancel)
		default:
			t.Errorf("unexpected method %s", method)
		}
		return nil
	}}
	if _, err := sender.Do(pluginapi.HTTPRequest{}); err == nil {
		t.Fatal("canceled request succeeded")
	}
}
