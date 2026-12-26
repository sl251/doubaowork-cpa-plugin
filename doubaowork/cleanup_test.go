package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestCleanupLedgerAndLimits(t *testing.T) {
	env := stickyEnv(t)
	c := testCredential()
	raw, _ := json.Marshal(c)
	ctl := testControl(t, map[string][]byte{"mock.json": raw})
	ctl.sender = env.sender()
	cfg := getConfig()
	now := time.Now()
	enqueue := func(id string, age time.Duration) {
		at := now.Add(-age)
		nativeSessions.Lock()
		queueCleanupLocked(nativeCleanup{c.UID, id, "local_" + id, "model", at, at})
		flushPendingLocked()
		nativeSessions.Unlock()
	}
	enqueue("1", 15*time.Minute)
	enqueue("2", 11*time.Minute)
	enqueue("3", 599*time.Second)
	enqueue("4", time.Minute)
	checkNativeFile(t, cleanupFile)
	resetNativeSessions()
	loadNativeState(cfg)
	if len(nativeSessions.pending) != 4 {
		t.Fatal("pending tasks lost")
	}
	drainNativeCleanupAt(ctl, nil, now)
	if len(env.deletes) != 0 {
		t.Fatal("ignored idle delay")
	}
	cfg.CleanupMaxTracked = 1
	batch := cleanupBatches(now, cfg)[c.UID]
	if len(batch) != 2 || batch[0].ID != "1" || batch[1].ID != "2" {
		t.Fatal("soft cap or 600s minimum")
	}
	cfg.CleanupBatchSize = 1
	batch = cleanupBatches(now, cfg)[c.UID]
	if len(batch) != 1 || batch[0].ID != "1" {
		t.Fatal("batch limit or ordering")
	}
	entry := nativeCursorEntry{cursor: workCursor{"1", "2", 3}, meta: nativeSessions.pending[remoteConversation{c.UID, "1"}]}
	saveNativeCursor(fingerprint(1), entry, now)
	if len(nativeSessions.pending) != 3 {
		t.Fatal("live cursor left queued")
	}
	// Simulate a stale record to exercise the second reference check.
	enqueue("1", 15*time.Minute)
	s := newLiveToolSession(c, "model", nativeBuildResult{localConvID: "local_2"}, parsedChatRequest{}, time.Hour)
	nativeSessions.Lock()
	nativeSessions.all[s] = struct{}{}
	nativeSessions.Unlock()
	if len(cleanupBatches(now, cfg)) != 0 {
		t.Fatal("active reference scheduled")
	}
	s.close()
	drainNativeCleanupAt(ctl, nil, now.Add(110*time.Minute))
	if len(env.deletes) != 1 || !validNativeDeleteRequest(env.deletes[0].Body, "2") {
		t.Fatal("wrong remote deletion")
	}
	for _, mode := range []string{"auto_delete_conversations: false", "read_only: true"} {
		if err := configure([]byte("state_dir: " + cfg.StateDir + "\nnative_tools: true\n" + mode)); err != nil {
			t.Fatal(err)
		}
		enqueue("5", 4*time.Hour)
		drainNativeCleanupAt(ctl, nil, now.Add(3*time.Hour))
		if len(env.deletes) != 1 || len(readStateList[nativeCleanup](cfg.StateDir, cleanupFile)) != 2 {
			t.Fatal("disabled cleanup changed remote or pending records")
		}
	}
}

func TestRC7LegacyConfiguration(t *testing.T) {
	dir := testStore(t)
	c := getConfig()
	if !c.autoDeleteNative() || c.CleanupDelaySec != 7200 || c.CleanupMaxTracked != 32 || c.CleanupBatchSize != 5 || c.CleanupIntervalSec != 300 || c.NativeCursorMaxPerAccount != 64 || c.VerificationCooldownSec != 300 || c.QueueTimeoutSec != 30 || c.ToolTurnTimeoutSec != 180 {
		t.Fatal("legacy defaults")
	}
	if err := configure([]byte("state_dir: " + dir + "\nqueue_timeout_sec: 90\ntool_turn_timeout_sec: 600")); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"cleanup_delay_sec: 59", "cleanup_max_tracked: 0", "cleanup_batch_size: 21", "cleanup_interval_sec: 3601", "native_cursor_max_per_account: 513", "verification_cooldown_sec: 59"} {
		if configure([]byte(bad)) == nil {
			t.Fatal("accepted", bad)
		}
	}
}

func TestSerialCleanupAcrossAccounts(t *testing.T) {
	env := stickyEnv(t)
	if err := configure([]byte("state_dir: " + getConfig().StateDir + "\nnative_tools: true\ncleanup_batch_size: 1")); err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{}
	now := time.Now()
	for _, uid := range []string{"a", "b"} {
		c := testCredential()
		c.UID = uid
		files[uid+".json"], _ = json.Marshal(c)
		nativeSessions.Lock()
		for id, age := range map[string]time.Duration{"1": 4 * time.Hour, "2": 3 * time.Hour} {
			at := now.Add(-age)
			queueCleanupLocked(nativeCleanup{uid, id, "local_" + uid + id, "model", at, at})
		}
		flushPendingLocked()
		nativeSessions.Unlock()
	}
	ctl := testControl(t, files)
	var calls []time.Time
	ctl.sender = fakeSender(func(req pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
		calls = append(calls, time.Now())
		if !validNativeDeleteRequest(req.Body, "1") {
			t.Fatal("wrong priority")
		}
		return env.handleHTTP(req)
	})
	drainNativeCleanupAt(ctl, nil, now)
	if len(calls) != 2 || calls[1].Sub(calls[0]) < time.Second || len(nativeSessions.pending) != 2 {
		t.Fatal("batch size or spacing violated")
	}
}

func TestNativeManagementRoundTrip(t *testing.T) {
	dir := testStore(t)
	if err := configure([]byte("state_dir: " + dir + "\ncleanup_delay_sec: 99\nverification_cooldown_sec: 88")); err != nil {
		t.Fatal(err)
	}
	ctl := testControl(t, nil)
	var snapshot struct {
		Settings preferences    `json:"settings"`
		Config   map[string]any `json:"native_config"`
	}
	r := ctl.manage(pluginapi.ManagementRequest{Method: "GET", Path: managementRoot + "snapshot"})
	if json.Unmarshal(r.Body, &snapshot) != nil || snapshot.Config["cleanup_delay_sec"] != float64(99) || snapshot.Config["verification_cooldown_sec"] != float64(88) {
		t.Fatal("native settings absent")
	}
	body, _ := json.Marshal(map[string]any{"settings": snapshot.Settings})
	if ctl.manage(pluginapi.ManagementRequest{Method: "POST", Path: managementRoot + "settings", Body: body}).StatusCode != 200 || getConfig().CleanupDelaySec != 99 {
		t.Fatal("preferences overwrote plugin configuration")
	}
}
