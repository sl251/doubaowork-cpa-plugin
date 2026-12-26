package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func stickyEnv(t *testing.T) *mockNativeEnv {
	t.Helper()
	env := newMockNativeEnv(t)
	if err := configure([]byte("state_dir: " + getConfig().StateDir + "\nnative_tools: true\nnative_cursor_reuse: true\n")); err != nil {
		t.Fatal(err)
	}
	env.onOpen = func(req pluginapi.HTTPRequest, pipe *mockStreamPipe) (int, http.Header) {
		var wire struct {
			Meta struct {
				Local string `json:"local_conversation_id"`
				ID    string `json:"conversation_id"`
				Index int    `json:"last_message_index"`
			} `json:"client_meta"`
		}
		if err := json.Unmarshal(req.Body, &wire); err != nil {
			t.Fatal(err)
		}
		id := wire.Meta.ID
		if id == "" {
			id = fmt.Sprint(100 + len(env.compReqs))
		}
		pipe.send(fmt.Sprintf("event: SSE_ACK\ndata: "+`{"ack_client_meta":{"conversation_id":%q,"local_conversation_id":%q,"section_id":"77"}}`+"\n\n", id, wire.Meta.Local))
		pipe.send(fmt.Sprintf("event: STREAM_MSG_NOTIFY\ndata: "+`{"meta":{"conversation_id":%q,"user_type":2,"section_id":"77","index_in_conv":%d}}`+"\n\n", id, wire.Meta.Index+2))
		pipe.send("event: CHUNK_DELTA\ndata: {\"text\":\"hello\"}\n\nevent: SSE_REPLY_END\ndata: {\"end_type\":3}\n\n")
		return 200, http.Header{"Content-Type": {"text/event-stream"}}
	}
	return env
}

func TestNativeScopeCursorAndCleanup(t *testing.T) {
	env := stickyEnv(t)
	c := testCredential()
	raw, _ := json.Marshal(c)
	const first = `{"role":"user","content":"hi"}`
	const next = first + `,{"role":"assistant","content":"hello"},{"role":"user","content":"more"}`
	send := func(caller, session, msgs, store, want string) {
		t.Helper()
		req := pluginapi.ExecutorRequest{Model: "doubao-auto", StorageJSON: raw, Headers: http.Header{}, Metadata: map[string]any{pluginapi.CallerScopeMetadataKey: caller, "canonical_session_id": "same", "lcp_affinity_session_id": "same"}, Payload: []byte(`{` + store + `"messages":[` + msgs + `]}`)}
		if session != "" {
			req.Headers.Set("X-Session-Id", session)
		}
		if _, err := execute(req, env.sender()); err != nil {
			t.Fatal(err)
		}
		body := string(env.compReqs[len(env.compReqs)-1].Body)
		if !strings.Contains(body, `"conversation_id":"`+want+`"`) || (want != "" && strings.Contains(body, "Prior Conversation History")) || (want == "" && msgs == next && !strings.Contains(body, "Prior Conversation History")) {
			t.Fatalf("session %s expected cursor %q", session, want)
		}
	}
	send("a", "A", first, "", "")
	send("a", "B", first, "", "")
	send("b", "A", first, "", "")
	send("a", "A", next, "", "101")
	send("a", "B", next, `"store":true,`, "102")
	send("b", "A", next, "", "103")
	send("a", "A", next, "", "") // consumed prefix cannot fork the same remote cursor
	if len(env.deletes) != 0 {
		t.Fatal("closed stream deleted a live cursor")
	}
	reapNativeSessions(nowFunc().Add(nativeHistoryTTL + time.Second))
	if len(nativeSessions.history) != 0 || len(nativeSessions.pending) != 3 {
		t.Fatal("expired entry or deletion lease leaked")
	}
	ctl := testControl(t, map[string][]byte{"test.json": raw})
	ctl.sender = env.sender()
	drainNativeCleanup(ctl, nil)
	if len(env.deletes) != 0 {
		t.Fatal("cleanup ignored last activity")
	}
	drainNativeCleanupAt(ctl, nil, nowFunc().Add(nativeHistoryTTL))
	if len(env.deletes) != 3 {
		t.Fatalf("cleanup count: %d", len(env.deletes))
	}
	for _, req := range env.deletes {
		if validNativeDeleteRequest(req.Body, "102") {
			t.Fatal("store:true deleted")
		}
	}
	send("a", "A", next, "", "")
	send("a", "", first, "", "")
	send("a", "", next, "", "")
	send("a", "X", first, `"store":false,`, "")
	send("a", "X", next, `"store":false,`, "111")
	if len(env.deletes) != 3 || len(nativeSessions.pending) != 2 {
		t.Fatalf("anonymous cleanup must be deferred, store:false cursor protected: %d", len(env.deletes))
	}
	reapNativeSessions(nowFunc().Add(nativeHistoryTTL + time.Second))
	missing := testControl(t, map[string][]byte{})
	missing.sender = env.sender()
	drainNativeCleanupAt(missing, nil, nowFunc().Add(nativeHistoryTTL))
	if len(env.deletes) != 3 || len(nativeSessions.pending) != 4 {
		t.Fatal("deleted account cleanup")
	}
	env.assertAllStreamsClosed()
}

func TestNativeEvictionAndLease(t *testing.T) {
	testStore(t)
	resetNativeSessions()
	t.Cleanup(resetNativeSessions)
	now := time.Now()
	key := func(i int) [32]byte { return fingerprint(i) }
	put := func(i int, at time.Time) {
		saveNativeCursor(key(i), nativeCursorEntry{cursor: workCursor{id: fmt.Sprint(i + 1), section: "1", index: 2}}, at)
	}
	for i := 0; i < maxNativeHistoryEntries; i++ {
		at := now.Add(time.Duration(i) * time.Second)
		if i < 2 {
			at = now.Add(-nativeHistoryTTL)
		}
		put(i, at)
	}
	put(3000, now.Add(time.Hour))
	if len(nativeSessions.history) != maxNativeHistoryEntries-1 || nativeSessions.history[key(2)].cursor.id == "" {
		t.Fatal("expired entries did not go first")
	}
	put(3001, now.Add(time.Hour))
	put(3002, now.Add(time.Hour))
	if len(nativeSessions.history) != maxNativeHistoryEntries || nativeSessions.history[key(2)].cursor.id != "" {
		t.Fatal("oldest retained")
	}
	if takeNativeCursor(key(3), now).cursor.id == "" || takeNativeCursor(key(3), now).cursor.id != "" {
		t.Fatal("double lease")
	}
	if takeNativeCursor(key(4), now.Add(7*time.Hour)).cursor.id != "" {
		t.Fatal("expired lease")
	}
}

func TestNativeToolDriftDuplicateAndPausedExpiry(t *testing.T) {
	env := stickyEnv(t)
	c := testCredential()
	other := c
	other.UID = "another"
	storeList(other.UID, fallbackModels())
	chat := parsedChatRequest{}
	chat.NativeScope, _ = nativeScope(pluginapi.ExecutorRequest{}, chat)
	paused := func(id string) *liveToolSession {
		s := newLiveToolSession(c, "9", nativeBuildResult{autoDelete: true}, chat, time.Minute)
		s.waitingForDSH = true
		s.activeCallID = id
		s.nativeCallID = "native"
		s.nativeInput = "{}"
		nativeSessions.Lock()
		nativeSessions.all[s] = struct{}{}
		nativeSessions.byCallID[id] = s
		nativeSessions.Unlock()
		return s
	}
	s := paused("call_live")
	for _, id := range []string{"call_live", "call_unknown"} {
		raw, _ := json.Marshal(other)
		payload := fmt.Sprintf(`{"messages":[{"role":"user","content":"ask"},{"role":"assistant","tool_calls":[{"id":%q,"type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","tool_call_id":%q,"content":"latest result"}]}`, id, id)
		_, err := execute(pluginapi.ExecutorRequest{StorageJSON: raw, Model: "doubao-auto", Payload: []byte(payload)}, env.sender())
		if err != nil {
			t.Fatal(err)
		}
		body := string(env.compReqs[len(env.compReqs)-1].Body)
		if !strings.Contains(body, "latest result") || !strings.Contains(body, `"need_create_conversation":true`) || len(env.uploads) != 0 || !s.waitingForDSH {
			t.Fatal("unsafe recovery")
		}
	}
	chat.StoreTrue = true
	got, err := resumeNativeSession(env.sender(), c, "call_live", "ok", false, chat, "9")
	if err != nil || got != s || len(env.uploads) != 1 || s.autoDelete {
		t.Fatal("same account resume failed")
	}
	if _, err = resumeNativeSession(env.sender(), c, "call_live", "ok", false, chat, "9"); statusOf(err) != 409 {
		t.Fatalf("duplicate: %v", err)
	}
	s.close()
	orphan := paused("orphan")
	orphan.armPauseTimer()
	before := orphan.lastActivity
	orphan.touch()
	if !orphan.lastActivity.Equal(before) {
		t.Fatal("heartbeat extended pause")
	}
	reapNativeSessions(before.Add(nativeRetiredCallTTL + time.Second))
	if len(nativeSessions.all)+len(nativeSessions.byCallID)+len(nativeSessions.retiredCalls) != 0 {
		t.Fatal("paused or retired call leaked")
	}
}

func TestNativeConflictingAckNotReusable(t *testing.T) {
	c := testCredential()
	for _, tc := range []struct {
		id, section string
		index       uint64
	}{
		{"201", "77", 4}, {"200", "78", 4}, {"200", "77", 2},
	} {
		s := newLiveToolSession(c, "9", nativeBuildResult{reuse: true, priorCursor: workCursor{id: "200", section: "77", index: 2}}, parsedChatRequest{}, time.Minute)
		s.parser.finished = true
		s.parser.acknowledged = true
		s.parser.cursor = workCursor{id: tc.id, section: tc.section, index: tc.index}
		if _, ok := s.detachCursor(); ok {
			t.Fatal("conflicting or stale cursor reused")
		}
		s.close()
	}
}

func TestNativeCloseRacesToolRegistration(t *testing.T) {
	env := stickyEnv(t)
	chat, err := parseChatRequest([]byte(`{"tools":[{"type":"function","function":{"name":"lookup"}}],"messages":[{"role":"user","content":"ask"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_, declared := buildNativeMCPTools(chat)
	frame := []byte(`data: {"event_type":1,"tool_call":{"id":"native","name":"connector.call","input":"{\"connector_id\":\"bridge\",\"remote_tool_name\":\"lookup\",\"raw_arguments\":\"{}\"}"}}`)
	for i := 0; i < 100; i++ {
		s := newLiveToolSession(testCredential(), "9", nativeBuildResult{connectorID: "bridge", declared: declared}, chat, time.Minute)
		done := make(chan struct{})
		go func() { s.handleSideFrame(frame); close(done) }()
		if i == 0 {
			<-done
			if len(nativeSessions.byCallID) != 1 {
				t.Fatal("test frame failed to pause")
			}
		}
		s.close()
		<-done
		if len(nativeSessions.byCallID) != 0 {
			t.Fatal("late registration leaked")
		}
	}
	env.assertAllStreamsClosed()
}
