package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func checkNativeFile(t *testing.T, name string) {
	t.Helper()
	dir := getConfig().StateDir
	path := filepath.Join(dir, name)
	for file, mode := range map[string]os.FileMode{dir: 0700, path: 0600} {
		st, err := os.Stat(file)
		if err != nil || st.Mode().Perm() != mode {
			t.Fatalf("private mode for %s: %v %v", file, st, err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil || !json.Valid(raw) {
		t.Fatal("invalid state", err)
	}
	for _, secret := range []string{"private-message", "private-key", "hello", testCredential().Cookies[0].Value, "sessionid", "messages"} {
		if strings.Contains(string(raw), secret) {
			t.Fatal("sensitive data persisted")
		}
	}
}

func TestCursorReloadAndRejectedContinuation(t *testing.T) {
	for _, mode := range []string{"hit", "http", "sse"} {
		t.Run(mode, func(t *testing.T) {
			env := stickyEnv(t)
			raw, _ := json.Marshal(testCredential())
			req := pluginapi.ExecutorRequest{StorageJSON: raw, Model: "doubao-auto"}
			send := func(extra string) {
				t.Helper()
				req.Payload = []byte(`{"store":false,"prompt_cache_key":"private-key","messages":[{"role":"user","content":"private-message"}` + extra + `]}`)
				if _, err := execute(req, env.sender()); err != nil {
					t.Fatal(err)
				}
			}
			send("")
			flushNativeState()
			checkNativeFile(t, cursorFile)
			resetNativeSessions()
			loadNativeState(getConfig())
			original := env.onOpen
			env.onOpen = func(req pluginapi.HTTPRequest, p *mockStreamPipe) (int, http.Header) {
				if len(env.compReqs) == 2 {
					body := string(req.Body)
					if !strings.Contains(body, `"conversation_id":"101"`) || !strings.Contains(body, `"last_message_index":2`) || strings.Contains(body, "private-message") || !strings.Contains(body, "next-user") {
						t.Fatal("did not resume persisted position")
					}
					if mode == "http" {
						p.send(`{"message":"conversation not found"}`)
						p.end()
						return 404, http.Header{"Content-Type": {"application/json"}}
					}
					if mode == "sse" {
						p.send("event: STREAM_ERROR\ndata: {\"error_code\":500,\"error_msg\":\"会话不存在\"}\n\n")
						p.end()
						return 200, http.Header{"Content-Type": {"text/event-stream"}}
					}
				}
				return original(req, p)
			}
			send(`,{"role":"assistant","content":"hello"},{"role":"user","content":"next-user"}`)
			if mode == "hit" {
				if len(env.compReqs) != 2 {
					t.Fatal("extra request on hit")
				}
			} else if len(env.compReqs) != 3 || !strings.Contains(string(env.compReqs[2].Body), "private-message") || !strings.Contains(string(env.compReqs[2].Body), `"need_create_conversation":true`) {
				t.Fatal("expected one replay with full history")
			}
			if len(nativeSessions.history) != 1 || len(nativeSessions.pending)+len(env.deletes) != 0 {
				t.Fatal("invalid cursor lifecycle")
			}
			env.assertAllStreamsClosed()
		})
	}
}

func TestLoadRecentCursorsAndCorruptState(t *testing.T) {
	stickyEnv(t)
	cfg := getConfig()
	now := time.Now()
	for i, age := range []time.Duration{7 * time.Hour, time.Hour, time.Minute} {
		id := fmt.Sprint(i + 1)
		saveNativeCursor(fingerprint(id), nativeCursorEntry{cursor: workCursor{id, "2", 3}, owned: i != 1, meta: nativeCleanup{UID: "a", ID: id, Model: "m", Created: now.Add(-8 * time.Hour), Local: "local_" + id}}, now.Add(-age))
	}
	resetNativeSessions()
	cfg.NativeCursorMaxPerAccount = 1
	loadNativeState(cfg)
	if len(nativeSessions.history) != 1 || nativeSessions.history[fingerprint("3")].cursor.id != "3" || len(nativeSessions.pending) != 1 || nativeSessions.pending[remoteConversation{"a", "1"}].ID != "1" {
		t.Fatal("expiry, retention or account cap")
	}
	resetNativeSessions()
	for _, file := range []string{cleanupFile, cursorFile} {
		if err := os.WriteFile(filepath.Join(cfg.StateDir, file), []byte("{"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	loadNativeState(cfg)
	if len(nativeSessions.history)+len(nativeSessions.pending) != 0 {
		t.Fatal("trusted corrupt state")
	}
}

func TestStoreTrueRevokesCleanupAcrossRestart(t *testing.T) {
	env := stickyEnv(t)
	raw, _ := json.Marshal(testCredential())
	req := pluginapi.ExecutorRequest{StorageJSON: raw, Model: "doubao-auto"}
	history := `{"role":"user","content":"first"}`
	for i, store := range []bool{false, true, false} {
		req.Payload = []byte(fmt.Sprintf(`{"session_id":"one","store":%t,"messages":[%s]}`, store, history))
		if _, err := execute(req, env.sender()); err != nil {
			t.Fatal(err)
		}
		if i > 0 && !strings.Contains(string(env.compReqs[i].Body), `"conversation_id":"101"`) {
			t.Fatal("lost session after store change")
		}
		history += `,{"role":"assistant","content":"hello"},{"role":"user","content":"next"}`
		resetNativeSessions()
		loadNativeState(getConfig())
	}
	reapNativeSessions(time.Now().Add(7 * time.Hour))
	if len(nativeSessions.pending)+len(env.deletes)+len(nativeSessions.history) != 0 {
		t.Fatal("permanent retention lost")
	}
}
