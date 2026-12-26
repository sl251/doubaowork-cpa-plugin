package main

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

// Host affinity can be inferred from a common prompt. Only explicit client
// signals qualify a conversation for deferred deletion.
func nativeScope(req pluginapi.ExecutorRequest, chat parsedChatRequest) ([32]byte, bool) {
	caller, _ := req.Metadata[pluginapi.CallerScopeMetadataKey].(string)
	id, err := sessionSignal(req, chat.SessionID)
	kind := "session"
	if err == nil && id == "" {
		kind = "prompt_cache_key"
		var body struct {
			Key string `json:"prompt_cache_key"`
		}
		raw := req.OriginalRequest
		if len(raw) == 0 {
			raw = req.Payload
		}
		if json.Unmarshal(raw, &body) == nil && len(body.Key) <= 256 && strings.TrimSpace(body.Key) == body.Key {
			id = body.Key
		}
	}
	return fingerprint([]string{caller, kind, id}), err == nil && id != ""
}

// The only deletion authority is a matching creation ACK. Transfer it along
// with the cursor, never cache credentials or infer ownership from a reply.
type nativeCleanup struct {
	uid, id, local string
}

type nativeCursorEntry struct {
	cursor  workCursor
	expires time.Time
	cleanup nativeCleanup
}

// A continuation consumes its prefix. While in flight (including paused
// tools) the cursor cannot be leased twice or evicted by the reaper.
func takeNativeCursor(key [32]byte, now time.Time) nativeCursorEntry {
	nativeSessions.Lock()
	defer nativeSessions.Unlock()
	entry, ok := nativeSessions.history[key]
	if !ok {
		return nativeCursorEntry{}
	}
	delete(nativeSessions.history, key)
	if !now.Before(entry.expires) {
		queueCleanupLocked(entry.cleanup)
		return nativeCursorEntry{}
	}
	return entry
}

func queueCleanupLocked(job nativeCleanup) {
	if job.id != "" && len(nativeSessions.pending) < maxNativeHistoryEntries {
		nativeSessions.pending = append(nativeSessions.pending, job)
	}
}

func expireHistoryLocked(now time.Time) {
	for k, v := range nativeSessions.history {
		if !now.Before(v.expires) {
			delete(nativeSessions.history, k)
			queueCleanupLocked(v.cleanup)
		}
	}
}

func saveNativeCursor(key [32]byte, entry nativeCursorEntry, now time.Time) {
	nativeSessions.Lock()
	defer nativeSessions.Unlock()
	if old, ok := nativeSessions.history[key]; ok {
		if old.cursor.id != entry.cursor.id {
			queueCleanupLocked(old.cleanup)
		}
		delete(nativeSessions.history, key)
	}
	if len(nativeSessions.history) >= maxNativeHistoryEntries {
		expireHistoryLocked(now)
	}
	if len(nativeSessions.history) >= maxNativeHistoryEntries {
		var oldest [32]byte
		var expiry time.Time
		for k, v := range nativeSessions.history {
			if expiry.IsZero() || v.expires.Before(expiry) {
				oldest, expiry = k, v.expires
			}
		}
		queueCleanupLocked(nativeSessions.history[oldest].cleanup)
		delete(nativeSessions.history, oldest)
	}
	entry.expires = now.Add(nativeHistoryTTL)
	nativeSessions.history[key] = entry
}

// The minute worker processes a bounded batch serially. Resolve credentials
// from CPA at cleanup time so removed or disabled accounts are skipped.
func drainNativeCleanup(ctl control, stop <-chan struct{}) {
	cfg := getConfig()
	if cfg.ReadOnly || !cfg.NativeTools || !cfg.NativeCursorReuse || !cfg.autoDeleteNative() {
		return
	}
	nativeSessions.Lock()
	n := min(len(nativeSessions.pending), 32)
	batch := append([]nativeCleanup(nil), nativeSessions.pending[:n]...)
	clear(nativeSessions.pending[:n])
	nativeSessions.pending = nativeSessions.pending[n:]
	nativeSessions.Unlock()
	if n == 0 {
		return
	}
	accounts, err := ctl.accounts()
	if err != nil {
		return
	}
	for _, job := range batch {
		select {
		case <-stop:
			return
		default:
		}
		for _, a := range accounts {
			if a.c.UID == job.uid && !a.disabled() {
				cleanupNativeConversation(ctl.sender, a.c, job.id, job.local, job.local, false, true)
				break
			}
		}
	}
}

// HTTPRequest has no timeout field. Use CPA's cancellable operation handle
// for background deletion and join the cancellation watcher before returning.
type cleanupSender struct {
	call rpcCall
	stop <-chan struct{}
}

func (s cleanupSender) Do(req pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error) {
	var out pluginapi.HTTPResponse
	var op struct {
		ID string `json:"operation_id"`
	}
	if err := s.call(pluginabi.MethodHostHTTPOperationOpen, struct{}{}, &op); err != nil || op.ID == "" {
		return out, errors.New("cleanup operation unavailable")
	}
	finished := make(chan struct{})
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-finished:
			return
		case <-timer.C:
		case <-s.stop:
		}
		_ = s.call(pluginabi.MethodHostHTTPCancel, op, nil)
	}()
	err := s.call(pluginabi.MethodHostHTTPDo, map[string]any{"operation_id": op.ID, "request": req}, &out)
	close(finished)
	<-joined
	return out, err
}
