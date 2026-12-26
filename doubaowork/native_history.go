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
// signals qualify a conversation for scoped cursor reuse.
func nativeScope(req pluginapi.ExecutorRequest, chat parsedChatRequest) ([32]byte, bool) {
	caller, _ := req.Metadata[pluginapi.CallerScopeMetadataKey].(string)
	var body struct {
		Session       string `json:"session_id"`
		Alias         string `json:"sessionId"`
		XSession      string `json:"X-Session-Id"`
		SessionHeader string `json:"Session-Id"`
		Key           string `json:"prompt_cache_key"`
	}
	raw := req.OriginalRequest
	if len(raw) == 0 {
		raw = req.Payload
	}
	id := chat.SessionID
	validBody := json.Unmarshal(raw, &body) == nil
	if validBody {
		for _, v := range []string{body.Session, body.Alias, body.XSession, body.SessionHeader} {
			if v == "" {
				continue
			}
			if id != "" && id != v {
				return fingerprint([]string{caller, "conflict"}), false
			}
			id = v
		}
	}
	id, err := sessionSignal(req, id)
	kind := "session"
	if validBody && err == nil && id == "" && len(body.Key) <= 256 && strings.TrimSpace(body.Key) == body.Key {
		kind, id = "prompt_cache_key", body.Key
	}
	return fingerprint([]string{caller, kind, id}), err == nil && id != ""
}

type nativeCursorEntry struct {
	cursor    workCursor
	expires   time.Time
	meta      nativeCleanup
	sysDigest [32]byte
	owned     bool // Only a matching creation ACK grants cleanup authority. store:true revokes it.
}

// A continuation consumes its prefix. A leased cursor is never a cleanup candidate.
func takeNativeCursor(key [32]byte, now time.Time) nativeCursorEntry {
	nativeSessions.Lock()
	defer nativeSessions.Unlock()
	entry, ok := nativeSessions.history[key]
	if !ok {
		return nativeCursorEntry{}
	}
	delete(nativeSessions.history, key)
	nativeSessions.cursorDirty = true
	if !now.Before(entry.expires) {
		retireNativeLocked(entry)
		flushPendingLocked()
		return nativeCursorEntry{}
	}
	return entry
}

func retireNativeLocked(entry nativeCursorEntry) {
	nativeSessions.cursorDirty = true
	if entry.owned {
		queueCleanupLocked(entry.meta)
	}
}

func expireHistoryLocked(now time.Time) {
	for k, v := range nativeSessions.history {
		if !now.Before(v.expires) {
			delete(nativeSessions.history, k)
			retireNativeLocked(v)
		}
	}
}

func saveNativeCursor(key [32]byte, entry nativeCursorEntry, now time.Time) {
	nativeSessions.Lock()
	defer nativeSessions.Unlock()
	if old, ok := nativeSessions.history[key]; ok && old.cursor.id != entry.cursor.id {
		retireNativeLocked(old)
	}
	entry.meta.LastUsed = now
	entry.expires = now.Add(nativeHistoryTTL)
	cancelCleanupLocked(entry.meta.remote())
	nativeSessions.history[key] = entry
	nativeSessions.cursorDirty = true
	if len(nativeSessions.history) > maxNativeHistoryEntries {
		expireHistoryLocked(now)
	}
	if entry.meta.UID != "" {
		trimNativeLocked(entry.meta.UID, getConfig().NativeCursorMaxPerAccount)
	}
	if len(nativeSessions.history) > maxNativeHistoryEntries {
		trimNativeLocked("", maxNativeHistoryEntries)
	}
	flushPendingLocked()
}

func trimNativeLocked(uid string, limit int) {
	var oldest [32]byte
	var expiry time.Time
	count := 0
	for k, v := range nativeSessions.history {
		if uid != "" && v.meta.UID != uid {
			continue
		}
		count++
		if expiry.IsZero() || v.expires.Before(expiry) {
			oldest, expiry = k, v.expires
		}
	}
	if count > limit {
		entry := nativeSessions.history[oldest]
		delete(nativeSessions.history, oldest)
		retireNativeLocked(entry)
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

func staleCursorFailure() *upstreamFailure {
	return &upstreamFailure{Code: "stale_native_cursor", Status: 502, Message: "Doubao Work conversation unavailable"}
}

func staleConversation(f *upstreamFailure, raw []byte) bool {
	if f.Status == 401 || f.Status == 403 || f.Status == 429 {
		return false
	}
	if f.Status == 404 || f.Status == 410 {
		return true
	}
	var detail struct {
		Code      string `json:"code"`
		ErrorCode string `json:"error_code"`
		Message   string `json:"message"`
		Msg       string `json:"msg"`
		ErrorMsg  string `json:"error_msg"`
		Error     struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
		Details struct {
			Message string `json:"error_message"`
		} `json:"error_details"`
	}
	_ = json.Unmarshal(raw, &detail)
	for _, msg := range []string{detail.Code, detail.ErrorCode, detail.Message, detail.Msg, detail.ErrorMsg, detail.Error.Message, detail.Error.Code, detail.Details.Message} {
		msg = strings.ToLower(strings.ReplaceAll(msg, "_", " "))
		for _, phrase := range []string{
			"conversation not found", "conversation does not exist", "conversation deleted", "conversation has been deleted",
			"conversation expired", "invalid conversation", "conversation invalid", "invalid cursor", "cursor expired", "cursor invalid", "stale cursor",
			"会话不存在", "会话已删除", "会话已过期", "会话失效", "对话不存在", "对话已删除", "游标失效",
		} {
			if strings.Contains(msg, phrase) {
				return true
			}
		}
	}
	return false
}
