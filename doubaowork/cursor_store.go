package main

import (
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
)

const cursorFile = "native_cursors.json"
const cleanupFile = "pending_cleanup.json"

// Persist only remote positions and digests. Tool streams and sandbox IDs
// belong to a single turn and are never resumed across process boundaries.
type diskCursor struct {
	nativeCleanup
	Key     string `json:"key"`
	Digest  string `json:"sys_digest"`
	Section string `json:"section_id"`
	Index   uint64 `json:"last_message_index"`
	Owned   bool   `json:"cleanup_allowed"`
}

func readStateList[T any](dir, name string) []T {
	path := filepath.Join(dir, name)
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nil
	}
	raw, err := os.ReadFile(path)
	var items []T
	if err != nil || json.Unmarshal(raw, &items) != nil {
		return nil
	}
	return items
}

func loadNativeState(cfg config) {
	nativeSessions.Lock()
	defer nativeSessions.Unlock()
	if nativeSessions.dir != "" || !cfg.NativeTools || cfg.ReadOnly {
		return
	}
	dir := cfg.StateDir
	if dir == "" {
		dir = ".doubaowork-state"
	}
	nativeSessions.dir = dir
	for _, j := range readStateList[nativeCleanup](dir, cleanupFile) {
		if j.valid() && j.Local != "" {
			nativeSessions.pending[j.remote()] = j
		}
	}
	now := nowFunc()
	rows := readStateList[diskCursor](dir, cursorFile)
	sort.Slice(rows, func(i, j int) bool { return rows[i].LastUsed.After(rows[j].LastUsed) })
	counts := map[string]int{}
	seen := map[remoteConversation]bool{}
	for _, r := range rows {
		key, kerr := hex.DecodeString(r.Key)
		digest, derr := hex.DecodeString(r.Digest)
		if kerr != nil || derr != nil || len(key) != 32 || len(digest) != 32 || !r.valid() || positiveID(r.Section) == 0 || r.Index == 0 || seen[r.remote()] {
			continue
		}
		seen[r.remote()] = true
		entry := nativeCursorEntry{cursor: workCursor{r.ID, r.Section, r.Index}, meta: r.nativeCleanup, sysDigest: [32]byte(digest), owned: r.Owned && r.Local != "", expires: r.LastUsed.Add(nativeHistoryTTL)}
		if !entry.owned {
			cancelCleanupLocked(r.remote())
		}
		if !now.Before(entry.expires) || counts[r.UID] >= cfg.NativeCursorMaxPerAccount || len(nativeSessions.history) >= maxNativeHistoryEntries {
			retireNativeLocked(entry)
			continue
		}
		cancelCleanupLocked(r.remote())
		nativeSessions.history[[32]byte(key)] = entry
		counts[r.UID]++
	}
	flushPendingLocked()
}

func writeNativeLocked(name string, rows any) bool {
	if nativeSessions.dir == "" {
		return false
	}
	raw, err := json.Marshal(rows)
	if err == nil {
		err = writeStateFile(nativeSessions.dir, name, raw)
	}
	if err != nil {
		slog.Warn("native state write failed", "file", name)
		return false
	}
	return true
}

func flushPendingLocked() {
	if !nativeSessions.pendingDirty {
		return
	}
	rows := make([]nativeCleanup, 0, len(nativeSessions.pending))
	for _, j := range nativeSessions.pending {
		rows = append(rows, j)
	}
	nativeSessions.pendingDirty = !writeNativeLocked(cleanupFile, rows)
}

func flushNativeState() {
	nativeSessions.Lock()
	defer nativeSessions.Unlock()
	flushNativeLocked()
}

func flushNativeLocked() {
	flushPendingLocked()
	if !nativeSessions.cursorDirty {
		return
	}
	rows := make([]diskCursor, 0, len(nativeSessions.history))
	for key, v := range nativeSessions.history {
		rows = append(rows, diskCursor{v.meta, hex.EncodeToString(key[:]), hex.EncodeToString(v.sysDigest[:]), v.cursor.section, v.cursor.index, v.owned})
	}
	nativeSessions.cursorDirty = !writeNativeLocked(cursorFile, rows)
}
