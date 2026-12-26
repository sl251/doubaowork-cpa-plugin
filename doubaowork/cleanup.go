package main

import (
	"sort"
	"time"
)

type nativeCleanup struct {
	UID      string    `json:"uid"`
	ID       string    `json:"conversation_id"`
	Local    string    `json:"local_conversation_id"`
	Model    string    `json:"model_key"`
	Created  time.Time `json:"created_at"`
	LastUsed time.Time `json:"last_used"`
}

type remoteConversation struct{ uid, id string }

func (j nativeCleanup) remote() remoteConversation { return remoteConversation{j.UID, j.ID} }

func (j nativeCleanup) valid() bool {
	return j.UID != "" && positiveID(j.ID) != 0 && j.Model != "" && !j.Created.IsZero() && !j.LastUsed.Before(j.Created)
}

func cleanupEnabled() bool {
	cfg := getConfig()
	return cfg.NativeTools && cfg.autoDeleteNative() && !cfg.ReadOnly
}

func queueCleanupLocked(j nativeCleanup) {
	if !cleanupEnabled() || !j.valid() || j.Local == "" {
		return
	}
	nativeSessions.pending[j.remote()] = j
	nativeSessions.pendingDirty = true
}

func cancelCleanupLocked(key remoteConversation) {
	if _, ok := nativeSessions.pending[key]; ok {
		delete(nativeSessions.pending, key)
		nativeSessions.pendingDirty = true
	}
}

func referencedLocked(j nativeCleanup) bool {
	for _, v := range nativeSessions.history {
		if (v.meta.UID == j.UID && v.cursor.id == j.ID) || v.meta.Local == j.Local {
			return true
		}
	}
	for s := range nativeSessions.all {
		s.mu.Lock()
		used := s.localConvID == j.Local || s.cleanup.Local == j.Local || s.uid == j.UID && (s.prior.id == j.ID || s.parser.cursor.id == j.ID)
		s.mu.Unlock()
		if used {
			return true
		}
	}
	return false
}

func cleanupBatches(now time.Time, cfg config) map[string][]nativeCleanup {
	nativeSessions.Lock()
	defer nativeSessions.Unlock()
	groups := map[string][]nativeCleanup{}
	for _, j := range nativeSessions.pending {
		groups[j.UID] = append(groups[j.UID], j)
	}
	for uid, list := range groups {
		sort.Slice(list, func(i, k int) bool { return list[i].LastUsed.Before(list[k].LastUsed) })
		batch := list[:0]
		for i, j := range list {
			idle := now.Sub(j.LastUsed)
			if idle < time.Duration(cfg.CleanupDelaySec)*time.Second && (i >= len(list)-cfg.CleanupMaxTracked || idle < 10*time.Minute) {
				break
			}
			if !referencedLocked(j) {
				batch = append(batch, j)
			}
			if len(batch) == cfg.CleanupBatchSize {
				break
			}
		}
		if len(batch) == 0 {
			delete(groups, uid)
		} else {
			groups[uid] = batch
		}
	}
	return groups
}

// One serial worker, with the scan timer restarted after the entire batch.
// Credentials are looked up afresh and never become part of the ledger.
func drainNativeCleanup(ctl control, stop <-chan struct{}) {
	drainNativeCleanupAt(ctl, stop, nowFunc())
}

func drainNativeCleanupAt(ctl control, stop <-chan struct{}, now time.Time) {
	if !cleanupEnabled() {
		return
	}
	batches := cleanupBatches(now, getConfig())
	if len(batches) == 0 {
		return
	}
	accounts, err := ctl.accounts()
	if err != nil {
		return
	}
	var next time.Time
	for _, a := range accounts {
		if a.disabled() || a.entry.Unavailable {
			continue
		}
		for _, j := range batches[a.c.UID] {
			if wait := time.Until(next); wait > 0 {
				select {
				case <-stop:
					return
				case <-time.After(wait):
				}
			}
			select {
			case <-stop:
				return
			default:
			}
			if !cleanupEnabled() {
				return
			}
			if guardSession(a.c) != nil {
				break
			}
			nativeSessions.Lock()
			safe := nativeSessions.pending[j.remote()] == j && !referencedLocked(j)
			nativeSessions.Unlock()
			if !safe {
				continue
			}
			result := cleanupNativeConversation(ctl.sender, a.c, j.ID)
			next = time.Now().Add(time.Second)
			if result != "confirmed" {
				break
			}
			nativeSessions.Lock()
			if nativeSessions.pending[j.remote()] == j {
				cancelCleanupLocked(j.remote())
				flushPendingLocked()
			}
			nativeSessions.Unlock()
		}
	}
}
