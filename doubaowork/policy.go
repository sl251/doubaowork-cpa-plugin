package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

// Private journal: never copy credentials, upstream names, device ids or prompts.
// The directory belongs to one CPA installation and is not watched for auth files.
type preferences struct {
	Auto   bool     `json:"auto"`
	Hour   int      `json:"hour"`
	Hidden []string `json:"hidden"`
	Order  []string `json:"order"`
}
type checkinRecord struct {
	Date   string `json:"date"`
	Result string `json:"result"`
	Points int64  `json:"points,omitempty"`
}
type journal struct {
	Settings preferences                  `json:"settings"`
	Checkins map[string]checkinRecord     `json:"checkins"`
	Paused   map[string]bool              `json:"paused"`
	Blocked  map[string]string            `json:"blocked,omitempty"`
	Aliases  map[string]string            `json:"aliases"`
	Efforts  map[string]map[string]string `json:"efforts"`
}

// The live catalog can change independently of stored preferences.
func (j journal) effort(key string, m doubaoModel) string {
	level := j.Efforts[key][m.ID]
	if m.Levels[level] == 0 {
		return ""
	}
	return level
}

var policyStore struct {
	sync.Mutex
	dir  string
	data journal
}
var modelIDPattern = regexp.MustCompile(`^doubao-[a-z0-9][a-z0-9.-]{0,160}$`)

func validSettings(v preferences) bool {
	if v.Hour < 0 || v.Hour > 23 {
		return false
	}
	for _, ids := range [][]string{v.Hidden, v.Order} {
		seen := map[string]bool{}
		if len(ids) > 512 {
			return false
		}
		for _, id := range ids {
			if seen[id] || !modelIDPattern.MatchString(id) {
				return false
			}
			seen[id] = true
		}
	}
	return true
}
func accountKey(uid string) string {
	h := sha256.Sum256([]byte(credentialProvider + "\x00" + uid))
	return hex.EncodeToString(h[:12])
}
func loadJournal(dir string) error {
	policyStore.Lock()
	defer policyStore.Unlock()
	if dir == "" {
		var err error
		dir, err = filepath.Abs(".doubaowork-state")
		if err != nil {
			return err
		}
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || filepath.Dir(dir) == dir {
		return errors.New("invalid state_dir")
	}
	j := journal{Settings: preferences{Hour: 9}}
	if stat, err := os.Lstat(dir); err == nil && (!stat.IsDir() || stat.Mode().Perm()&0077 != 0) {
		return errors.New("state_dir must be private (0700)")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "policy.json"))
	if err != nil && !os.IsNotExist(err) {
		return errors.New("cannot open private state")
	}
	if err == nil && (json.Unmarshal(raw, &j) != nil || !validSettings(j.Settings)) {
		return errors.New("invalid private state; refusing automatic actions")
	}
	if j.Checkins == nil {
		j.Checkins = make(map[string]checkinRecord)
	}
	if j.Paused == nil {
		j.Paused = make(map[string]bool)
	}
	if j.Blocked == nil {
		j.Blocked = make(map[string]string)
	}
	for _, status := range j.Blocked {
		if status != "verification_required" && status != "reauth_required" {
			return errors.New("invalid stored account restriction")
		}
	}
	if j.Aliases == nil {
		j.Aliases = make(map[string]string)
	}
	if j.Efforts == nil {
		j.Efforts = make(map[string]map[string]string)
	}
	policyStore.dir = dir
	policyStore.data = j
	return nil
}
func policySnapshot() journal {
	policyStore.Lock()
	defer policyStore.Unlock()
	return policyStore.data
}

// Copy on write. A failed preflight/fsync must not allow a check-in to be sent.
func updatePolicy(change func(*journal) bool) error {
	policyStore.Lock()
	defer policyStore.Unlock()
	dir := policyStore.dir
	if dir == "" {
		return errors.New("state is not initialized")
	}
	before, _ := json.Marshal(policyStore.data)
	var next journal
	if json.Unmarshal(before, &next) != nil {
		return errors.New("invalid policy")
	}
	if !change(&next) {
		return nil
	}
	if !validSettings(next.Settings) {
		return errors.New("invalid preferences")
	}
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err = writeStateFile(dir, "policy.json", b); err != nil {
		return err
	}
	policyStore.data = next
	return nil
}

func writeStateFile(dir, name string, b []byte) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	stat, err := os.Lstat(dir)
	if err != nil || !stat.IsDir() || stat.Mode().Perm()&0077 != 0 {
		return errors.New("insecure state directory")
	}
	f, err := os.CreateTemp(dir, "."+name+"-")
	if err != nil {
		return err
	}
	temp := f.Name()
	defer os.Remove(temp)
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(temp, filepath.Join(dir, name)); err != nil {
		return err
	}
	root, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return root.Sync()
}
func applyModelOrder(models []doubaoModel, hide bool) []doubaoModel {
	prefs := policySnapshot().Settings
	out := make([]doubaoModel, 0, len(models))
	for _, m := range models {
		if !hide || !containsString(prefs.Hidden, m.ID) {
			out = append(out, m)
		}
	}
	rank := make(map[string]int, len(prefs.Order))
	for i, id := range prefs.Order {
		rank[id] = i - len(prefs.Order)
	}
	sort.SliceStable(out, func(i, j int) bool { return rank[out[i].ID] < rank[out[j].ID] })
	return out
}

type cleanupStats struct {
	Confirmed     int `json:"confirmed,omitempty"`
	Unconfirmed   int `json:"unconfirmed,omitempty"`
	Rejected      int `json:"rejected,omitempty"`
	RequestFailed int `json:"request_failed,omitempty"`
	Skipped       int `json:"skipped,omitempty"`
}

type accountObservation struct {
	Activity activityView                  `json:"activity"`
	Balance  *float64                      `json:"balance,omitempty"`
	Monthly  *monthlyUsage                 `json:"monthly,omitempty"`
	Quota    *pluginapi.QuotaFetchResponse `json:"quota,omitempty"`
	Cleanup  *cleanupStats                 `json:"cleanup,omitempty"`
	At       time.Time                     `json:"quota_at"`
	Expires  string                        `json:"plan_expires,omitempty"`
	Stale    bool                          `json:"quota_stale"`
	Paused   bool                          `json:"paused"`
	Status   string                        `json:"status,omitempty"`
	Cooldown time.Time                     `json:"cooldown"`
}

var accountsRuntime = struct {
	sync.Mutex
	byKey map[string]accountObservation
}{byKey: map[string]accountObservation{}}

func observation(uid string) accountObservation {
	key := accountKey(uid)
	accountsRuntime.Lock()
	defer accountsRuntime.Unlock()
	o := accountsRuntime.byKey[key]
	j := policySnapshot()
	o.Paused = o.Paused || j.Paused[key]
	return withStoredBlock(o, j.Blocked[key])
}

func observeCleanup(uid, result string) {
	if uid == "" {
		return
	}
	key := accountKey(uid)
	accountsRuntime.Lock()
	defer accountsRuntime.Unlock()
	o := accountsRuntime.byKey[key]
	var next cleanupStats
	if o.Cleanup != nil {
		next = *o.Cleanup
	}
	switch result {
	case "confirmed":
		next.Confirmed++
	case "unconfirmed":
		next.Unconfirmed++
	case "rejected":
		next.Rejected++
	case "request_failed":
		next.RequestFailed++
	default:
		next.Skipped++
	}
	o.Cleanup = &next
	accountsRuntime.byKey[key] = o
}

// Do not confuse an upstream availability limit with exhausted credit. For
// inference, hold the account conservatively until the upstream retry hint
// expires, even for generic limits. Never rotate to escape a refusal.
func observeChatFailure(uid string, f *upstreamFailure) {
	if f.GenericRateLimit {
		f.Code = pluginabi.ErrorCodeTransientRateLimit
		f.CredentialScoped = false
	}
	observeFailure(uid, f.Status, f.RetryAfter)
}

func withStoredBlock(o accountObservation, status string) accountObservation {
	if status == "reauth_required" || status == "verification_required" && o.Status != "reauth_required" {
		o.Status = status
	}
	return o
}

func observeError(uid string, status int) {
	observeFailure(uid, status, 0)
}

func observeFailure(uid string, status, retryAfter int) {
	key := accountKey(uid)
	accountsRuntime.Lock()
	defer accountsRuntime.Unlock()
	stored := policySnapshot().Blocked[key]
	o := withStoredBlock(accountsRuntime.byKey[key], stored)
	switch status {
	case 401:
		o.Status = "reauth_required"
		o.Cooldown = time.Time{}
	case 403:
		if o.Status == "reauth_required" {
			return
		}
		o.Status = "verification_required"
		o.Cooldown = time.Time{}
	case 429:
		if o.Status == "verification_required" || o.Status == "reauth_required" {
			return
		}
		o.Status = "cooldown"
		// An excessively long server hint must not overflow Duration.
		seconds := min(int64(max(30, retryAfter)), int64((1<<63-1)/time.Second))
		until := nowFunc().Add(time.Duration(seconds) * time.Second)
		if until.After(o.Cooldown) {
			o.Cooldown = until
		}
	default:
		return
	}
	accountsRuntime.byKey[key] = o
	// Read-only mode never writes private state. If persistence itself fails,
	// retain the process-local block; do not allow this worker to resume.
	if (o.Status == "verification_required" || o.Status == "reauth_required") && stored != o.Status && !getConfig().ReadOnly {
		if err := updatePolicy(func(j *journal) bool {
			if j.Blocked == nil {
				j.Blocked = make(map[string]string)
			}
			j.Blocked[key] = o.Status
			return true
		}); err != nil {
			slog.Warn("could not persist account restriction")
		}
	}
}
func observeBalance(uid string, q pluginapi.QuotaFetchResponse, summary doubaoQuotaSummaryData) {
	key := accountKey(uid)
	accountsRuntime.Lock()
	defer accountsRuntime.Unlock()
	o := accountsRuntime.byKey[key]
	o.At = nowFunc()
	o.Stale = false
	o.Quota = &q
	o.Monthly = panelMonthlyUsage(summary.WindowLimitSection, o.At)
	if o.Status == "persistence_error" || o.Status == "cooldown" && !nowFunc().Before(o.Cooldown) {
		o.Status = ""
	}
	o.Expires = ""
	if s := summary.CurrentSubscription; s != nil {
		o.Expires = parseQuotaTime(s.EndTime)
	}
	o.Balance = nil
	if total, known := parseQuotaNumber(summary.QuotaRemainingAmount); known {
		o.Balance = &total
	}
	if depleted, known := balanceState(summary, o.At); known {
		o.Paused = depleted
		if !getConfig().ReadOnly && o.Paused != policySnapshot().Paused[key] {
			err := updatePolicy(func(j *journal) bool {
				if o.Paused {
					j.Paused[key] = true
				} else {
					delete(j.Paused, key)
				}
				return true
			})
			if err != nil && o.Status != "reauth_required" && o.Status != "verification_required" {
				o.Status = "persistence_error"
			}
		}
	}
	accountsRuntime.byKey[key] = o
}

// Only successful explicit sign-in, after the operator has handled any
// restriction through the official service, removes this local block. No
// Passport/background probe or quota refresh may remove it.
func restoredLogin(uid string) error {
	if err := forgetConversations(accountKey(uid)); err != nil {
		return err
	}
	accountsRuntime.Lock()
	key := accountKey(uid)
	o := withStoredBlock(accountsRuntime.byKey[key], policySnapshot().Blocked[key])
	if o.Status == "reauth_required" || o.Status == "verification_required" {
		if err := updatePolicy(func(j *journal) bool {
			if _, ok := j.Blocked[key]; !ok {
				return false
			}
			delete(j.Blocked, key)
			return true
		}); err != nil {
			accountsRuntime.Unlock()
			return err
		}
		o.Cooldown = time.Time{}
		o.Status = ""
		accountsRuntime.byKey[key] = o
	}
	accountsRuntime.Unlock()
	modelCacheMu.Lock()
	delete(modelCache, uid)
	modelCacheMu.Unlock()
	return nil
}
func guardSession(c credential) error {
	o := observation(c.UID)
	if exp := c.sessionExpiry(); o.Status == "reauth_required" || !exp.IsZero() && !nowFunc().Before(exp) {
		return pluginabiError("reauth_required", "Doubao Work sign-in expired", 401)
	}
	if o.Status == "verification_required" {
		return decisionError(&upstreamFailure{Code: "verification_required", Message: "Doubao Work verification pending; resolve it through the official service and explicitly sign in again", Status: 403, CredentialScoped: true})
	}
	if left := o.Cooldown.Sub(nowFunc()); left > 0 {
		return decisionError(&upstreamFailure{Code: "rate_limited", Status: 429, Message: "Doubao Work temporary cooldown", CredentialScoped: true, RetryAfter: int(left/time.Second) + 1})
	}
	return nil
}

func guardQuota(c credential) error {
	if err := guardSession(c); err != nil {
		return err
	}
	if observation(c.UID).Paused {
		return decisionError(&upstreamFailure{Code: "quota_exhausted", Status: 429, Message: "Doubao Work quota exhausted; refresh quota after reset", CredentialScoped: true, RetryAfter: 60})
	}
	return nil
}
