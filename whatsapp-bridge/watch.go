package main

// Event-driven tracking of watched chats: when a new message arrives in a chat
// listed in /workspace/whatsapp/watch/chats.json, POST it to the automation
// webhook. The webhook secret is read from a 0600 file and never logged.
// The default webhook URL is read from WA_DEFAULT_WEBHOOK_URL or watch/.webhook_url.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	_ "time/tzdata"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const (
	watchDir        = "/workspace/whatsapp/watch"
	watchListPath   = watchDir + "/chats.json"
	webhookSecretFn = watchDir + "/.webhook_secret"
	webhookURLFn    = watchDir + "/.webhook_url"
	targetsPath     = watchDir + "/targets.json"
	defaultTarget   = "default"
	transcribePy    = watchDir + "/whisperenv/bin/python"
	transcribeScr   = watchDir + "/transcribe.py"
	// History-sync messages older than this are never announced.
	historyNotifyWindow = 24 * time.Hour
)

type WatchEntry struct {
	JID     string   `json:"jid"`
	Name    string   `json:"name"`
	Note    string   `json:"note"`
	Targets []string `json:"targets,omitempty"` // empty = ["default"]
}

// WebhookTarget is one webhook destination (a bot's routine).
type WebhookTarget struct {
	URL        string `json:"url"`
	SecretFile string `json:"secret_file"`
}

var (
	watchMu      sync.Mutex
	watchMtime   time.Time
	watchEntries map[string]WatchEntry
	israelTZ     *time.Location
	transcribeMu sync.Mutex
	webhookHTTP  = &http.Client{Timeout: 20 * time.Second}
)

func init() {
	loc, err := time.LoadLocation("Asia/Jerusalem")
	if err != nil {
		loc = time.FixedZone("IST", 2*3600)
	}
	israelTZ = loc
}

// loadWatchList rereads chats.json whenever its mtime changes.
func loadWatchList(logger waLog.Logger) map[string]WatchEntry {
	watchMu.Lock()
	defer watchMu.Unlock()
	st, err := os.Stat(watchListPath)
	if err != nil {
		watchEntries = map[string]WatchEntry{}
		return watchEntries
	}
	if watchEntries != nil && st.ModTime().Equal(watchMtime) {
		return watchEntries
	}
	data, err := os.ReadFile(watchListPath)
	if err != nil {
		logger.Warnf("watch: cannot read watch list: %v", err)
		return watchEntries
	}
	var list []WatchEntry
	if err := json.Unmarshal(data, &list); err != nil {
		logger.Warnf("watch: invalid chats.json (keeping previous list): %v", err)
		if watchEntries == nil {
			watchEntries = map[string]WatchEntry{}
		}
		return watchEntries
	}
	m := make(map[string]WatchEntry, len(list))
	for _, e := range list {
		if e.JID != "" {
			m[strings.TrimSpace(e.JID)] = e
		}
	}
	watchEntries = m
	watchMtime = st.ModTime()
	logger.Infof("watch: loaded %d watched JIDs", len(m))
	return m
}

func findWatched(logger waLog.Logger, jids ...string) (WatchEntry, bool) {
	m := loadWatchList(logger)
	for _, j := range jids {
		if j == "" {
			continue
		}
		if e, ok := m[j]; ok {
			return e, true
		}
	}
	return WatchEntry{}, false
}

// --- dedupe -----------------------------------------------------------------

func (store *MessageStore) initWatchTables() error {
	_, err := store.db.Exec(`CREATE TABLE IF NOT EXISTS webhook_notified (
		message_id TEXT, chat_jid TEXT, notified_at TIMESTAMP,
		PRIMARY KEY (message_id, chat_jid))`)
	if err != nil {
		return err
	}
	// Per-target dedupe. The original webhook_notified table is the record for the
	// "default" target (existing rows stay valid); other targets use this table.
	_, err = store.db.Exec(`CREATE TABLE IF NOT EXISTS webhook_notified_target (
		message_id TEXT, chat_jid TEXT, target TEXT, notified_at TIMESTAMP,
		PRIMARY KEY (message_id, chat_jid, target))`)
	return err
}

func (store *MessageStore) MessageExists(id, chatJID string) bool {
	var n int
	err := store.db.QueryRow("SELECT COUNT(1) FROM messages WHERE id = ? AND chat_jid = ?", id, chatJID).Scan(&n)
	return err == nil && n > 0
}

// claimNotification returns true exactly once per (message_id, chat_jid, target).
func (store *MessageStore) claimNotification(id, chatJID, target string) bool {
	var res sql.Result
	var err error
	if target == defaultTarget {
		res, err = store.db.Exec("INSERT OR IGNORE INTO webhook_notified (message_id, chat_jid, notified_at) VALUES (?, ?, ?)",
			id, chatJID, time.Now())
	} else {
		res, err = store.db.Exec("INSERT OR IGNORE INTO webhook_notified_target (message_id, chat_jid, target, notified_at) VALUES (?, ?, ?, ?)",
			id, chatJID, target, time.Now())
	}
	if err != nil {
		return false
	}
	n, _ := res.RowsAffected()
	return n == 1
}

// --- webhook ------------------------------------------------------------------

var (
	targetsMu    sync.Mutex
	targetsMtime time.Time
	targetsReg   map[string]WebhookTarget
)

// defaultWebhookURL returns the "default" target URL: the WA_DEFAULT_WEBHOOK_URL
// environment variable if set, otherwise the contents of .webhook_url in the watch
// directory. The URL is not hardcoded in the source.
func defaultWebhookURL() string {
	if u := strings.TrimSpace(os.Getenv("WA_DEFAULT_WEBHOOK_URL")); u != "" {
		return u
	}
	if b, err := os.ReadFile(webhookURLFn); err == nil {
		return strings.TrimSpace(string(b))
	}
	return ""
}

func builtinTargets() map[string]WebhookTarget {
	return map[string]WebhookTarget{defaultTarget: {URL: defaultWebhookURL(), SecretFile: webhookSecretFn}}
}

// loadTargets rereads targets.json whenever its mtime changes. "default" is built in
// (and cannot be overridden). An invalid file keeps the previous registry.
func loadTargets(logger waLog.Logger) map[string]WebhookTarget {
	targetsMu.Lock()
	defer targetsMu.Unlock()
	if targetsReg == nil {
		targetsReg = builtinTargets()
	}
	st, err := os.Stat(targetsPath)
	if err != nil {
		return targetsReg // no file: only default
	}
	if st.ModTime().Equal(targetsMtime) {
		return targetsReg
	}
	targetsMtime = st.ModTime() // warn once per file version
	data, err := os.ReadFile(targetsPath)
	if err != nil {
		logger.Warnf("watch: cannot read targets.json (keeping previous registry): %v", err)
		return targetsReg
	}
	var file map[string]WebhookTarget
	if err := json.Unmarshal(data, &file); err != nil {
		logger.Warnf("watch: invalid targets.json (keeping previous registry): %v", err)
		return targetsReg
	}
	reg := builtinTargets()
	for name, t := range file {
		name = strings.TrimSpace(name)
		if name == "" || name == defaultTarget {
			logger.Warnf("watch: targets.json: name %q is reserved/empty (keeping previous registry)", name)
			return targetsReg
		}
		if !strings.HasPrefix(t.URL, "https://") || strings.TrimSpace(t.SecretFile) == "" {
			logger.Warnf("watch: targets.json: target %q needs an https url and secret_file (keeping previous registry)", name)
			return targetsReg
		}
		reg[name] = t
	}
	targetsReg = reg
	names := make([]string, 0, len(reg))
	for n := range reg {
		names = append(names, n)
	}
	sort.Strings(names)
	logger.Infof("watch: loaded %d webhook targets: %s", len(reg), strings.Join(names, ", "))
	return reg
}

func entryTargets(e WatchEntry) []string {
	if len(e.Targets) == 0 {
		return []string{defaultTarget}
	}
	return e.Targets
}

func readSecretFile(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// postWebhookSync posts payload to one target with retries. Returns last HTTP status
// (0 on network error). Secrets are never logged; only status codes / error classes are.
func postWebhookSync(name string, tgt WebhookTarget, payload map[string]interface{}, logger waLog.Logger) int {
	body, err := json.Marshal(payload)
	if err != nil {
		logger.Warnf("webhook[%s]: marshal failed: %v", name, err)
		return 0
	}
	secret, err := readSecretFile(tgt.SecretFile)
	if err != nil || secret == "" {
		logger.Warnf("webhook[%s]: secret file unreadable or empty", name)
		return 0
	}
	backoff := []time.Duration{0, 3 * time.Second, 15 * time.Second, 60 * time.Second}
	status := 0
	for attempt, wait := range backoff {
		if wait > 0 {
			time.Sleep(wait)
		}
		req, err := http.NewRequest(http.MethodPost, tgt.URL, bytes.NewReader(body))
		if err != nil {
			return 0
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+secret)
		resp, err := webhookHTTP.Do(req)
		if err != nil {
			logger.Warnf("webhook[%s]: attempt %d network error", name, attempt+1)
			status = 0
			continue
		}
		resp.Body.Close()
		status = resp.StatusCode
		if status >= 200 && status < 300 {
			logger.Infof("webhook[%s]: delivered type=%v id=%v status=%d", name, payload["type"], payload["message_id"], status)
			return status
		}
		logger.Warnf("webhook[%s]: attempt %d got HTTP %d", name, attempt+1, status)
		if status >= 400 && status < 500 && status != 408 && status != 429 {
			break // not retryable
		}
	}
	return status
}

func transcribeAudio(path string, logger waLog.Logger) string {
	if _, err := os.Stat(transcribePy); err != nil {
		return ""
	}
	transcribeMu.Lock() // one whisper model in RAM at a time
	defer transcribeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "nice", transcribePy, transcribeScr, path, path+".txt")
	out, err := cmd.Output()
	if err != nil {
		logger.Warnf("watch: transcription failed: %v", err)
		return ""
	}
	return strings.TrimSpace(string(out))
}

type watchedMsg struct {
	ID, ChatJID, Sender, Text, MediaType string
	FromMe                               bool
	Timestamp                            time.Time
	Source                               string // "live" or "history_sync"
}

// notifyIfWatched is called after a message was stored. existedBefore must be
// computed before the store call.
func notifyIfWatched(client *whatsmeow.Client, store *MessageStore, m watchedMsg, altJIDs []string, existedBefore bool, logger waLog.Logger) {
	if existedBefore || m.ID == "" {
		return
	}
	entry, ok := findWatched(logger, append([]string{m.ChatJID}, altJIDs...)...)
	if !ok {
		return
	}
	if m.Source == "history_sync" && time.Since(m.Timestamp) > historyNotifyWindow {
		return
	}
	reg := loadTargets(logger)
	var targets []string
	seen := map[string]bool{}
	for _, name := range entryTargets(entry) {
		if seen[name] {
			continue
		}
		seen[name] = true
		if _, ok := reg[name]; !ok {
			logger.Warnf("watch: chat %s lists unknown target %q (skipped)", m.ChatJID, name)
			continue
		}
		if store.claimNotification(m.ID, m.ChatJID, name) {
			targets = append(targets, name)
		}
	}
	if len(targets) == 0 {
		return
	}
	go func() {
		payload := map[string]interface{}{
			"type":         "message",
			"chat_jid":     m.ChatJID,
			"contact_name": entry.Name,
			"note":         entry.Note,
			"sender":       m.Sender,
			"from_me":      m.FromMe,
			"timestamp":    m.Timestamp.In(israelTZ).Format("2006-01-02T15:04:05-07:00"),
			"text":         m.Text,
			"media_type":   m.MediaType,
			"message_id":   m.ID,
			"source":       m.Source,
		}
		if m.MediaType != "" {
			ok, _, _, path, err := downloadMedia(client, store, m.ID, m.ChatJID)
			if ok {
				payload["media_path"] = path
				if m.MediaType == "audio" && !m.FromMe {
					if t := transcribeAudio(path, logger); t != "" {
						payload["transcript"] = t
					}
				}
			} else if err != nil {
				payload["media_error"] = err.Error()
			}
		}
		var wg sync.WaitGroup
		for _, name := range targets {
			p := make(map[string]interface{}, len(payload)+1)
			for k, v := range payload {
				p[k] = v
			}
			p["target"] = name
			wg.Add(1)
			go func(name string, p map[string]interface{}) {
				defer wg.Done()
				postWebhookSync(name, reg[name], p, logger)
			}(name, p)
		}
		wg.Wait()
	}()
}

// --- connection health ---------------------------------------------------------
//
// The box is frozen (checkpointed) while no agent is active. During a freeze the
// monotonic clock stops, so whatsmeow's keepalive logic (time.Since) never sees the
// outage and only reconnects after ~75 s of *awake* failures. All durations below
// use time.Time values carrying the monotonic reading, and a resume watchdog
// forces a reconnect as soon as a wall-clock jump is noticed.

var (
	healthMu            sync.Mutex
	hKeepaliveFailSince time.Time // zero = ok (monotonic-aware)
	hLastConnected      time.Time
	hLastDisconnected   time.Time
	hLastResume         time.Time
	hLastResumeFrozen   time.Duration
	hLastSendTimeout    time.Time
	healthLoggedOut     atomic.Bool
	healthStarted       = time.Now()
	resumeCount         atomic.Int64
)

func trackConnectionEvent(evt interface{}) {
	now := time.Now()
	healthMu.Lock()
	defer healthMu.Unlock()
	switch evt.(type) {
	case *events.Connected:
		hLastConnected = now
		hKeepaliveFailSince = time.Time{}
		healthLoggedOut.Store(false)
	case *events.KeepAliveTimeout:
		if hKeepaliveFailSince.IsZero() {
			hKeepaliveFailSince = now
		}
	case *events.KeepAliveRestored:
		hKeepaliveFailSince = time.Time{}
	case *events.Disconnected:
		hLastDisconnected = now
	case *events.LoggedOut:
		healthLoggedOut.Store(true)
	}
}

func keepaliveFailingFor() time.Duration {
	healthMu.Lock()
	defer healthMu.Unlock()
	if hKeepaliveFailSince.IsZero() {
		return 0
	}
	return time.Since(hKeepaliveFailSince)
}

func lastConnectedTime() time.Time {
	healthMu.Lock()
	defer healthMu.Unlock()
	return hLastConnected
}

// forceReconnect drops the socket and waits (up to d) for a fresh Connected event.
func forceReconnect(client *whatsmeow.Client, reason string, d time.Duration, logger waLog.Logger) bool {
	before := time.Now()
	logger.Warnf("Forcing reconnect: %s", reason)
	client.ResetConnection()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if lastConnectedTime().After(before) && client.IsConnected() {
			return true
		}
		time.Sleep(250 * time.Millisecond)
	}
	logger.Warnf("Reconnect not confirmed within %s", d)
	return false
}

// startResumeWatchdog detects box freeze/resume via wall-vs-monotonic drift and
// forces an immediate reconnect so queued messages are delivered right away.
func startResumeWatchdog(client *whatsmeow.Client, logger waLog.Logger) {
	go func() {
		const tick = 10 * time.Second
		prev := time.Now()
		for {
			time.Sleep(tick)
			now := time.Now()
			frozen := now.Round(0).Sub(prev.Round(0)) - now.Sub(prev)
			prev = now
			if frozen > 20*time.Second {
				resumeCount.Add(1)
				healthMu.Lock()
				hLastResume = now
				hLastResumeFrozen = frozen
				healthMu.Unlock()
				go forceReconnect(client, fmt.Sprintf("box resumed after ~%s frozen", frozen.Round(time.Second)), 30*time.Second, logger)
			}
		}
	}()
}

// ensureFreshConnection is called before a send: if the link looks stale, reconnect first.
func ensureFreshConnection(client *whatsmeow.Client, logger waLog.Logger) {
	if !client.IsConnected() || keepaliveFailingFor() > 0 {
		forceReconnect(client, "stale connection before send", 20*time.Second, logger)
	}
}

func noteSendTimeout(client *whatsmeow.Client, logger waLog.Logger) {
	healthMu.Lock()
	hLastSendTimeout = time.Now()
	healthMu.Unlock()
	go forceReconnect(client, "send timed out", 30*time.Second, logger)
}

func registerHealthEndpoint(client *whatsmeow.Client) {
	http.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		healthMu.Lock()
		ts := func(t time.Time) interface{} {
			if t.IsZero() {
				return nil
			}
			return t.In(israelTZ).Format(time.RFC3339)
		}
		ago := func(t time.Time) interface{} {
			if t.IsZero() {
				return nil
			}
			return int64(time.Since(t).Seconds())
		}
		failSecs := int64(0)
		if !hKeepaliveFailSince.IsZero() {
			failSecs = int64(time.Since(hKeepaliveFailSince).Seconds())
		}
		sendTimeoutUnresolved := !hLastSendTimeout.IsZero() && !hLastConnected.After(hLastSendTimeout)
		out := map[string]interface{}{
			"connected":               client.IsConnected(),
			"logged_in":               client.IsLoggedIn(),
			"logged_out_event":        healthLoggedOut.Load(),
			"keepalive_failing_secs":  failSecs,
			"last_connected":          ts(hLastConnected),
			"last_disconnected":       ts(hLastDisconnected),
			"last_resume":             ts(hLastResume),
			"last_resume_frozen_secs": int64(hLastResumeFrozen.Seconds()),
			"resume_count":            resumeCount.Load(),
			"last_send_timeout":       ts(hLastSendTimeout),
			"secs_since_send_timeout": ago(hLastSendTimeout),
			"send_timeout_unresolved": sendTimeoutUnresolved,
			"uptime_awake_secs":       int64(time.Since(healthStarted).Seconds()),
			"pid":                     os.Getpid(),
		}
		healthMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(out)
	})
}
