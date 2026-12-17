package handlers

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

// wire turns NATS messages into rows that are safe to show to anyone. It
// hides sessions and system traffic, hides KV keys other than locks, since
// rate limit keys hold IP addresses, shows only the name and run ID of
// queued jobs, and shows payloads only for the store's own subjects and
// their quote replies.
type wire struct {
	quotes map[string]bool
}

func (w *wire) row(m *nats.Msg) (views.WireMsg, bool) {
	s := m.Subject
	if m.Reply != "" && s == pizza.SubjectQuote {
		if len(w.quotes) > 100 {
			clear(w.quotes)
		}
		w.quotes[m.Reply] = true
	}
	switch {
	case strings.HasPrefix(s, "$SYS."), strings.HasPrefix(s, "$JS.EVENT."),
		strings.Contains(s, "SESSIONS"), strings.HasPrefix(s, "$JS.API.CONSUMER.MSG.NEXT."),
		strings.HasPrefix(s, "_INBOX.") && len(m.Data) == 0:
		return views.WireMsg{}, false
	}
	row := views.WireMsg{Time: time.Now().Format("15:04:05.000"), Subject: s, Kind: "jetstream"}
	show := false
	switch {
	case s == pizza.SubjectPlaced, s == pizza.SubjectDelivered:
		row.Kind, show = "durable", true
	case s == pizza.SubjectQuote:
		row.Kind, show = "request", true
	case strings.HasPrefix(s, "pizza."):
		row.Kind, show = "core", true
	case strings.HasPrefix(s, "_INBOX."):
		row.Kind = "request"
		if w.quotes[s] {
			delete(w.quotes, s)
			row.Kind, show = "reply", true
		}
	case strings.HasPrefix(s, "laravel.queues."):
		row.Kind = "queue"
		if job, ok := jobOf(m.Data); ok {
			row.Payload = job
			return row, true
		}
	case strings.Contains(s, "$KV.") || strings.Contains(s, ".KV_"):
		row.Kind = "kv"
		row.Subject = hideKey(s)
	}
	if show {
		row.Payload = string(m.Data)
		if len(row.Payload) > 200 {
			row.Payload = row.Payload[:200] + "…"
		}
	} else if len(m.Data) > 0 {
		row.Payload = fmt.Sprintf("[%d bytes hidden]", len(m.Data))
	}
	return row, true
}

// jobOf is a queued job's name and, for a workflow step, its run ID. The
// job's other data can hold a guest's ID, so the wire never shows it.
func jobOf(data []byte) (string, bool) {
	var p struct {
		Job  string `json:"job"`
		Data struct {
			RunID string `json:"run_id"`
		} `json:"data"`
	}
	if json.Unmarshal(data, &p) != nil || p.Job == "" {
		return "", false
	}
	out := map[string]string{"job": p.Job}
	if p.Data.RunID != "" {
		out["run"] = p.Data.RunID
	}
	b, _ := json.Marshal(out)
	return string(b), true
}

// hideKey replaces the key in a KV subject, unless the bucket holds locks.
func hideKey(s string) string {
	i := strings.Index(s, "$KV.")
	if i < 0 {
		return s
	}
	rest := s[i+len("$KV."):]
	bucket, _, ok := strings.Cut(rest, ".")
	if !ok || strings.HasSuffix(bucket, "_LOCKS") {
		return s
	}
	return s[:i] + "$KV." + bucket + ".[key hidden]"
}
