package live

import (
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/redact"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

// payloadMax is the most of a payload that the wire sends to the browser.
const payloadMax = 2048

const workerCheckEvery = 10 * time.Second

type wireFeed struct {
	polled int
	// Only the actual replies to observed store requests bypass sampling.
	quotes map[string]asked
	checks map[string]time.Time
	hidden map[string]time.Time
	reads  map[string]kvLookup
}

type asked struct {
	subject string
	at      time.Time
}

// asksStore reports whether a request goes to the store or a courier.
// Every courier answers a courier quote, so its inbox takes several replies.
func asksStore(subject string) bool {
	return subject == pizza.SubjectQuote || subject == pizza.SubjectCourierQuote || isBooking(subject)
}

// isRushWrite matches the cache write that starts a rush, whatever the
// cache prefix.
func isRushWrite(subject string) bool {
	return strings.HasPrefix(subject, "$KV.LARAVEL_CACHE.") && strings.HasSuffix(subject, "."+pizza.RushKey)
}

// isDiscovery matches the NATS micro protocol's requests, from the Stats page
// or a tool such as nats micro ls. Every service answers in the same inbox.
func isDiscovery(subject string) bool { return strings.HasPrefix(subject, "$SRV.") }

func isBooking(subject string) bool {
	return strings.HasPrefix(subject, "pizza.couriers.") && strings.HasSuffix(subject, ".book")
}

func isRefusal(subject string) bool {
	return strings.HasPrefix(subject, "pizza.couriers.") && strings.HasSuffix(subject, ".refused")
}

type kvLookup struct {
	key string
	at  time.Time
}

func (f *wireFeed) take(m *nats.Msg) (views.WireMsg, bool) {
	if (asksStore(m.Subject) || isDiscovery(m.Subject)) && strings.HasPrefix(m.Reply, "_INBOX.") {
		if f.quotes == nil {
			f.quotes = make(map[string]asked)
		}
		f.quotes[m.Reply] = asked{m.Subject, time.Now()}
	}
	ask, quoted := f.quotes[m.Subject]
	if quoted && ask.subject != pizza.SubjectCourierQuote && !isDiscovery(ask.subject) {
		delete(f.quotes, m.Subject)
	}
	if f.repeatsCheck(m) {
		return views.WireMsg{}, false
	}
	f.trackRead(m)
	read, answered := f.reads[m.Subject]
	if answered {
		delete(f.reads, m.Subject)
	}
	retry := receiptRetryNote(m)
	store := quoted || retry != "" || isStore(m.Subject)
	if !store && f.polled >= pollingPerSecond {
		return views.WireMsg{}, false
	}
	row, ok := wireRow(m)
	if ok && !store {
		f.polled++
	}
	row.Store = store
	if quoted && isDiscovery(ask.subject) {
		row.Note = discoveryReplyNote
	} else if quoted && ask.subject != pizza.SubjectQuote {
		row.Note = courierReplyNote(ask.subject, m.Header.Get(micro.ErrorCodeHeader))
	} else if quoted {
		row.Note = "The price comes back. Request and reply."
		label := m.Header.Get(pizza.PricingHeader)
		if note, ok := quotePricing[label]; ok {
			row.Note = note
			row.Headers = strings.Join(slices.DeleteFunc([]string{row.Headers, pizza.PricingHeader + ": " + label}, func(s string) bool { return s == "" }), "\n")
		}
	}
	if retry != "" {
		row.Note = retry
	}
	if answered && keyNotFound(m.Data) {
		row.Kind, row.Note = "miss", missNote(read.key)
	}
	return row, ok
}

func (f *wireFeed) trackRead(m *nats.Msg) {
	if m.Reply == "" || !strings.HasPrefix(m.Subject, "$JS.API.STREAM.MSG.GET.KV_") {
		return
	}
	var req struct {
		Key string `json:"last_by_subj"`
	}
	if json.Unmarshal(m.Data, &req) != nil || req.Key == "" {
		return
	}
	if f.reads == nil {
		f.reads = make(map[string]kvLookup)
	}
	f.reads[m.Reply] = kvLookup{key: req.Key, at: time.Now()}
}

func keyNotFound(data []byte) bool {
	var reply struct {
		Error struct {
			ErrCode nats.ErrorCode `json:"err_code"`
		} `json:"error"`
	}
	return json.Unmarshal(data, &reply) == nil && reply.Error.ErrCode == nats.JSErrCodeMessageNotFound
}

func (f *wireFeed) repeatsCheck(m *nats.Msg) bool {
	if _, ok := f.hidden[m.Subject]; ok {
		delete(f.hidden, m.Subject)
		return true
	}
	if !strings.HasPrefix(m.Subject, "$JS.API.STREAM.MSG.GET.") {
		return false
	}
	key := string(m.Data)
	if !strings.Contains(key, ".=laravel.queue") && !strings.Contains(key, ".=laravel.schedule-interrupt") {
		return false
	}
	if f.checks == nil {
		f.checks, f.hidden = make(map[string]time.Time), make(map[string]time.Time)
	}
	if time.Since(f.checks[key]) >= workerCheckEvery {
		f.checks[key] = time.Now()
		return false
	}
	f.hidden[m.Reply] = time.Now()
	return true
}

func (f *wireFeed) reset() {
	f.polled = 0
	for key, start := range f.checks {
		if time.Since(start) >= workerCheckEvery {
			delete(f.checks, key)
		}
	}
	for reply, start := range f.hidden {
		if time.Since(start) > 5*time.Second {
			delete(f.hidden, reply)
		}
	}
	for reply, read := range f.reads {
		if time.Since(read.at) > 5*time.Second {
			delete(f.reads, reply)
		}
	}
	for reply, a := range f.quotes {
		if time.Since(a.at) > 5*time.Second {
			delete(f.quotes, reply)
		}
	}
}

func isStore(s string) bool {
	return strings.HasPrefix(s, "pizza.") ||
		strings.HasPrefix(s, "laravel.queues.") ||
		strings.HasPrefix(s, "$KV.LARAVEL_LOCKS.") && (strings.Contains(s, ".claim.orders.") || strings.Contains(s, ".couriers.")) ||
		strings.HasPrefix(s, "$KV.LARAVEL_CACHE.") && (strings.Contains(s, ".couriers.") || strings.Contains(s, ".upgrade.") || strings.Contains(s, ".till.")) ||
		isRushWrite(s) || isDiscovery(s)
}

// wireRow turns a NATS message into a row of the wire. It skips server
// traffic and polling, decodes KV reads, hides reply inboxes, and redacts
// guest IDs, session IDs, CSRF tokens, and IP addresses everywhere else.
func wireRow(m *nats.Msg) (views.WireMsg, bool) {
	s := m.Subject
	switch {
	case strings.HasPrefix(s, "$SYS."), strings.HasPrefix(s, "$JS.EVENT."),
		strings.HasPrefix(s, "$JS.API.CONSUMER.MSG.NEXT."),
		strings.HasPrefix(s, "_INBOX.") && len(m.Data) == 0 && m.Header.Get(micro.ErrorCodeHeader) == "":
		return views.WireMsg{}, false
	}
	row := views.WireMsg{Time: time.Now().Format("15:04:05.000"), Kind: kindOf(s)}
	var data string
	switch {
	case privateValue(s):
		data = "[private]"
	case row.Kind == "reply":
		data = string(m.Data)
		if kv, ok := kvRead(m.Data); ok {
			row.Kind, data = "kv", kv
		}
	default:
		data = string(m.Data)
	}
	if len(data) > payloadMax {
		data = "[large payload omitted]"
	}
	row.Note = noteOf(s, data)
	row.Subject = redact.String(s)
	if strings.HasPrefix(s, "_INBOX.") {
		row.Subject = "_INBOX.…"
	}
	row.Payload = redact.String(data)
	row.Headers = redact.String(headers(m.Header))
	return row, true
}

func kindOf(s string) string {
	switch {
	case s == pizza.SubjectPlaced, s == pizza.SubjectDelivered, s == pizza.SubjectTips:
		return "durable"
	case asksStore(s), isDiscovery(s):
		return "request"
	case strings.HasPrefix(s, "pizza."):
		return "core"
	case strings.HasPrefix(s, "_INBOX."):
		return "reply"
	case strings.HasPrefix(s, "laravel.queues."):
		return "queue"
	case strings.Contains(s, "$KV.") || strings.Contains(s, ".KV_"):
		return "kv"
	}
	return "jetstream"
}

// kvRead unwraps the reply to a KV read, whose key, headers, and value
// JetStream sends in base64.
func kvRead(data []byte) (string, bool) {
	var reply struct {
		Message *struct {
			Subject string `json:"subject"`
			Seq     uint64 `json:"seq"`
			Hdrs    []byte `json:"hdrs"`
			Data    []byte `json:"data"`
		} `json:"message"`
	}
	if json.Unmarshal(data, &reply) != nil || reply.Message == nil {
		return "", false
	}
	m := reply.Message
	out := map[string]any{"key": m.Subject, "seq": m.Seq}
	var hdrs []string
	for _, line := range strings.Split(string(m.Hdrs), "\r\n") {
		if name, _, ok := strings.Cut(line, ":"); ok && publicHeader(name) {
			hdrs = append(hdrs, line)
		}
	}
	if len(hdrs) > 0 {
		out["headers"] = hdrs
	}
	if privateValue(m.Subject) {
		out["value"] = "[private]"
	} else if json.Valid(m.Data) {
		out["value"] = json.RawMessage(m.Data)
	} else {
		out["value"] = string(m.Data)
	}
	b, err := json.Marshal(out)
	return string(b), err == nil
}

func privateValue(subject string) bool {
	return strings.HasPrefix(subject, "$KV.LARAVEL_SESSIONS.") || strings.HasPrefix(subject, "$KV.LARAVEL_LOCKS.")
}

func publicHeader(name string) bool {
	switch strings.ToLower(name) {
	case "nats-msg-id", "nats-schedule", "nats-schedule-target", "nats-expected-last-subject-sequence",
		"nats-ttl", "nats-rollup", "kv-operation", "laravel-expires", "nats-service-error-code", "nats-service-error":
		return true
	}
	return false
}

func headers(h nats.Header) string {
	var lines []string
	for k, vs := range h {
		if !publicHeader(k) {
			continue
		}
		for _, v := range vs {
			lines = append(lines, k+": "+v)
		}
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}
