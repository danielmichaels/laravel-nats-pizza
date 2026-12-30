package live

import (
	"strings"
	"testing"

	"github.com/nats-io/nats.go"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

func TestNotesNameTheFeatureBehindAMessage(t *testing.T) {
	for _, c := range []struct{ subject, payload, want string }{
		{pizza.SubjectPlaced, "", "outbox"},
		{"laravel.queues.jobs.default", `{"job":"pizza.print-receipt"}`, "Deduplicated job"},
		{"laravel.queues.jobs.default", `{"job":"laravel.workflow.advance"}`, "next step"},
		{"laravel.queues.delayed.default.abc", `{"job":"laravel.workflow.advance"}`, "Delayed job"},
		{"$KV.LARAVEL_LOCKS.pizza.claim.orders.1.kitchen", "TOKEN", "Only one person"},
		{"$KV.LARAVEL_LOCKS.pizza.=schedule.abc.overlap", "TOKEN", "overlapping"},
		{"$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE", `{"last_by_subj":"$KV.LARAVEL_CACHE.pizza.till.totals"}`, "money that guests can spend"},
		{"$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE", `{"last_by_subj":"$KV.LARAVEL_CACHE.pizza.=laravel.queue-restart"}`, "restart"},
		{"pizza.couriers.doortrash.refused", `{"courier":"doortrash"}`, "Laravel event"},
		{"$KV.PIZZA_PRESENCE.abc", "{}", "pages are open"},
	} {
		if got := noteOf(c.subject, c.payload); !strings.Contains(got, c.want) {
			t.Errorf("noteOf(%q) = %q, want it to mention %q", c.subject, got, c.want)
		}
	}
	if got := noteOf("$JS.API.INFO", ""); got != "" {
		t.Errorf("noteOf gave an unknown subject the note %q", got)
	}
}

func TestWireExplainsMissingKeys(t *testing.T) {
	const notFound = `{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10037,"description":"no message found"}}`
	for _, c := range []struct{ name, key, reply, kind, want string }{
		{"queue flag", "pizza.=laravel.queue-restart", notFound, "miss", "queue worker carries on"},
		{"scheduler flag", "pizza.=laravel.schedule-interrupt", notFound, "miss", "scheduler carries on"},
		{"plain key", "pizza.menu", notFound, "miss", "Nothing is stored at $KV.LARAVEL_CACHE.pizza.menu"},
		{"guest key", "pizza.order-rejected.0123456789abcdef", notFound, "miss", "pizza.order-rejected."},
		{"another error", "pizza.menu", `{"error":{"code":503,"err_code":10008}}`, "reply", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			var f wireFeed
			f.take(&nats.Msg{Subject: "$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE", Reply: "_INBOX.a.1", Data: []byte(`{"last_by_subj":"$KV.LARAVEL_CACHE.` + c.key + `"}`)})
			row, ok := f.take(&nats.Msg{Subject: "_INBOX.a.1", Data: []byte(c.reply)})
			if !ok || row.Kind != c.kind || !strings.Contains(row.Note, c.want) {
				t.Errorf("got %+v, want kind %q and a note with %q", row, c.kind, c.want)
			}
			if strings.Contains(row.Note, "0123456789abcdef") {
				t.Errorf("the note shows a guest ID: %q", row.Note)
			}
			if len(f.reads) != 0 {
				t.Error("the answered read is still tracked")
			}
		})
	}
}

func TestWireSamplesRepeatedWorkerChecks(t *testing.T) {
	var f wireFeed
	get := func(key, reply string) *nats.Msg {
		return &nats.Msg{Subject: "$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE", Reply: reply, Data: []byte(`{"last_by_subj":"$KV.LARAVEL_CACHE.` + key + `"}`)}
	}
	shown := func(m *nats.Msg) bool {
		_, ok := f.take(m)
		return ok
	}
	if !shown(get("pizza.=laravel.queue-restart", "_INBOX.a.1")) {
		t.Error("the first check is hidden")
	}
	if shown(get("pizza.=laravel.queue-restart", "_INBOX.a.2")) {
		t.Error("a repeated check is shown")
	}
	if shown(&nats.Msg{Subject: "_INBOX.a.2", Data: []byte(`{"error":{"code":404}}`)}) {
		t.Error("the reply to a hidden check is shown")
	}
	if !shown(get("pizza.=laravel.schedule-interrupt", "_INBOX.b.1")) {
		t.Error("the scheduler's first check is hidden")
	}
	if shown(get("pizza.=laravel.schedule-interrupt", "_INBOX.b.2")) {
		t.Error("a repeated scheduler check is shown")
	}
	if !shown(get("pizza.menu", "_INBOX.a.3")) {
		t.Error("another cache read is hidden")
	}
}
