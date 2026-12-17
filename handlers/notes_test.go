package handlers

import (
	"strings"
	"testing"

	"github.com/nats-io/nats.go"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

func TestNotesNameTheFeatureBehindAMessage(t *testing.T) {
	for _, c := range []struct{ subject, payload, want string }{
		{pizza.SubjectPlaced, "", "outbox"},
		{"laravel.queues.default.jobs", `{"job":"pizza.print-receipt"}`, "Deduplicated job"},
		{"laravel.queues.default.delayed.abc", `{"job":"laravel.workflow.advance"}`, "Delayed job"},
		{"$KV.LARAVEL_CACHE_LOCKS.pizza_cache_claim=3Apizza=2Eorders=2E1=2Ekitchen", "TOKEN", "Only one person"},
		{"$KV.LARAVEL_CACHE_LOCKS.pizza_cache_claim=3Apizza.orders.1.kitchen", "TOKEN", "Only one person"},
		{"$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE", `{"last_by_subj":"$KV.LARAVEL_CACHE.pizza_cache_till=3Aorders"}`, "takings"},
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

func TestWireSamplesRepeatedWorkerChecks(t *testing.T) {
	var f wireFeed
	get := func(key, reply string) *nats.Msg {
		return &nats.Msg{Subject: "$JS.API.STREAM.MSG.GET.KV_LARAVEL_CACHE", Reply: reply, Data: []byte(`{"last_by_subj":"$KV.LARAVEL_CACHE.` + key + `"}`)}
	}
	shown := func(m *nats.Msg) bool {
		_, ok := f.take(m)
		return ok
	}
	if !shown(get("pizza_cache_laravel=3Aqueue-restart", "_INBOX.a.1")) {
		t.Error("the first check is hidden")
	}
	if shown(get("pizza_cache_laravel=3Aqueue-restart", "_INBOX.a.2")) {
		t.Error("a repeated check is shown")
	}
	if shown(&nats.Msg{Subject: "_INBOX.a.2", Data: []byte(`{"error":{"code":404}}`)}) {
		t.Error("the reply to a hidden check is shown")
	}
	if !shown(get("pizza_cache_menu", "_INBOX.a.3")) {
		t.Error("another cache read is hidden")
	}
}
