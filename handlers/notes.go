package handlers

import (
	"strings"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/redact"
)

var subjectNotes = map[string]string{
	pizza.SubjectPlaced:    "Saved in the same transaction as the order. Transactional outbox.",
	pizza.SubjectDelivered: "Counted in the day's stats. Durable subscription.",
	pizza.SubjectChanged:   "Tells every open page that an order moved. Core publish.",
	pizza.SubjectLocation:  "A driver's position, once a second. Core publish.",
	pizza.SubjectQuote:     "Asks the pricing service for a price. Request and reply.",
}

var queueNotes = []struct{ has, note string }{
	{"laravel.workflow.advance", "Moves an order's workflow to its next step. Queued job."},
	{"pizza.print-receipt", "Prints the receipt once, even if the event arrives twice. Deduplicated job."},
	{"pizza.place-order", "Places the order once, even after a double click. Deduplicated job."},
}

var storeNotes = []struct{ has, note string }{
	{".claim.orders.", "Only one person can claim this. Cache lock."},
	{"LARAVEL_LOCKS", "Keeps scheduled tasks and jobs from overlapping. Cache lock."},
	{"LARAVEL_SESSIONS", "A visitor's session. Session store on JetStream KV."},
	{"LARAVEL_FEATURES", "Who gets pineapple. Feature flags on JetStream KV."},
	{"PIZZA_PRESENCE", "Which pages are open. A KV bucket whose keys expire."},
	{".till.", "The day's takings. One cache value, updated with compare-and-swap."},
	{".stats.", "Deliveries and their times. Cache counters on JetStream KV."},
	{".menu", "The menu. Cached on JetStream KV."},
	{"queue-restart", "The queue worker checks whether to restart. Cache read."},
	{"queues-paused", "The queue worker checks whether it is paused. Cache read."},
	{"schedule-interrupt", "The scheduler checks whether to stop. Cache read."},
	{"LARAVEL_CACHE", "The app's cache, on JetStream KV."},
}

// quotePricing explains each pricing label that the store sets on a
// quote reply. The wire shows no other value, because any client can
// reply.
var quotePricing = map[string]string{
	pizza.PricingMenu: "The price comes back at the menu price. The reply's X-Pizza-Pricing header says why. Request and reply.",
	pizza.PricingBusy: "The price comes back 10% higher because the kitchen is busy. The reply's X-Pizza-Pricing header says why. Request and reply.",
}

func missNote(key string) string {
	name := redact.String(key)
	switch {
	case strings.Contains(key, ".=laravel.queue"):
		return name + " isn't set, so the queue worker carries on. Cache miss."
	case strings.Contains(key, ".=laravel.schedule-interrupt"):
		return name + " isn't set, so the scheduler carries on. Cache miss."
	}
	return "Nothing is stored at " + name + ". KV miss."
}

func noteOf(subject, payload string) string {
	if note, ok := subjectNotes[subject]; ok {
		return note
	}
	if strings.HasPrefix(subject, "laravel.queues.") {
		if strings.HasPrefix(subject, "laravel.queues.delayed.") {
			return "Wakes an order's workflow later. Delayed job."
		}
		for _, n := range queueNotes {
			if strings.Contains(payload, n.has) {
				return n.note
			}
		}
		return "A job on the NATS queue."
	}
	text := subject + " " + payload
	for _, n := range storeNotes {
		if strings.Contains(text, n.has) {
			return n.note
		}
	}
	return ""
}
