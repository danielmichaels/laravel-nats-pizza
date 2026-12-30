package live

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/redact"
)

var subjectNotes = map[string]string{
	pizza.SubjectPlaced:    "Saved in the same transaction as the order. Transactional outbox.",
	pizza.SubjectDelivered: "Counted in the day's stats. Durable subscription.",
	pizza.SubjectChanged:   "Tells every open page that an order moved. Core publish.",
	pizza.SubjectLocation:  "A driver's position, once a second. Core publish.",
	pizza.SubjectSpent:     "A guest spent money from the till. Every open page hears about it. Core publish.",
	pizza.SubjectTips:      "Tips for a guest who cooked or drove. Saved in the same transaction as the delivery or the rating. Durable subscription.",
	pizza.SubjectPaid:      "The tips are in the database, so every open leaderboard updates. Core publish.",
	pizza.SubjectQuote:     "Asks the pricing service for a price. Request and reply.",
	pizza.SubjectCourierQuote: "Pricing at checkout, or the kitchen when the pizza is ready, asks DoorTrash, Youber Eats " +
		"and Postmeh at once and takes every quote that arrives. RequestMany to three queue groups.",
}

const discoveryReplyNote = "A running service names its version, endpoints and request counts. NATS service discovery."

// courierReplyNote explains a courier's answer to a quote or a booking.
func courierReplyNote(asked, code string) string {
	switch {
	case asked == pizza.SubjectCourierQuote && code == "":
		return "A courier's price. Each busy driver makes it dearer. One of up to three replies."
	case asked == pizza.SubjectCourierQuote:
		return "This courier has no free drivers, so it answers with a service error code, not a price."
	case code == pizza.FleetFull:
		return "The courier filled up after it quoted. The kitchen books the next cheapest."
	case code == "":
		return "The courier holds a driver for this order until delivery."
	}
	return "The courier could not book. Service error."
}

var queueNotes = []struct{ has, note string }{
	{"laravel.workflow.advance", "Moves an order's workflow to its next step. Queued job."},
	{"pizza.print-receipt", "Prints the receipt once, even if the event arrives twice. Deduplicated job."},
	{"pizza.place-order", "Places the order once, even after a double click. Deduplicated job."},
}

var storeNotes = []struct{ has, note string }{
	{".claim.orders.", "Only one person can claim this. Cache lock."},
	{".rush.calm", "Holds off the next rush. Cache add, so only one scheduler starts it."},
	{".rush", "A lunch or dinner rush starts. A cache key that expires when it ends."},
	{".turned-down.", "A courier turned an order away. Cache counter for the Stats page."},
	{".booked.", "A courier's booking, so a repeated booking gets the same driver. Cache."},
	{".couriers.", "A courier's driver goes out or comes back. One cache lock per driver."},
	{"LARAVEL_LOCKS", "Keeps scheduled tasks and jobs from overlapping. Cache lock."},
	{"LARAVEL_SESSIONS", "A visitor's session. Session store on JetStream KV."},
	{"LARAVEL_FEATURES", "Who gets pineapple. Feature flags on JetStream KV."},
	{"PIZZA_PRESENCE", "Which pages are open. A KV bucket whose keys expire."},
	{".till.", "The day's takings, and the money that guests can spend. One cache value, updated with compare-and-swap, so two guests can't spend the same money."},
	{".upgrade.", "An upgrade that a guest bought. A cache key that expires when the upgrade wears off."},
	{".bought.", "Holds off a guest's next purchase for a minute. Cache add."},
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

// receiptRetryNote explains the receipt printer's answer to a delivery of
// an OrderPlaced event when that answer is part of a retry. The reply
// subject of a delivery is
// $JS.ACK.<stream>.<consumer>.<delivery>.<stream seq>.<consumer seq>.<time>.<pending>.
func receiptRetryNote(m *nats.Msg) string {
	if !strings.HasPrefix(m.Subject, "$JS.ACK.LARAVEL_EVENTS.") {
		return ""
	}
	t := strings.Split(m.Subject, ".")
	if len(t) != 9 || t[3] != "receipts" {
		return ""
	}
	delivery, err1 := strconv.ParseUint(t[4], 10, 64)
	seq, err2 := strconv.ParseUint(t[5], 10, 64)
	if err1 != nil || err2 != nil {
		return ""
	}
	switch {
	case strings.HasPrefix(string(m.Data), "-NAK"):
		return fmt.Sprintf("The receipt printer failed on delivery %d of event #%d, so JetStream delivers it again. Negative acknowledgement.", delivery, seq)
	case string(m.Data) == "+ACK" && delivery > 1:
		return fmt.Sprintf("Delivery %d of event #%d queued the receipt. Acknowledgement.", delivery, seq)
	}
	return ""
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
	if isDiscovery(subject) {
		return "Asks every running service to describe itself. NATS service discovery."
	}
	if isBooking(subject) {
		return "The kitchen books the cheapest courier. Request and reply on a typed subject."
	}
	if isRefusal(subject) {
		return "A full courier turned an order away. The store receives it as a Laravel event, and a listener counts it."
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
