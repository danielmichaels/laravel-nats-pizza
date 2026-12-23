package handlers

import (
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

const pollSubject = "$KV.LARAVEL_CACHE.pizza.stats.totals"

func TestStoreMessagesSurviveABurstOfPolling(t *testing.T) {
	var feed wireFeed
	polled := 0
	for range 500 {
		if _, ok := feed.take(nats.NewMsg(pollSubject)); ok {
			polled++
		}
	}
	if polled != pollingPerSecond {
		t.Errorf("showed %d polling rows, want %d", polled, pollingPerSecond)
	}
	for range 100 {
		if _, ok := feed.take(nats.NewMsg(pizza.SubjectChanged)); !ok {
			t.Fatal("dropped a store message after a burst of polling")
		}
	}
}

func TestStoreMessagesLeaveThePollingAllowance(t *testing.T) {
	var feed wireFeed
	for range 100 {
		feed.take(nats.NewMsg(pizza.SubjectLocation))
	}
	if _, ok := feed.take(nats.NewMsg(pollSubject)); !ok {
		t.Error("store messages used up the polling allowance")
	}
}

func TestPollingShowsAgainAfterReset(t *testing.T) {
	var feed wireFeed
	for range pollingPerSecond + 1 {
		feed.take(nats.NewMsg(pollSubject))
	}
	feed.reset()
	if _, ok := feed.take(nats.NewMsg(pollSubject)); !ok {
		t.Error("polling stayed hidden after a reset")
	}
}

func TestHiddenMessagesLeaveThePollingAllowance(t *testing.T) {
	var feed wireFeed
	for range 100 {
		feed.take(nats.NewMsg("$SYS.ACCOUNT.CONNECT"))
	}
	if _, ok := feed.take(nats.NewMsg(pollSubject)); !ok {
		t.Error("hidden messages used up the polling allowance")
	}
}

func TestQuoteReplyBypassesPollingLimitOnce(t *testing.T) {
	feed := wireFeed{polled: pollingPerSecond}
	req := nats.NewMsg(pizza.SubjectQuote)
	req.Reply = "_INBOX.quote"
	feed.take(req)
	reply := nats.NewMsg(req.Reply)
	reply.Data = []byte(`{"cents":1000}`)
	if row, ok := feed.take(reply); !ok || row.Kind != "reply" {
		t.Fatal("missed pricing reply")
	}
	if _, ok := feed.take(reply); ok {
		t.Fatal("inbox remained exempt from sampling")
	}
}

func TestWireShowsOnlyTheStoresPricingLabelOnQuoteReplies(t *testing.T) {
	for _, tc := range []struct {
		quoted       bool
		label, shows string
	}{
		{true, pizza.PricingBusy, "X-Pizza-Pricing: busy"},
		{true, pizza.PricingMenu, "X-Pizza-Pricing: menu"},
		{true, "free pizza for 10.0.0.1", ""},
		{false, pizza.PricingBusy, ""},
	} {
		var feed wireFeed
		reply := nats.NewMsg("_INBOX.quote")
		reply.Data = []byte(`{"cents":1000}`)
		reply.Header.Set(pizza.PricingHeader, tc.label)
		if tc.quoted {
			req := nats.NewMsg(pizza.SubjectQuote)
			req.Reply = reply.Subject
			feed.take(req)
		}
		row, ok := feed.take(reply)
		if !ok || row.Headers != tc.shows || strings.Contains(row.Subject, "quote") {
			t.Errorf("label %q, quoted %v: shown %s with headers %q, want %q", tc.label, tc.quoted, row.Subject, row.Headers, tc.shows)
		}
		if busy := strings.Contains(row.Note, "busy"); busy != (tc.shows != "" && tc.label == pizza.PricingBusy) {
			t.Errorf("label %q, quoted %v: note %q", tc.label, tc.quoted, row.Note)
		}
	}
}

func TestWireExplainsReceiptRetriesPastThePollingLimit(t *testing.T) {
	for _, tc := range []struct {
		subject, data, note string
	}{
		{"$JS.ACK.LARAVEL_EVENTS.receipts.1.8.9.1797833386297812370.0", `-NAK {"delay": 1000000000}`, "delivery 1 of event #8"},
		{"$JS.ACK.LARAVEL_EVENTS.receipts.2.8.10.1797833386297812370.0", "+ACK", "Delivery 2 of event #8"},
		{"$JS.ACK.LARAVEL_EVENTS.receipts.1.7.8.1797833386273974778.0", "+ACK", ""},
		{"$JS.ACK.LARAVEL_EVENTS.till.1.8.8.1797833386297812370.0", `-NAK {"delay": 1000000000}`, ""},
		{"$JS.ACK.LARAVEL_EVENTS.receipts.one.8.9.1797833386297812370.0", `-NAK`, ""},
	} {
		feed := wireFeed{polled: pollingPerSecond}
		row, ok := feed.take(&nats.Msg{Subject: tc.subject, Data: []byte(tc.data)})
		if tc.note == "" {
			if ok {
				t.Errorf("%s %s: showed a sampled-out row with note %q", tc.subject, tc.data, row.Note)
			}
			continue
		}
		if !ok || !row.Store || !strings.Contains(row.Note, tc.note) {
			t.Errorf("%s %s: shown %v, store %v, note %q, want %q", tc.subject, tc.data, ok, row.Store, row.Note, tc.note)
		}
	}
}

func BenchmarkSampledOutPresence(b *testing.B) {
	f := wireFeed{polled: pollingPerSecond}
	m := &nats.Msg{Subject: "$KV.PIZZA_PRESENCE.tab", Data: []byte(`{"guest_id":"0123456789abcdef","page":"store","device":"phone","name":"Cheesy Onion"}`)}
	for b.Loop() {
		f.take(m)
	}
}

func TestWireKeepsKVOperationsPrivate(t *testing.T) {
	for _, subject := range []string{"$KV.LARAVEL_SESSIONS." + strings.Repeat("a", 40), "$KV.LARAVEL_LOCKS.pizza.claim.orders.1.kitchen"} {
		write := &nats.Msg{Subject: subject, Data: []byte("secret"), Header: nats.Header{"Authorization": {"secret"}, "Laravel-Expires": {"123"}}}
		read := &nats.Msg{Subject: "_INBOX.reply", Data: fmt.Appendf(nil, `{"message":{"subject":%q,"data":%q,"hdrs":%q}}`, subject,
			base64.StdEncoding.EncodeToString(write.Data), base64.StdEncoding.EncodeToString([]byte("Authorization: secret\r\nLaravel-Expires: 123\r\n")))}
		for _, msg := range []*nats.Msg{write, read} {
			row, ok := wireRow(msg)
			text := row.Subject + row.Headers + row.Payload
			if !ok || row.Kind != "kv" || row.Note == "" || !strings.Contains(text, "Laravel-Expires") || strings.Contains(text, "secret") || strings.Contains(text, strings.Repeat("a", 40)) {
				t.Errorf("unexpected public row %+v", row)
			}
		}
	}
}

func TestWireDoesNotCutSecretsInHalf(t *testing.T) {
	row, ok := wireRow(&nats.Msg{Subject: pizza.SubjectChanged, Data: []byte(strings.Repeat(" ", payloadMax-10) + "0123456789abcdef")})
	if !ok || strings.Contains(row.Payload, "0123456789") {
		t.Fatal("oversized message leaked part of an ID")
	}
}

func TestWireShowsEveryCourierReplyIncludingRefusals(t *testing.T) {
	feed := wireFeed{polled: pollingPerSecond}
	req := nats.NewMsg(pizza.SubjectCourierQuote)
	req.Reply = "_INBOX.couriers"
	feed.take(req)
	refusal := nats.NewMsg(req.Reply)
	refusal.Header.Set("Nats-Service-Error-Code", "no_drivers")
	refusal.Header.Set("Nats-Service-Error", "All 3 DoorTrash drivers are out.")
	price := nats.NewMsg(req.Reply)
	price.Data = []byte(`{"courier":"youber","cents":510}`)
	for i, m := range []*nats.Msg{refusal, price, price} {
		row, ok := feed.take(m)
		if !ok || row.Kind != "reply" || row.Note == "" {
			t.Fatalf("reply %d: shown %v, kind %q, note %q", i+1, ok, row.Kind, row.Note)
		}
		if i == 0 && (!strings.Contains(row.Headers, "Nats-Service-Error-Code: no_drivers") || !strings.Contains(row.Headers, "DoorTrash drivers are out")) {
			t.Fatalf("refusal headers %q", row.Headers)
		}
	}
	if _, ok := feed.take(&nats.Msg{Subject: "_INBOX.other"}); ok {
		t.Fatal("showed an empty reply that is not a service error")
	}
}

func TestWireShowsEveryServiceThatAnswersDiscovery(t *testing.T) {
	feed := wireFeed{polled: pollingPerSecond}
	req := nats.NewMsg(pizza.SubjectServiceStats)
	req.Reply = "_INBOX.discovery"
	if row, ok := feed.take(req); !ok || row.Kind != "request" {
		t.Fatalf("request shown %v as %q", ok, row.Kind)
	}
	for _, name := range []string{"pricing", "doortrash"} {
		reply := nats.NewMsg(req.Reply)
		reply.Data = []byte(`{"name":"` + name + `"}`)
		if row, ok := feed.take(reply); !ok || row.Note != discoveryReplyNote {
			t.Errorf("%s's answer shown %v with note %q", name, ok, row.Note)
		}
	}
}
