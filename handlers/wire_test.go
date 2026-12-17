package handlers

import (
	"testing"

	"github.com/nats-io/nats.go"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

const pollSubject = "$KV.LARAVEL_CACHE.pizza.stats.delivered"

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
