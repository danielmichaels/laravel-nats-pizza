package handlers

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a-h/templ"
	"go.laravel.com/session"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func TestStatsSharesPresenceButMarksOnlyTheViewersOwnTabs(t *testing.T) {
	u := &update{online: sync.OnceValues(func() (presencePatch, error) {
		return renderPresence(nil, []pizza.Presence{
			{GuestID: "private-a", Name: "Sam", Conn: "secret-tab"},
			{GuestID: "private-b", Name: "Sam"},
			{GuestID: "private-a", Name: "Sam"},
		})
	})}
	for guest, selector := range map[string]string{
		"private-a": "#online tbody tr:nth-child(1) td:first-child,#online tbody tr:nth-child(3) td:first-child",
		"private-b": "#online tbody tr:nth-child(2) td:first-child",
	} {
		v := viewer{page: "stats", guestID: guest, last: time.Now()}
		var events []string
		err := v.write(nil, batch{tick: u}, func(e web.Event) error {
			events = append(events, e.Data.(string))
			return nil
		}, nil)
		if err != nil || len(events) != 2 || strings.Count(events[0], "Sam") != 3 || strings.Contains(events[0], "you-badge") {
			t.Fatalf("unexpected presence events: %v, %v", events, err)
		}
		for _, secret := range []string{"private-", "secret-tab"} {
			if strings.Contains(events[0]+events[1], secret) {
				t.Fatal("presence exposed a private identifier")
			}
		}
		if !strings.HasPrefix(events[1], "selector "+selector+"\nmode append\n") || !strings.Contains(events[1], "you-badge") {
			t.Fatalf("wrong badges for %s: %s", guest, events[1])
		}
	}
}

func TestPresencePatchesKeepExistingTabsAndTheirBadges(t *testing.T) {
	left := pizza.Presence{Conn: "left"}
	kept := pizza.Presence{Conn: "kept", GuestID: "me", Name: "Existing"}
	joined := pizza.Presence{Conn: "joined", GuestID: "me", Name: "New"}
	p, err := renderPresence([]pizza.Presence{left, kept}, []pizza.Presence{joined, kept})
	if err != nil || len(p.events) != 2 {
		t.Fatalf("presence update: %v, %v", p.events, err)
	}
	remove, insert := p.events[0].Data.(string), p.events[1].Data.(string)
	if !strings.Contains(remove, "tr:nth-of-type(1)\nmode remove") || !strings.Contains(insert, "tr:nth-of-type(1)\nmode before") ||
		!strings.Contains(insert, "New") || strings.Contains(insert, "Existing") || len(p.rows["me"]) != 1 {
		t.Fatalf("unexpected tab replacement: %+v", p)
	}
}

func TestStorePatchesOnlyTheMovedOrderWithEachViewersToken(t *testing.T) {
	o := models.Order{ID: 7, GuestID: "owner", Status: models.Baking, UpdatedAt: time.Now()}
	other := models.Order{ID: 8, Status: models.Baking, UpdatedAt: time.Now()}
	before := views.Board{Open: 2, Lanes: []views.Lane{{Stage: models.Baking, Orders: []models.Order{o, other}}, {Stage: models.Ready}}}.WithSharedViews()
	o.Status, o.Courier = models.Ready, "youber"
	after := views.Board{Open: 2, Lanes: []views.Lane{{Stage: models.Baking, Orders: []models.Order{other}}, {Stage: models.Ready, Orders: []models.Order{o}}}}.WithSharedViews()
	for _, id := range []string{"guest", "owner"} {
		r := web.NewRequest(httptest.NewRequest("GET", "/stream", nil))
		r.SetSession(session.New("", nil))
		r.Session().Put("guest_id", id)
		r.Session().Put("guest_name", "Alex")
		v := viewer{guestID: id}
		var output strings.Builder
		send := func(e web.Event) error { output.WriteString(e.Data.(string)); return nil }
		patch := func(c templ.Component) error {
			html, err := views.Fragment(r, c)
			output.WriteString(html)
			return err
		}
		if err := v.storeChanges(r, before, send, patch); err != nil {
			t.Fatal(err)
		}
		output.Reset()
		if err := v.storeChanges(r, after, send, patch); err != nil {
			t.Fatal(err)
		}
		got := output.String()
		if !strings.Contains(got, "#lane-baking > article:nth-of-type(1)\nmode remove") || !strings.Contains(got, "#lane-ready\nmode append") ||
			strings.Contains(got, "order-8") || strings.Contains(got, "Yours") != (id == "owner") || !strings.Contains(got, r.Session().Token()) {
			t.Fatal("incorrect move, guest label or CSRF field")
		}
		output.Reset()
		if err := v.storeChanges(r, after, send, patch); err != nil || output.Len() != 0 {
			t.Fatal("unchanged board sent a patch")
		}
	}
}

func TestSharedWireDropsOnlyStalledViewer(t *testing.T) {
	slow, fast := make(chan batch, 1), make(chan batch, 1)
	b := &broadcast{clients: map[chan batch]struct{}{slow: {}, fast: {}}}
	slow <- batch{}
	if !b.flush([]views.WireMsg{{ID: 1, Subject: "pizza.first"}, {ID: 2, Subject: "pizza.second"}}) {
		t.Fatal("render failed")
	}
	<-slow
	if _, ok := <-slow; ok {
		t.Fatal("stalled viewer still subscribed")
	}
	data := (<-fast).wire.Data.(string)
	if !strings.HasPrefix(data, "selector #wire-rows\nmode prepend\n") || strings.Index(data, "pizza.second") < 0 || strings.Index(data, "pizza.first") <= strings.Index(data, "pizza.second") {
		t.Fatalf("bad wire batch: %s", data)
	}
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

// gate is a loader that blocks each call until the test releases it.
type gate struct {
	calls   atomic.Int32
	started chan struct{}
	release chan result
}

type result struct {
	v   int
	err error
}

func newGate() *gate { return &gate{started: make(chan struct{}, 16), release: make(chan result)} }

func (g *gate) load(ctx context.Context) (int, error) {
	g.calls.Add(1)
	g.started <- struct{}{}
	select {
	case r := <-g.release:
		return r.v, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func get(s *snapshot[int], ctx context.Context, g *gate) chan result {
	ch := make(chan result, 1)
	go func() {
		v, _, err := s.get(ctx, g.load)
		ch <- result{v, err}
	}()
	return ch
}

func expect(t *testing.T, ch chan result, want result) {
	t.Helper()
	select {
	case got := <-ch:
		if got.v != want.v || !errors.Is(got.err, want.err) {
			t.Fatalf("got %v, want %v", got, want)
		}
	case <-time.After(time.Second):
		t.Fatal("reader blocked")
	}
}

func TestSnapshotServesOldBoardWhileOneCallerLoads(t *testing.T) {
	c := &clock{t: time.Unix(0, 0)}
	s := &snapshot[int]{now: c.now}
	g := newGate()

	cold := []chan result{get(s, t.Context(), g), get(s, t.Context(), g), get(s, t.Context(), g)}
	<-g.started
	g.release <- result{v: 1}
	for _, ch := range cold {
		expect(t, ch, result{v: 1})
	}

	c.add(2 * time.Second)
	owner := get(s, t.Context(), g)
	<-g.started
	for range 8 {
		expect(t, get(s, t.Context(), g), result{v: 1})
	}
	s.invalidate()
	g.release <- result{v: 2}
	expect(t, owner, result{v: 2})
	// The invalidation arrived during the load, so the next read loads again.
	again := get(s, t.Context(), g)
	<-g.started
	g.release <- result{v: 3}
	expect(t, again, result{v: 3})

	c.add(staleFor + time.Second)
	waiter := get(s, t.Context(), g)
	<-g.started
	select {
	case r := <-waiter:
		t.Fatalf("expired board served: %v", r)
	case <-time.After(50 * time.Millisecond):
	}
	g.release <- result{v: 4}
	expect(t, waiter, result{v: 4})
	if n := g.calls.Load(); n != 4 {
		t.Fatalf("%d loads, want 4", n)
	}
}

func TestSnapshotSharesFailuresAndSurvivesCancelledCallers(t *testing.T) {
	c := &clock{t: time.Unix(0, 0)}
	s := &snapshot[int]{now: c.now}
	g := newGate()
	boom := errors.New("boom")

	ctx, cancel := context.WithCancel(t.Context())
	owner := get(s, ctx, g)
	<-g.started
	waiterCtx, cancelWaiter := context.WithCancel(t.Context())
	waiter := get(s, waiterCtx, g)
	other := get(s, t.Context(), g)
	cancelWaiter()
	expect(t, waiter, result{err: context.Canceled})
	cancel()
	expect(t, owner, result{err: context.Canceled})

	// The owner left, so a waiter loads again instead of failing.
	<-g.started
	g.release <- result{err: boom}
	expect(t, other, result{err: boom})
	for range 4 {
		expect(t, get(s, t.Context(), g), result{err: boom})
	}
	c.add(failBackoff)
	retry := get(s, t.Context(), g)
	<-g.started
	g.release <- result{v: 1}
	expect(t, retry, result{v: 1})
	if n := g.calls.Load(); n != 3 {
		t.Fatalf("%d loads, want 3", n)
	}

	c.add(2 * time.Second)
	failing := get(s, t.Context(), g)
	<-g.started
	g.release <- result{err: boom}
	expect(t, failing, result{v: 1})
}

func TestRefreshTargetsThePagesAnOrderChanges(t *testing.T) {
	u := update{changed: map[int64]string{42: models.Ready}}
	for _, page := range []string{"store", "stats", "run"} {
		v := viewer{page: page, orderID: 42}
		if !v.refresh(&u) {
			t.Errorf("missed %s", page)
		}
	}
	other := viewer{page: "run", orderID: 13}
	if other.refresh(&u) {
		t.Error("unrelated order caused refresh")
	}
	behind := viewer{page: "store", behind: true}
	if !behind.refresh(&update{}) {
		t.Error("viewer with an old board waits for the next order event")
	}
}

func TestSnapshotRechecksFreshnessAfterLoad(t *testing.T) {
	c := &clock{t: time.Unix(0, 0)}
	s := &snapshot[int]{now: c.now}
	_, current, err := s.get(t.Context(), func(context.Context) (int, error) {
		s.invalidate()
		return 1, nil
	})
	if err != nil || current {
		t.Fatalf("invalidated load should refresh on the next tick, current=%v err=%v", current, err)
	}
	c.add(staleFor - time.Second)
	boom := errors.New("load failed")
	_, _, err = s.get(t.Context(), func(context.Context) (int, error) {
		c.add(time.Second)
		return 0, boom
	})
	if !errors.Is(err, boom) {
		t.Fatal("served a board that expired during refresh")
	}
}
