package live

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/a-h/templ"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

// The demo observes all NATS traffic once, regardless of how many tabs
// have the wire open. Only immutable batches cross into request goroutines.
var feed struct {
	sync.Mutex
	current *broadcast
}

type broadcast struct {
	clients map[chan batch]struct{}
	cancel  context.CancelFunc
	evicted int
}

type batch struct {
	wire web.Event
	tick *update
}

type update struct {
	rate, cars, rush web.Event
	online           func() (presencePatch, error)
	changes          func() (presencePatch, error)
	changed          map[int64]string
	rejected         map[string]bool
	// bought is the upgrade that a guest just bought.
	bought *pizza.Purchase
	// paid is the last tip that each guest just got, by guest ID.
	paid map[string]pizza.TipsEarned
}

type presencePatch struct {
	events []web.Event
	rows   map[string][]string
}

func renderPresence(old, list []pizza.Presence) (presencePatch, error) {
	p := presencePatch{rows: make(map[string][]string)}
	mark := func(start, end int) {
		for i := start; i < end; i++ {
			id := list[i].GuestID
			selector := fmt.Sprintf("#online tbody tr:nth-child(%d) td:first-child", i+1)
			p.rows[id] = append(p.rows[id], selector)
		}
	}
	if old == nil {
		mark(0, len(list))
		table, err := publicPatch(views.Online(list))
		p.events = []web.Event{table}
		return p, err
	}
	keys := func(rows []pizza.Presence) []string {
		ids := make([]string, len(rows))
		for i, row := range rows {
			ids[i] = row.Conn
		}
		return ids
	}
	events, err := rowChanges("#online-rows", "tr", keys(old), keys(list), func(start, end int) (string, error) {
		mark(start, end)
		var html strings.Builder
		err := views.OnlineRows(list[start:end]).Render(context.Background(), &html)
		return html.String(), err
	})
	if err != nil {
		return presencePatch{}, err
	}
	p.events = events
	if len(old) != len(list) {
		count, err := publicPatch(views.OnlineCount(len(list)))
		if err != nil {
			return presencePatch{}, err
		}
		p.events = append(p.events, count)
	}
	return p, nil
}

// join adds a viewer to the shared feed. A new feed asks current for the
// rush that is on, because it missed the cache write that started it.
func join(nc *nats.Conn, kv jetstream.KeyValue, current func() *pizza.Rush) (chan batch, func(), error) {
	feed.Lock()
	defer feed.Unlock()
	b := feed.current
	if b == nil {
		msgs := make(chan *nats.Msg, 4096)
		sub, err := nc.ChanSubscribe(">", msgs)
		if err != nil {
			return nil, nil, err
		}
		// The watch outlives the first request, but stops with the last viewer.
		ctx, cancel := context.WithCancel(context.Background())
		watcher, err := kv.WatchAll(ctx)
		if err != nil {
			cancel()
			sub.Unsubscribe()
			return nil, nil, err
		}
		rush := current()
		b = &broadcast{clients: make(map[chan batch]struct{}), cancel: cancel}
		feed.current = b
		boards.invalidate()
		slog.Info("live feed started")
		go func() {
			defer slog.Info("live feed stopped")
			defer sub.Unsubscribe()
			defer watcher.Stop()
			defer b.shutdown()
			b.run(ctx, sub, msgs, watcher.Updates(), rush)
		}()
	}
	ch := make(chan batch, 8)
	b.clients[ch] = struct{}{}
	return ch, func() {
		feed.Lock()
		defer feed.Unlock()
		delete(b.clients, ch)
		if len(b.clients) == 0 && feed.current == b {
			feed.current = nil
			b.cancel()
		}
	}, nil
}

func (b *broadcast) shutdown() {
	feed.Lock()
	defer feed.Unlock()
	if feed.current == b {
		feed.current = nil
	}
	b.cancel()
	for ch := range b.clients {
		close(ch)
		delete(b.clients, ch)
	}
}

func (b *broadcast) send(v batch) {
	feed.Lock()
	defer feed.Unlock()
	for ch := range b.clients {
		select {
		case ch <- v:
		default:
			// A stalled viewer can reconnect and get a fresh snapshot.
			close(ch)
			delete(b.clients, ch)
			b.evicted++
		}
	}
	if len(b.clients) == 0 && feed.current == b {
		feed.current = nil
		b.cancel()
	}
}

var errFeedClosed = errors.New("live feed interrupted")

// IDs survive navigation because the browser retains the wire across pages.
var rowIDs atomic.Int64

func (b *broadcast) run(ctx context.Context, sub *nats.Subscription, msgs <-chan *nats.Msg, updates <-chan jetstream.KeyValueEntry, rush *pizza.Rush) {
	flush := time.NewTicker(200 * time.Millisecond)
	defer flush.Stop()
	second := time.NewTicker(time.Second)
	defer second.Stop()
	report := time.NewTicker(time.Minute)
	defer report.Stop()
	online := pizza.Online{}
	var previous []pizza.Presence
	presenceDirty := true
	cars := map[int64]views.Car{}
	seen := map[int64]time.Time{}
	var carPatch, rushPatch web.Event
	mapDirty, rushDirty := false, true
	changed := make(map[int64]string)
	var rejected map[string]bool
	var bought *pizza.Purchase
	paid := make(map[string]pizza.TipsEarned)
	count := 0
	var ticks int64
	var wire wireFeed
	var rows []views.WireMsg
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-updates:
			if !ok {
				return
			}
			if online.Apply(e) {
				presenceDirty = true
			}
		case m, ok := <-msgs:
			if !ok {
				return
			}
			count++
			if isRushWrite(m.Subject) {
				var r pizza.Rush
				if json.Unmarshal(m.Data, &r) == nil {
					rush, rushDirty = &r, true
				}
			}
			if strings.HasPrefix(m.Subject, "$KV.") && len(m.Data) > 0 {
				if _, guest, ok := strings.Cut(m.Subject, "."+pizza.RejectionPrefix); ok {
					if rejected == nil {
						rejected = make(map[string]bool)
					}
					rejected[guest] = true
				}
			}
			switch m.Subject {
			case pizza.SubjectChanged:
				var e pizza.OrderChanged
				if json.Unmarshal(m.Data, &e) == nil {
					changed[e.OrderID] = e.Status
					if e.Status == models.Delivered {
						delete(cars, e.OrderID)
						delete(seen, e.OrderID)
						mapDirty = true
					}
				}
			case pizza.SubjectSpent:
				var p pizza.Purchase
				if json.Unmarshal(m.Data, &p) == nil {
					bought = &p
				}
			case pizza.SubjectPaid:
				var e pizza.TipsEarned
				if json.Unmarshal(m.Data, &e) == nil {
					for _, t := range e.Tips {
						paid[t.GuestID] = e
					}
				}
			case pizza.SubjectLocation:
				var l pizza.Location
				if json.Unmarshal(m.Data, &l) == nil && l.House >= 0 {
					cars[l.OrderID] = views.Car{OrderID: l.OrderID, Driver: l.Driver, X: l.X, Y: l.Y, House: l.House}
					seen[l.OrderID] = time.Now()
					mapDirty = true
				}
			}
			if row, ok := wire.take(m); ok {
				row.ID = rowIDs.Add(1)
				rows = append(rows, row)
				if len(rows) == rowsKept {
					if !b.flush(rows) {
						return
					}
					rows = rows[:0]
				}
			}
		case <-flush.C:
			if len(rows) > 0 {
				if !b.flush(rows) {
					return
				}
				rows = rows[:0]
			}
			if len(changed) > 0 || bought != nil || len(paid) > 0 {
				boards.invalidate()
				b.send(batch{tick: &update{cars: carPatch, changed: changed, bought: bought, paid: paid}})
				changed, bought, paid = make(map[int64]string), nil, make(map[string]pizza.TipsEarned)
			}
		case <-second.C:
			ticks++
			rate, err := publicPatch(views.WireRate(count, ticks))
			if err != nil {
				return
			}
			count = 0
			wire.reset()
			if online.Prune() {
				presenceDirty = true
			}
			for id, t := range seen {
				if time.Since(t) > 3*time.Second {
					delete(cars, id)
					delete(seen, id)
					mapDirty = true
				}
			}
			if rush != nil && !time.Now().Before(rush.Until) {
				rush, rushDirty = nil, true
			}
			if rushDirty {
				rushPatch, err = publicPatch(views.RushBanner(rush))
				if err != nil {
					return
				}
				rushDirty = false
			}
			if mapDirty {
				positions := make([]views.Car, 0, len(cars))
				for _, c := range cars {
					positions = append(positions, c)
				}
				slices.SortFunc(positions, func(a, b views.Car) int { return cmp.Compare(a.OrderID, b.OrderID) })
				carPatch, err = publicPatch(views.Map(positions))
				if err != nil {
					return
				}
				mapDirty = false
			}
			u := &update{rate: rate, cars: carPatch, rush: rushPatch, rejected: rejected}
			if presenceDirty {
				old, list := previous, online.List()
				u.online = sync.OnceValues(func() (presencePatch, error) { return renderPresence(nil, list) })
				u.changes = sync.OnceValues(func() (presencePatch, error) { return renderPresence(old, list) })
				previous = list
			}
			b.send(batch{tick: u})
			rejected = nil
			presenceDirty = false
		case <-report.C:
			b.report(sub)
		}
	}
}

// report logs counts that explain lost streams and slow pages, without
// payloads or guest IDs.
func (b *broadcast) report(sub *nats.Subscription) {
	feed.Lock()
	viewers, evicted := len(b.clients), b.evicted
	b.evicted = 0
	feed.Unlock()
	dropped, _ := sub.Dropped()
	loads, slowest := boards.stats()
	slog.Info("live feed", "viewers", viewers, "evicted", evicted, "nats_dropped", dropped,
		"board_loads", loads, "board_load_max_ms", slowest.Milliseconds())
}

func (b *broadcast) flush(rows []views.WireMsg) bool {
	var html strings.Builder
	// Prepending a batch should put the newest row first.
	for _, row := range slices.Backward(rows) {
		if err := views.WireRow(row).Render(context.Background(), &html); err != nil {
			return false
		}
	}
	b.send(batch{wire: patchEvent(html.String(), "#wire-rows", "prepend")})
	return true
}

var trimRows = patchEvent("", fmt.Sprintf("#wire-rows > .row:nth-child(n+%d)", rowsKept+1), "remove")

// Only components independent of the visitor may be shared.
func publicPatch(c templ.Component) (web.Event, error) {
	var html strings.Builder
	if err := c.Render(context.Background(), &html); err != nil {
		return web.Event{}, err
	}
	return patchEvent(html.String(), "", ""), nil
}
