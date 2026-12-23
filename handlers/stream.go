package handlers

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/a-h/templ"
	"github.com/nats-io/nuid"
	"go.laravel.com/cache"
	"go.laravel.com/db"
	"go.laravel.com/model"
	"go.laravel.com/web"
	"go.laravel.com/workflow"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

const (
	pollingPerSecond = 3
	rowsKept         = 80
)

// streams are the open streams by connection ID, so a page that closes
// can stop its stream even when a proxy keeps the connection open.
var streams sync.Map

type openStream struct {
	guest string
	stop  chan struct{}
}

// Leave stops the guest's stream with the connection ID. Pages send it
// when they close or navigate away.
func Leave(r *web.Request) *web.Response {
	form, err := r.Bind[struct {
		Conn string `json:"conn"`
	}]()
	if err != nil {
		return web.Fail(err)
	}
	conn := form.Conn
	if s, ok := streams.Load(conn); ok && s.(openStream).guest == pizza.GuestOf(r).ID {
		if _, ok := streams.LoadAndDelete(conn); ok {
			close(s.(openStream).stop)
		}
	}
	return web.NoContent()
}

type streamQuery struct {
	Page  string `json:"page"`
	Order int64  `json:"order"`
}

// Stream keeps the personalised parts of each page separate from the shared feed.
func Stream(r *web.Request) *web.Response {
	q, err := r.Query[streamQuery]()
	if err != nil {
		return web.Fail(err)
	}
	page, orderID := q.Page, q.Order
	switch {
	case page == "store", page == "stats":
		orderID = 0
	case page == "run" && orderID > 0:
	default:
		return web.Abort(http.StatusBadRequest)
	}
	nc, err := laravelnats.Connection(r)
	if err != nil {
		return web.Fail(err)
	}
	presence, err := pizza.PresenceBucket(r, nc)
	if err != nil {
		return web.Fail(err)
	}
	g := pizza.GuestOf(r)
	me := pizza.Presence{
		Conn: nuid.Next(), GuestID: g.ID, Name: g.Name, Page: page,
		Device: pizza.Device(r.UserAgent()), Since: time.Now(),
	}

	return web.EventStream{
		WithoutEndEvent: true,
		Stream: func(send func(web.Event) error) error {
			events, leave, err := join(nc, presence, func() *pizza.Rush {
				rush, _ := pizza.CurrentRush(r)
				return rush
			})
			if err != nil {
				return err
			}
			defer leave()
			stop := make(chan struct{})
			streams.Store(me.Conn, openStream{guest: g.ID, stop: stop})
			defer streams.Delete(me.Conn)
			if err := pizza.Announce(r, presence, me); err != nil {
				return err
			}
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_ = presence.Delete(ctx, me.Conn)
			}()
			patch := func(c templ.Component) error {
				html, err := views.Fragment(r, c)
				if err != nil {
					return err
				}
				return send(patchEvent(html, "", ""))
			}
			if err := send(buildSignal); err != nil {
				return err
			}
			if err := patch(views.WireStatus(true)); err != nil {
				return err
			}
			if err := patch(views.StreamConn(me.Conn)); err != nil {
				return err
			}
			beat := time.NewTicker(pizza.PresenceBeat)
			defer beat.Stop()
			// Join first so a rejection during the initial read also reaches the feed.
			checkOrder := func() error {
				full, _, err := cache.Pull[bool](r, pizza.RejectionPrefix+g.ID)
				if err != nil || !full {
					return err
				}
				return patch(views.Flash("The kitchen filled up before we could place your order. Please try again."))
			}
			if err := checkOrder(); err != nil {
				return err
			}
			v := viewer{page: page, orderID: orderID, guestID: g.ID}
			if page != "stats" {
				if err := v.write(r, batch{tick: &update{}}, send, patch); err != nil {
					return err
				}
			}
			for {
				select {
				case <-r.Done():
					return nil
				case <-stop:
					return nil
				case <-beat.C:
					if err := pizza.Announce(r, presence, me); err != nil {
						return err
					}
				case event, ok := <-events:
					if !ok {
						return errFeedClosed
					}
					if event.tick != nil && event.tick.rejected[g.ID] {
						if err := checkOrder(); err != nil {
							return err
						}
					}
					if err := v.write(r, event, send, patch); err != nil {
						return err
					}
				}
			}
		},
	}.Response()
}

type viewer struct {
	page      string
	orderID   int64
	guestID   string
	last      time.Time
	cars      web.Event
	rush      web.Event
	services  web.Event
	store     storeState
	online    bool
	run       workflow.RunID
	status    workflow.Status
	steps     []workflow.StepInfo
	receipt   bool
	delivered bool
	rating    int64
	// behind is true when the viewer last got a board that a newer order
	// event had already replaced.
	behind bool
}

func (v *viewer) write(r *web.Request, event batch, send func(web.Event) error, patch func(templ.Component) error) error {
	u := event.tick
	if u == nil {
		if err := send(event.wire); err != nil {
			return err
		}
		// The DOM keeps rows across navigation, even on a brand new stream.
		return send(trimRows)
	}
	if u.rate.Name != "" {
		if err := send(u.rate); err != nil {
			return err
		}
	}
	if u.rush.Name != "" && u.rush.Data != v.rush.Data {
		if err := send(u.rush); err != nil {
			return err
		}
		v.rush = u.rush
	}
	if u.cars.Name != "" && u.cars.Data != v.cars.Data {
		if err := send(u.cars); err != nil {
			return err
		}
		v.cars = u.cars
	}
	if v.page == "stats" && u.online != nil {
		render := u.online
		if v.online {
			render = u.changes
		}
		p, err := render()
		if err != nil {
			return err
		}
		for _, e := range p.events {
			if err := send(e); err != nil {
				return err
			}
		}
		v.online = true
		if rows := p.rows[v.guestID]; len(rows) > 0 {
			if err := send(patchEvent(`<span class="you-badge">you</span>`, strings.Join(rows, ","), "append")); err != nil {
				return err
			}
		}
	}
	if time.Since(v.last) < 5*time.Second && !v.refresh(u) {
		return nil
	}
	v.last = time.Now()
	switch v.page {
	case "store":
		b, current, err := boards.get(r, loadBoard)
		if err != nil {
			return err
		}
		v.behind = !current
		return v.storeChanges(r, b, send, patch)
	case "stats":
		b, current, err := boards.get(r, loadBoard)
		if err != nil {
			return err
		}
		v.behind = !current
		if err := patch(b.Stats()); err != nil {
			return err
		}
		found, _, err := services.get(r, loadServices)
		if err != nil || found.Data == v.services.Data {
			return err
		}
		v.services = found
		return send(found)
	case "run":
		order, err := model.Find[models.Order](r, v.orderID)
		if db.IsNotFound(err) {
			// A deploy wipes the orders. The wire still works, and an ended
			// stream would make the page reconnect forever.
			v.page = ""
			return nil
		}
		if err != nil {
			return err
		}
		run, found, err := runOf(r, order)
		if err != nil {
			return err
		}
		receipt, delivered := order.ReceiptAt != nil, order.Status == models.Delivered
		orderChanged := v.receipt != receipt || v.delivered != delivered || v.rating != order.Rating
		v.receipt, v.delivered, v.rating = receipt, delivered, order.Rating
		if !found || v.run != run.ID || len(run.Steps) < len(v.steps) {
			v.run, v.status, v.steps = run.ID, run.Status, run.Steps
			return patch(views.RunLive(order, run, found))
		}
		// A paragraph and table rows need separate HTML parsing contexts.
		if v.status != run.Status {
			if err := patch(views.RunStatus(run)); err != nil {
				return err
			}
		}
		var changed, added []templ.Component
		for i, step := range run.Steps {
			if i >= len(v.steps) {
				added = append(added, views.RunStep(i, step))
			} else if step != v.steps[i] {
				changed = append(changed, views.RunStep(i, step))
			}
		}
		if orderChanged || v.status != run.Status || len(added) > 0 || len(changed) > 0 {
			if err := patch(views.MessagePath(order, run, found)); err != nil {
				return err
			}
		}
		v.status, v.steps = run.Status, run.Steps
		if len(changed) > 0 {
			if err := patch(templ.Join(changed...)); err != nil {
				return err
			}
		}
		if len(added) > 0 {
			html, err := views.Fragment(r, templ.Join(added...))
			if err != nil {
				return err
			}
			return send(patchEvent(html, "#run-steps", "append"))
		}
	}
	return nil
}

// Reconcile missed events, receipts and delayed counter writes
// every five seconds. Between reconciliations, refresh only affected pages,
// and pages that got an old board while a newer one loaded.
func (v *viewer) refresh(u *update) bool {
	switch v.page {
	case "stats", "store":
		return len(u.changed) > 0 || v.behind
	case "run":
		_, ok := u.changed[v.orderID]
		return ok
	}
	return false
}

// A deploy replaces the server and its NATS data, so the old build can't
// announce the new one. Each stream names its build instead, and a page from
// another build shows the update banner when its stream reconnects.
var buildSignal = web.Event{Name: "datastar-patch-signals", Data: `signals {"build":"` + views.Build() + `"}`}

// patchEvent is a Datastar patch-elements event. Each line of the HTML
// goes on its own elements data line.
func patchEvent(html, selector, mode string) web.Event {
	var data strings.Builder
	data.Grow(len(html) + len(selector) + len(mode) + 32)
	if selector != "" {
		data.WriteString("selector " + selector + "\n")
	}
	if mode != "" {
		data.WriteString("mode " + mode + "\n")
	}
	if html != "" {
		for line := range strings.SplitSeq(html, "\n") {
			data.WriteString("elements ")
			data.WriteString(line)
			data.WriteByte('\n')
		}
	}
	return web.Event{Name: "datastar-patch-elements", Data: strings.TrimSuffix(data.String(), "\n")}
}
