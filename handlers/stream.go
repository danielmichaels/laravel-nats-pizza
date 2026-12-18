package handlers

import (
	"context"
	"errors"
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
			events, leave, err := join(nc, presence)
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
			v := viewer{page: page, orderID: orderID}
			if page != "stats" {
				if err := v.write(r, batch{tick: &update{}}, send, patch); err != nil {
					if errors.Is(err, errOrderGone) {
						return nil
					}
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
						if errors.Is(err, errOrderGone) {
							return nil
						}
						return err
					}
				}
			}
		},
	}.Response()
}

type viewer struct {
	page    string
	orderID int64
	last    time.Time
	cars    web.Event
	// behind is true when the viewer last got a board that a newer order
	// event had already replaced.
	behind bool
}

var errOrderGone = errors.New("order no longer exists")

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
	if u.cars.Name != "" && u.cars.Data != v.cars.Data {
		if err := send(u.cars); err != nil {
			return err
		}
		v.cars = u.cars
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
		return patch(views.StoreLive(b))
	case "stats":
		b, current, err := boards.get(r, loadBoard)
		if err != nil {
			return err
		}
		v.behind = !current
		return patch(views.StatsLive(b, u.online))
	case "run":
		order, err := model.Find[models.Order](r, v.orderID)
		if db.IsNotFound(err) {
			return errOrderGone
		}
		if err != nil {
			return err
		}
		run, found, err := runOf(r, order)
		if err != nil {
			return err
		}
		return patch(views.RunLive(order, run, found))
	}
	return nil
}

// Reconcile missed events, receipts, countdowns and delayed counter writes
// every five seconds. Between reconciliations, refresh only affected pages,
// and pages that got an old board while a newer one loaded.
func (v *viewer) refresh(u *update) bool {
	switch v.page {
	case "stats":
		return u.presenceChanged || len(u.changed) > 0 || v.behind
	case "store":
		return len(u.changed) > 0 || v.behind
	case "run":
		_, ok := u.changed[v.orderID]
		return ok
	}
	return false
}

// patchEvent is a Datastar patch-elements event. Each line of the HTML
// goes on its own elements data line.
func patchEvent(html, selector, mode string) web.Event {
	var lines []string
	if selector != "" {
		lines = append(lines, "selector "+selector)
	}
	if mode != "" {
		lines = append(lines, "mode "+mode)
	}
	if html != "" {
		for _, line := range strings.Split(html, "\n") {
			lines = append(lines, "elements "+line)
		}
	}
	return web.Event{Name: "datastar-patch-elements", Data: strings.Join(lines, "\n")}
}
