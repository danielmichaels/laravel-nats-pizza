package handlers

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/a-h/templ"
	"github.com/nats-io/nuid"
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
	conn := r.FormValue("conn")
	if s, ok := streams.Load(conn); ok && s.(openStream).guest == pizza.GuestOf(r).ID {
		if _, ok := streams.LoadAndDelete(conn); ok {
			close(s.(openStream).stop)
		}
	}
	return web.NoContent()
}

// Stream keeps the personalised parts of each page separate from the shared feed.
func Stream(r *web.Request) *web.Response {
	q := r.URL.Query()
	page := q.Get("page")
	var orderID int64
	switch page {
	case "board", "stats", "order", "drive", "kitchen":
	case "run":
		id, err := strconv.ParseInt(q.Get("order"), 10, 64)
		if err != nil || id <= 0 {
			return web.Abort(http.StatusBadRequest)
		}
		orderID = id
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
			v := viewer{page: page, orderID: orderID, guest: g}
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
	guest   *pizza.Guest
	last    time.Time
	cars    web.Event
	orders  []models.Order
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
	if err := send(u.rate); err != nil {
		return err
	}
	if v.page == "board" && u.cars.Name != "" && u.cars.Data != v.cars.Data {
		if err := send(u.cars); err != nil {
			return err
		}
		v.cars = u.cars
	}
	if time.Since(v.last) < 5*time.Second && !v.refresh(r, u) {
		return nil
	}
	v.last = time.Now()
	switch v.page {
	case "board":
		e, err := u.board.render(r)
		if err != nil {
			return err
		}
		return send(e)
	case "stats":
		b, err := board(r)
		if err != nil {
			return err
		}
		return patch(views.StatsLive(b, u.online))
	case "order":
		orders, err := guestOrders(r, v.guest)
		if err != nil {
			return err
		}
		v.orders = orders
		return patch(views.CustomerLive(orders))
	case "kitchen":
		tickets, err := kitchenOrders(r)
		if err != nil {
			return err
		}
		return patch(views.KitchenLive(tickets))
	case "drive":
		tickets, err := driveOrders(r)
		if err != nil {
			return err
		}
		return patch(views.DriveLive(tickets))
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
// every five seconds. Between reconciliations, refresh only affected pages.
func (v *viewer) refresh(ctx context.Context, u *update) bool {
	switch v.page {
	case "stats":
		return u.presenceChanged || len(u.changed) > 0
	case "board":
		return len(u.changed) > 0
	case "run":
		_, ok := u.changed[v.orderID]
		return ok
	case "order":
		for _, o := range v.orders {
			if _, ok := u.changed[o.ID]; ok {
				return true
			}
		}
		// A placement carries no guest ID on the wire. Resolve ownership from
		// the shared kitchen snapshot instead of querying every guest's history.
		for _, status := range u.changed {
			if status != models.Waiting {
				continue
			}
			tickets, err := kitchenOrders(ctx)
			if err != nil {
				return true
			}
			for _, ticket := range tickets {
				if ticket.GuestID == v.guest.ID && u.changed[ticket.ID] == models.Waiting {
					return true
				}
			}
			return false
		}
	case "kitchen", "drive":
		for _, status := range u.changed {
			if status == models.Ready || (v.page == "kitchen" && (status == models.Waiting || status == models.Baking)) ||
				(v.page == "drive" && (status == models.Delivering || status == models.Delivered)) {
				return true
			}
		}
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
