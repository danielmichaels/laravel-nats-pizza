package live

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/a-h/templ"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

// Keys include the sort field, so retained rows stay in the same relative order.
// Remove against the old positions, then insert left to right against the new ones.
func rowChanges[K comparable](parent, tag string, old, next []K, render func(int, int) (string, error)) ([]web.Event, error) {
	if slices.Equal(old, next) {
		return nil, nil
	}
	positions := make(map[K]int, len(old))
	for i, k := range old {
		positions[k] = i
	}
	keep := make([]bool, len(old))
	for _, k := range next {
		if i, ok := positions[k]; ok {
			keep[i] = true
		}
	}
	selector := func(i int) string { return fmt.Sprintf("%s > %s:nth-of-type(%d)", parent, tag, i+1) }
	var remove []string
	for i, retained := range keep {
		if !retained {
			remove = append(remove, selector(i))
		}
	}
	var events []web.Event
	if len(remove) > 0 {
		events = append(events, patchEvent("", strings.Join(remove, ","), "remove"))
	}
	for i := 0; i < len(next); {
		if _, ok := positions[next[i]]; ok {
			i++
			continue
		}
		start := i
		for i < len(next) {
			if _, ok := positions[next[i]]; ok {
				break
			}
			i++
		}
		html, err := render(start, i)
		if err != nil {
			return nil, err
		}
		if i == len(next) {
			events = append(events, patchEvent(html, parent, "append"))
		} else {
			events = append(events, patchEvent(html, selector(start), "before"))
		}
	}
	return events, nil
}

type card struct {
	id       int64
	updated  time.Time
	rating   int64
	rateable bool
}

type storeState struct {
	lanes  [][]card
	totals storeTotals
	till   string
	scores []pizza.Score
}

type storeTotals struct {
	open      int
	delivered int64
	average   time.Duration
}

func (v *viewer) storeChanges(r *web.Request, b views.Board, send func(web.Event) error, patch func(templ.Component) error) error {
	lanes := b.ForGuest(v.guestID)
	old := v.store
	next := storeState{lanes: make([][]card, len(lanes)), totals: storeTotals{b.Open, b.Delivered, b.Average}, till: b.TillKey(), scores: b.Scores}
	var morph []templ.Component
	if old.totals != next.totals {
		morph = append(morph, b.Totals())
	}
	if old.till != next.till {
		morph = append(morph, views.TillPanel(b))
	}
	if !slices.Equal(old.scores, next.scores) {
		morph = append(morph, views.Leaderboard(b.Scores))
	}
	for i, lane := range lanes {
		keys := make([]card, len(lane.Orders))
		for j, o := range lane.Orders {
			keys[j] = card{o.ID, o.UpdatedAt, o.Rating, o.GuestID == v.guestID && views.Rateable(o)}
		}
		next.lanes[i] = keys
		if old.lanes == nil {
			continue
		}
		if slices.EqualFunc(old.lanes[i], keys, func(a, b card) bool { return a.id == b.id }) {
			for j, key := range keys {
				if old.lanes[i][j] != key {
					morph = append(morph, views.LineOrders(b, lane.Orders[j:j+1], v.guestID))
				}
			}
			continue
		}
		if lane.Stage != models.Delivered && len(old.lanes[i]) != len(keys) {
			morph = append(morph, views.LaneTitle(lane))
		}
		events, err := rowChanges("#lane-"+lane.Stage, "article", old.lanes[i], keys, func(start, end int) (string, error) {
			return views.Fragment(r, views.LineOrders(b, lane.Orders[start:end], v.guestID))
		})
		if err != nil {
			return err
		}
		for _, e := range events {
			if err := send(e); err != nil {
				return err
			}
		}
	}
	v.store = next
	if old.lanes == nil {
		return patch(views.StoreLive(b))
	}
	if len(morph) > 0 {
		return patch(templ.Join(morph...))
	}
	return nil
}
