package pizza

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/event"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/models"
)

const (
	// BaseTip is what the cook and the driver each get for a delivered order.
	BaseTip = 1_00
	// SpeedTip is added for a claim at once, and shrinks to nothing over
	// SpeedTipFor.
	SpeedTip    = 2_00
	SpeedTipFor = 30 * time.Second
	// LeadersShown is how many guests the leaderboard lists.
	LeadersShown = 10
)

// Worker is who claimed a ticket or a drive. The workflow keeps it until the
// order arrives. GuestID is empty for a worker who gets no tips: a bot, the
// hired van driver, or a guest who works on their own order.
type Worker struct {
	Name     string `json:"name"`
	GuestID  string `json:"guest_id,omitempty"`
	TipCents int64  `json:"tip_cents,omitempty"`
	// Rush doubles the rating tip too, even when the rush ends first.
	Rush bool `json:"rush,omitempty"`
}

// TippedWorker sets the guest's tip when they claim the order, so a slow
// delivery doesn't cost them.
func TippedWorker(ctx context.Context, g *Guest, o models.Order) (Worker, error) {
	w := Worker{Name: g.Name}
	if g.ID == o.GuestID {
		return w, nil
	}
	rush, err := CurrentRush(ctx)
	if err != nil {
		return w, err
	}
	w.GuestID, w.Rush = g.ID, rush != nil
	left := min(max(SpeedTipFor-date.Now(ctx).Sub(o.UpdatedAt), 0), SpeedTipFor)
	w.TipCents = w.doubled(BaseTip + SpeedTip*int64(left)/int64(SpeedTipFor))
	return w, nil
}

func (w Worker) doubled(cents int64) int64 {
	if w.Rush {
		return 2 * cents
	}
	return cents
}

// Note tells the guest what their claim earns.
func (w Worker) Note() string {
	switch {
	case w.GuestID == "":
		return "Your own order pays no tip."
	case w.Rush:
		return "You get a " + amount(w.TipCents) + " rush tip when it arrives."
	}
	return "You get a " + amount(w.TipCents) + " tip when it arrives."
}

func ratingTip(stars int64) int64 { return max(stars-3, 0) * 1_00 }

func amount(cents int64) string { return fmt.Sprintf("$%d.%02d", cents/100, cents%100) }

// crew are the two workers on an order.
type crew struct{ cook, driver Worker }

func (c crew) tips(cents func(Worker) int64) []Tip {
	var tips []Tip
	for _, by := range []struct {
		job string
		Worker
	}{{"cook", c.cook}, {"driver", c.driver}} {
		if n := cents(by.Worker); by.GuestID != "" && n > 0 {
			tips = append(tips, Tip{Job: by.job, GuestID: by.GuestID, Name: by.Name, Cents: n})
		}
	}
	return tips
}

func (c crew) forDelivery() []Tip {
	return c.tips(func(w Worker) int64 { return w.TipCents })
}

func (c crew) forRating(stars int64) []Tip {
	return c.tips(func(w Worker) int64 { return w.doubled(ratingTip(stars)) })
}

// earn stores the tips' event in the caller's transaction. An order that
// only bots worked on earns nothing, so it sends nothing.
func earn(ctx context.Context, orderID int64, reason string, tips []Tip) error {
	if len(tips) == 0 {
		return nil
	}
	return event.Dispatch(ctx, TipsEarned{OrderID: orderID, For: reason, Tips: tips})
}

// payTips saves each tip once. JetStream can deliver the event twice, and
// the table's unique index on the order, the job and the reason skips a tip
// that is already there. Then every open page hears that the scores changed.
func payTips(ctx context.Context, e TipsEarned) error {
	rows := make([]db.Values, len(e.Tips))
	for i, t := range e.Tips {
		rows[i] = db.Values{
			"order_id": e.OrderID, "job": t.Job, "reason": e.For,
			"guest_id": t.GuestID, "guest_name": t.Name, "cents": t.Cents,
		}
	}
	added, err := db.Table("tips").InsertOrIgnore(ctx, rows...)
	if err != nil || added == 0 {
		return err
	}
	return laravelnats.Publish(ctx, SubjectPaid, e)
}

// Score is a guest's tips today. GuestID is private, so never show it.
type Score struct {
	GuestID string
	Name    string
	Cents   int64
}

// Scores are all guests with tips, highest first. On a tie, the guest who
// earned a tip first leads. Guests with the same generated name get a number
// in that order too, so a number never moves to someone else.
func Scores(ctx context.Context) ([]Score, error) {
	scores, err := db.Table("tips").Select("guest_id").
		SelectRaw("max(guest_name) as name").SelectRaw("sum(cents) as cents").
		GroupBy("guest_id").OrderByRaw("min(id)").Get[Score](ctx)
	if err != nil {
		return nil, err
	}
	same := make(map[string]int)
	for i, s := range scores {
		same[s.Name]++
		if n := same[s.Name]; n > 1 {
			scores[i].Name = fmt.Sprintf("%s #%d", s.Name, n)
		}
	}
	slices.SortStableFunc(scores, func(a, b Score) int { return cmp.Compare(b.Cents, a.Cents) })
	return scores, nil
}

// TipsOf is the guest's total today.
func TipsOf(ctx context.Context, guestID string) (int64, error) {
	return db.Table("tips").WhereEq("guest_id", guestID).Sum[int64](ctx, "cents")
}

// Note tells the guest what they just earned.
func (e TipsEarned) Note(guestID string) string {
	var cents int64
	for _, t := range e.Tips {
		if t.GuestID == guestID {
			cents += t.Cents
		}
	}
	if e.For == TipsForRating {
		return fmt.Sprintf("Order #%d got a good rating. You earned another %s.", e.OrderID, amount(cents))
	}
	return fmt.Sprintf("Order #%d arrived. You earned %s in tips.", e.OrderID, amount(cents))
}
