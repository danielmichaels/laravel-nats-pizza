package pizza

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/event"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/workflow"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/models"
)

// MaxOpen is how many orders the store takes at once.
const MaxOpen = 50

var ErrFull = errors.New("the store is full")

// The map is 320 by 200. Streets run along StreetsX and StreetsY, and the
// store is on the corner where the middle streets cross. Each house is on
// a block, and its door is on the street next to it.
var (
	StreetsX = []float64{20, 90, 160, 230, 300}
	StreetsY = []float64{20, 100, 180}
	Store    = [2]float64{160, 100}
	Houses   = []House{
		{Lot: [2]float64{50, 34}, Door: [2]float64{50, 20}},
		{Lot: [2]float64{128, 34}, Door: [2]float64{128, 20}},
		{Lot: [2]float64{200, 34}, Door: [2]float64{200, 20}},
		{Lot: [2]float64{265, 86}, Door: [2]float64{265, 100}},
		{Lot: [2]float64{34, 62}, Door: [2]float64{20, 62}},
		{Lot: [2]float64{60, 114}, Door: [2]float64{60, 100}},
		{Lot: [2]float64{130, 86}, Door: [2]float64{130, 100}},
		{Lot: [2]float64{262, 114}, Door: [2]float64{262, 100}},
		{Lot: [2]float64{186, 166}, Door: [2]float64{186, 180}},
		{Lot: [2]float64{116, 166}, Door: [2]float64{116, 180}},
		{Lot: [2]float64{286, 150}, Door: [2]float64{300, 150}},
		{Lot: [2]float64{55, 166}, Door: [2]float64{55, 180}},
	}
)

type House struct {
	Lot, Door [2]float64
}

// Route is the drive from the store to the house's door along the
// streets: along the store's street that crosses the door's street, then
// along the door's street.
func Route(house int) [][2]float64 {
	door := Houses[house%len(Houses)].Door
	turn := [2]float64{door[0], Store[1]}
	if slices.Contains(StreetsY, door[1]) {
		turn = [2]float64{Store[0], door[1]}
	}
	return [][2]float64{Store, turn, door}
}

// Along is the point a fraction f of the way along the route.
func Along(route [][2]float64, f float64) [2]float64 {
	total := 0.0
	for i := 1; i < len(route); i++ {
		total += math.Hypot(route[i][0]-route[i-1][0], route[i][1]-route[i-1][1])
	}
	left := total * min(max(f, 0), 1)
	for i := 1; i < len(route); i++ {
		a, b := route[i-1], route[i]
		n := math.Hypot(b[0]-a[0], b[1]-a[1])
		if left <= n && n > 0 {
			return [2]float64{a[0] + (b[0]-a[0])*left/n, a[1] + (b[1]-a[1])*left/n}
		}
		left -= n
	}
	return route[len(route)-1]
}

func OpenOrders() *model.Builder[models.Order] {
	return model.Query[models.Order]().WhereIn("status", []string{models.Waiting, models.Baking, models.Ready, models.Delivering})
}

func Open(ctx context.Context) (int, error) {
	return OpenOrders().Count(ctx)
}

// Place asks the pricing service for a quote, then saves the order, its
// messages, and its workflow run in one transaction.
func Place(ctx context.Context, g *Guest, p Pizza) (models.Order, error) {
	return place(ctx, g, p, nil)
}

func place(ctx context.Context, g *Guest, p Pizza, formID *string) (models.Order, error) {
	house := rand.IntN(len(Houses))
	quote, err := quoteFor(ctx, p, house)
	if ctx.Err() != nil {
		return models.Order{}, ctx.Err()
	}
	if err != nil {
		slog.WarnContext(ctx, "no price quote, using the menu price", "error", err)
		quote = Quote{Pizza: p.Cents, Delivery: DeliveryFee(house)}
		quote.Cents = quote.Pizza + quote.Delivery
	}
	order := models.Order{
		FormID: formID, GuestID: g.ID, GuestName: g.Name, Pizza: p.Slug, PizzaName: p.Name,
		Cents: quote.Cents, PizzaCents: quote.Pizza, SurchargeCents: quote.Surcharge, DeliveryCents: quote.Delivery,
		Status: models.Waiting, House: int64(house),
	}
	err = db.Transaction(ctx, func(ctx context.Context) error {
		// Laravel starts SQLite transactions with BEGIN IMMEDIATE, serialising admissions.
		// On Postgres or MySQL, two orders could both see the last place, so take a lock.
		open, err := Open(ctx)
		if err != nil {
			return err
		}
		if open >= MaxOpen {
			if formID != nil {
				placed, err := model.Query[models.Order]().WhereEq("form_id", *formID).Exists(ctx)
				if err != nil || placed {
					return err
				}
			}
			return ErrFull
		}
		if err := model.Create(ctx, &order); err != nil {
			return err
		}
		if err := event.Dispatch(ctx, OrderPlaced{OrderID: order.ID, Pizza: p.Name, Guest: g.Name, Quote: quote}); err != nil {
			return err
		}
		if err := event.Dispatch(ctx, OrderChanged{OrderID: order.ID, Status: order.Status}); err != nil {
			return err
		}
		id, err := workflow.ClaimToken(KitchenToken(order.ID)).Start(ctx, Deliver{OrderID: order.ID})
		if err != nil {
			return err
		}
		return model.Update(ctx, &order, db.Values{"run_id": string(id)})
	})
	if formID != nil && db.IsUniqueViolation(err) {
		// An earlier attempt saved this form's order and its messages.
		return order, nil
	}
	return order, err
}

// QuoteWithin bounds the wait for a price. When the pricing service is
// down, NATS normally answers at once that nobody can reply. A wire viewer
// subscribes to >, so it receives the request too, and NATS then waits for
// a reply that never comes.
const QuoteWithin = 500 * time.Millisecond

func quoteFor(ctx context.Context, p Pizza, house int) (Quote, error) {
	ctx, cancel := context.WithTimeout(ctx, QuoteWithin)
	defer cancel()
	reply, err := laravelnats.Request[Quote](ctx, SubjectQuote, QuoteRequest{Pizza: p.Slug, Cents: p.Cents, House: house})
	return reply.Value, err
}

// PlaceOrder places a guest's order from the queue. The order form
// dispatches it with the form's deduplication ID, so the queue's stream
// drops a second click on the same form. The job can run again after it
// saved the order, such as when its worker stops, so the form ID is also
// the order's unique reference in the database.
type PlaceOrder struct {
	FormID    string `json:"form_id"`
	GuestID   string `json:"guest_id"`
	GuestName string `json:"guest_name"`
	Pizza     string `json:"pizza"`
}

func (PlaceOrder) JobName() string { return "pizza.place-order" }

// By default a job gets one try, so an order would be lost when its worker stops.
func (PlaceOrder) JobOptions() queue.Options {
	return queue.Options{Tries: 3, Backoff: []time.Duration{time.Second, 5 * time.Second}}
}

func (j PlaceOrder) Handle(ctx context.Context) error {
	g := &Guest{ID: j.GuestID, Name: j.GuestName}
	p, ok, err := Find(ctx, g, j.Pizza)
	if err != nil || !ok {
		return err
	}
	var formID *string
	if j.FormID != "" {
		formID = &j.FormID
	}
	_, err = place(ctx, g, p, formID)
	if errors.Is(err, ErrFull) {
		return cache.Put(ctx, RejectionPrefix+g.ID, true, time.Minute)
	}
	return err
}

const RejectionPrefix = "order-rejected."

// Price answers quote requests. A busy kitchen adds 10% to the pizza,
// and the delivery fee grows with the drive. The PricingHeader on the
// reply says which price applied, without a change to the JSON body.
func Price(ctx context.Context, req QuoteRequest) (Quote, error) {
	if req.House < 0 || req.House >= len(Houses) {
		return Quote{}, laravelnats.Reject(errors.New("unknown house"))
	}
	if req.Cents <= 0 {
		return Quote{}, laravelnats.Reject(errors.New("a pizza needs a price"))
	}
	open, err := Open(ctx)
	if err != nil {
		return Quote{}, err
	}
	q := Quote{Pizza: req.Cents, Note: "menu price"}
	q.Delivery, q.Courier = deliveryQuote(ctx, req.House)
	pricing := PricingMenu
	if open >= 5 {
		q.Surcharge = req.Cents / 10
		q.Note = fmt.Sprintf("busy kitchen: %d open orders, +10%%", open)
		pricing = PricingBusy
	}
	rush, err := CurrentRush(ctx)
	if err != nil {
		return Quote{}, err
	}
	if rush != nil {
		q.Delivery += RushSurge
		q.Note += fmt.Sprintf("; %s: +$%d.%02d delivery", strings.ToLower(rush.Name), RushSurge/100, RushSurge%100)
	}
	laravelnats.ReplyHeaders(ctx).Set(PricingHeader, pricing)
	q.Cents = q.Pizza + q.Surcharge + q.Delivery
	return q, nil
}

// RushSurge is added to the guest's delivery fee during a rush. Fleets fill
// between checkout and booking, so the courier the kitchen books costs
// more than the quote the guest saw. In a measured rush the gap averaged
// $2.27 a delivery.
const RushSurge = 225

// deliveryQuote charges the guest the cheapest courier's price now. When
// every courier is full or none answers in time, the guest pays the
// distance fee of the store's own van. The kitchen books later, so the
// courier it pays can cost more than the guest paid.
func deliveryQuote(ctx context.Context, house int) (int64, string) {
	ctx, cancel := context.WithTimeout(ctx, CheckoutCourierWithin)
	defer cancel()
	quotes, err := CourierQuotes(ctx, house)
	if err != nil {
		slog.WarnContext(ctx, "no courier quotes, charging the van's fee", "error", err)
	}
	if len(quotes) == 0 {
		return DeliveryFee(house), OwnVan
	}
	return quotes[0].Cents, quotes[0].Courier
}

// DeliveryFee is $2.50, plus 10 cents for each 10 steps of the drive.
func DeliveryFee(house int) int64 {
	route := Route(house)
	length := 0.0
	for i := 1; i < len(route); i++ {
		length += math.Hypot(route[i][0]-route[i-1][0], route[i][1]-route[i-1][1])
	}
	return 250 + int64(math.Round(length/10))*10
}

func KitchenToken(id int64) workflow.Token[string] {
	return workflow.Token[string](fmt.Sprintf("orders.%d.kitchen", id))
}

func DriverToken(id int64) workflow.Token[string] {
	return workflow.Token[string](fmt.Sprintf("orders.%d.driver", id))
}

func RatingToken(id int64) workflow.Token[int64] {
	return workflow.Token[int64](fmt.Sprintf("orders.%d.rating", id))
}

// Claim gives the token's run the value, once. The cache lock stops two
// cooks or two drivers who click at the same time. Its key, such as
// claim.orders.1.kitchen, lets a wildcard match every claim on an order.
func Claim[T any](ctx context.Context, token workflow.Token[T], value T) (bool, error) {
	lock := cache.Lock("claim."+string(token), 10*time.Minute)
	got, err := lock.Acquire(ctx)
	if err != nil || !got {
		return false, err
	}
	resumed, err := workflow.Resume(ctx, token, value)
	if err != nil || resumed != workflow.ResumeDelivered {
		_, releaseErr := lock.Release(ctx)
		return false, errors.Join(err, releaseErr)
	}
	return true, nil
}

func setStatus(ctx context.Context, id int64, status string, values db.Values) error {
	values["status"] = status
	values["updated_at"] = date.Now(ctx)
	if _, err := db.Table("orders").WhereEq("id", id).Update(ctx, values); err != nil {
		return err
	}
	return event.Dispatch(ctx, OrderChanged{OrderID: id, Status: status})
}
