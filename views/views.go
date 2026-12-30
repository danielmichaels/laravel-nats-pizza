// Package views renders the store's pages with Templ. Components read the
// request through ctx: Render and Fragment connect it.
package views

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"html/template"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/a-h/templ"
	"go.laravel.com/config"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/demo"
	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

// Commit and Built describe the build. The Dockerfile sets them with
// -ldflags -X, because the image builds without .git. A local go build
// gets the commit from the Go build info.
var Commit, Built string

func init() {
	if Commit != "" {
		return
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				Commit = s.Value
			}
		}
	}
}

// Build identifies the running build. A fly deploy from a checkout has no
// commit, so its build time identifies it.
func Build() string { return cmp.Or(Commit, Built) }

func shortCommit() string { return Commit[:min(7, len(Commit))] }

type requestKey struct{}

// Render renders the component into an HTML response. It renders into
// memory first, so an error becomes an error page, not half a page.
func Render(r *web.Request, c templ.Component) *web.Response {
	html := templ.GetBuffer()
	defer templ.ReleaseBuffer(html)
	if err := c.Render(context.WithValue(r, requestKey{}, r), html); err != nil {
		return web.Fail(fmt.Errorf("views: render: %w", err))
	}
	res := web.HTML("")
	res.Body = bytes.Clone(html.Bytes())
	return res
}

// Fragment renders the component to a string, such as for an SSE patch.
func Fragment(r *web.Request, c templ.Component) (string, error) {
	html := templ.GetBuffer()
	defer templ.ReleaseBuffer(html)
	if err := c.Render(context.WithValue(r, requestKey{}, r), html); err != nil {
		return "", fmt.Errorf("views: render: %w", err)
	}
	return html.String(), nil
}

func request(ctx context.Context) *web.Request {
	r, ok := ctx.Value(requestKey{}).(*web.Request)
	if !ok {
		panic("views: render the component with views.Render")
	}
	return r
}

// partial reports whether a Datastar form asked for the page.
func partial(ctx context.Context) bool {
	return request(ctx).Header.Get("Datastar-Request") == "true"
}

func guest(ctx context.Context) *pizza.Guest { return pizza.GuestOf(request(ctx)) }

// CSRFField is the hidden _token field every form that posts needs.
func CSRFField(ctx context.Context) templ.Component {
	r := request(ctx)
	if !r.HasSession() {
		return templ.NopComponent
	}
	return templ.Raw(`<input type="hidden" name="_token" value="` + template.HTMLEscapeString(r.Session().Token()) + `" autocomplete="off">`)
}

// notice is what the last form reported: its first validation error, or the
// flashed "status" message.
func notice(ctx context.Context) string {
	r := request(ctx)
	if !r.HasSession() {
		return ""
	}
	for _, messages := range r.Session().Errors("").All() {
		return messages[0]
	}
	s, _ := r.Session().Get("status").(string)
	return s
}

var assetVersions sync.Map

// Asset is the URL of a file in the public directory with a version that
// changes with its content, so browsers fetch a changed file after a deploy.
func Asset(ctx context.Context, path string) string {
	if v, ok := assetVersions.Load(path); ok {
		return v.(string)
	}
	url := path
	data, err := os.ReadFile(filepath.Join(config.From(request(ctx)).App.PublicPath(), filepath.FromSlash(path)))
	if err == nil {
		sum := sha256.Sum256(data)
		url += "?v=" + hex.EncodeToString(sum[:4])
		assetVersions.Store(path, url)
	}
	return url
}

// The stream owns the board. Form redirects only refresh the flash and menu nonces.
func stay() templ.Attributes {
	return templ.Attributes{"data-on:submit__prevent": "@post(el.action, {contentType: 'form', headers: {'X-Store-Form': 'true'}})"}
}

// navigate makes a link swap in its page without reloading the nav and the
// NATS wire, which stay the same on every page. A click that opens a new
// tab still follows the link.
func navigate() templ.Attributes {
	return templ.Attributes{"data-on:click": "if (evt.button || evt.metaKey || evt.ctrlKey || evt.shiftKey || evt.altKey) return; evt.preventDefault(); history.pushState(null, '', el.href); window.scrollTo(0, 0); @get(el.href)"}
}

// nonce is a new random ID for a form, which the server uses to drop a
// second submit of the same form.
func nonce() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// pageName is what a stream's page is called in the nav.
func pageName(page string) string {
	if page == "run" {
		return "Order run"
	}
	if page == "" {
		return "–"
	}
	return strings.ToUpper(page[:1]) + page[1:]
}

func initials(name string) string {
	var s []rune
	for word := range strings.FieldsSeq(name) {
		s = append(s, []rune(word)[0])
		if len(s) == 2 {
			break
		}
	}
	return string(s)
}

func money(cents int64) string { return fmt.Sprintf("$%d.%02d", cents/100, cents%100) }

// Tips is the guest's total in the header. It is empty before their first tip.
func Tips(cents int64) string {
	if cents == 0 {
		return ""
	}
	return money(cents)
}

func dollars(cents int64) string {
	s := strconv.FormatInt(cents/100, 10)
	if len(s) > 3 {
		s = s[:len(s)-3] + "," + s[len(s)-3:]
	}
	return "$" + s
}

// signedMoney shows a gain with + and a loss with a real minus.
func signedMoney(cents int64) string {
	if cents < 0 {
		return "−" + money(-cents)
	}
	return "+" + money(cents)
}

// CourierRow is one courier on the Stats page. Busy counts open orders that
// hold one of its drivers. A zero Fleet is the store's own van.
type CourierRow struct {
	Name       string
	Busy       int
	Fleet      int
	Totals     pizza.CourierTotals
	TurnedDown int64
}

// UpgradeRow is an upgrade on the board. Until is when it can be bought
// again, and By is who bought it. A scheduled rush holds off the flash sale
// without a buyer.
type UpgradeRow struct {
	pizza.Upgrade
	By    string
	Until time.Time
}

func (u UpgradeRow) on() bool { return time.Now().Before(u.Until) }

// TillKey changes when the till panel must be drawn again.
func (b Board) TillKey() string {
	key := strconv.FormatInt(b.Till.Balance, 10)
	for _, u := range b.Upgrades {
		if u.on() {
			key += " " + u.Slug + millis(u.Until)
		}
	}
	return key
}

func (c CourierRow) averageFee() string {
	if c.Totals.Deliveries == 0 {
		return "–"
	}
	return money(c.Totals.CourierCents / c.Totals.Deliveries)
}

// receiptDelivery says which delivery of the OrderPlaced event printed the
// receipt. Receipts printed before the store saved this say nothing.
func receiptDelivery(o models.Order) string {
	switch {
	case o.ReceiptEventSeq == 0:
		return ""
	case o.ReceiptDelivery <= 1:
		return fmt.Sprintf("Printed from event #%d on its first delivery.", o.ReceiptEventSeq)
	}
	return fmt.Sprintf("Printed from event #%d on delivery %d. The first try failed, so JetStream delivered the event again.", o.ReceiptEventSeq, o.ReceiptDelivery)
}

func secs(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	return fmt.Sprintf("%dm%02ds", int(d.Minutes()), int(d.Seconds())%60)
}

func orderURL(id int64) templ.SafeURL { return templ.SafeURL(fmt.Sprintf("/orders/%d", id)) }

func postURL(format string, id int64) templ.SafeURL {
	return templ.SafeURL(fmt.Sprintf(format, id))
}

// Lane is one column of open orders.
type Lane struct {
	Stage  string
	Title  string
	Empty  string
	Orders []models.Order
}

// Board is what the store page and the stats show. Recent are the latest
// deliveries, newest first.
type Board struct {
	Open      int
	Delivered int64
	Average   time.Duration
	Till      pizza.Till
	Upgrades  []UpgradeRow
	Scores    []pizza.Score
	Lanes     []Lane
	Recent    []models.Order
	Couriers  []CourierRow

	Totals func() templ.Component
	Stats  func() templ.Component
	labels map[int64]func() templ.Component
}

const deliveredShown = 3

func (b Board) WithSharedViews() Board {
	b.Totals = shared(totals(b))
	b.Stats = shared(stats(b))
	b.labels = make(map[int64]func() templ.Component, b.Open+deliveredShown)
	for _, lane := range b.Lanes {
		for _, o := range lane.Orders {
			b.labels[o.ID] = shared(orderLabel(o, false))
		}
	}
	for _, o := range b.Recent[:min(len(b.Recent), deliveredShown)] {
		b.labels[o.ID] = shared(orderLabel(o, false))
	}
	return b
}

func (b Board) ForGuest(id string) []Lane {
	return append(b.Lanes[:len(b.Lanes):len(b.Lanes)], Lane{
		Stage: models.Delivered, Title: "Delivered", Empty: "No deliveries yet.", Orders: delivered(b.Recent, id),
	})
}

func delivered(recent []models.Order, id string) []models.Order {
	var shown []models.Order
	for i, o := range recent {
		if i < deliveredShown || o.GuestID == id && Rateable(o) {
			shown = append(shown, o)
		}
	}
	return shown
}

func average(b Board) string {
	if b.Delivered == 0 {
		return "–"
	}
	return secs(b.Average)
}

// priceParts is the order's price, item by item.
func priceParts(o models.Order) string {
	s := money(o.PizzaCents) + " pizza"
	if o.SurchargeCents > 0 {
		s += " + " + money(o.SurchargeCents) + " busy kitchen"
	}
	return s + " + " + money(o.DeliveryCents) + " delivery"
}

// Car is a driver on the map.
type Car struct {
	OrderID int64
	Driver  string
	X, Y    float64
	House   int
}

var emptyCity = shared(city(nil))

var scenes sync.Map

func cachedScene(s *pizza.Season) templ.Component {
	if s == nil {
		return templ.NopComponent
	}
	scene, ok := scenes.Load(s.Slug)
	if !ok {
		scene, _ = scenes.LoadOrStore(s.Slug, shared(Scene(s)))
	}
	return scene.(func() templ.Component)()
}

// Shared components render without a request so they cannot read a guest or token.
func shared(c templ.Component) func() templ.Component {
	return sync.OnceValue(func() templ.Component {
		var html strings.Builder
		err := c.Render(context.Background(), &html)
		return templ.Raw(html.String(), err)
	})
}

func house(i int) pizza.House { return pizza.Houses[i%len(pizza.Houses)] }

func points(route [][2]float64) string {
	var s []string
	for _, p := range route {
		s = append(s, fmt.Sprintf("%g,%g", p[0], p[1]))
	}
	return strings.Join(s, " ")
}

var limits = map[string]time.Duration{
	models.Waiting: demo.BotAfter, models.Baking: pizza.BakeFor,
	models.Ready: demo.BotAfter, models.Delivering: pizza.DriveFor,
}

// limitOf is how long the order can stay in its status. A hotter oven bakes
// faster.
func limitOf(o models.Order) time.Duration {
	if o.Status == models.Baking && o.BakeSeconds > 0 {
		return time.Duration(o.BakeSeconds) * time.Second
	}
	return limits[o.Status]
}

func deadline(o models.Order) time.Time { return o.UpdatedAt.Add(limitOf(o)) }

func millis(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) }

// progress is how far the order is through its current status, from 0 to
// 1. A wait reaches 1 when a bot takes over.
func progress(o models.Order) float64 {
	limit := limitOf(o)
	if limit == 0 {
		return 0
	}
	return min(float64(o.Age())/float64(limit), 1)
}

// Rateable reports whether the guest can still rate the delivered order.
func Rateable(o models.Order) bool {
	return o.Status == models.Delivered && o.Rating == 0 && o.DeliveredAt != nil && time.Since(*o.DeliveredAt) < pizza.RateWithin
}
