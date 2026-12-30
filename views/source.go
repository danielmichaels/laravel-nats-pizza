package views

import (
	"context"
	"fmt"
	"go/scanner"
	"go/token"
	"io/fs"
	"strings"
	"sync"
)

var Source fs.FS

type excerpt struct {
	file, start, end string
}

var examples = []struct {
	id, title string
	parts     []excerpt
}{
	{"place", "Queue the order", []excerpt{
		{"handlers/orders/orders.go", "func (f *NewOrder) Rules", "\n}"},
		{"handlers/orders/orders.go", "func Store(", "\n}"},
		{"handlers/orders/orders.go", "func queueOrder(", "\n}"},
		{"pizza/orders.go", "type PlaceOrder struct", "5 * time.Second}}\n}"},
		{"pizza/orders.go", "func (j PlaceOrder) Handle", "\n}"},
	}},
	{"quote", "Request a price", []excerpt{
		{"pizza/orders.go", "const QuoteWithin", "\n}"},
		{"pizza/listen.go", "var PricingService", "\n}"},
		{"pizza/orders.go", "func Price(", "\n}"},
	}},
	{"save", "Save the order and start delivery", []excerpt{
		{"pizza/orders.go", "err = db.Transaction(", "return order, nil\n\t}"},
	}},
	{"placed", "Publish the order to JetStream", []excerpt{
		{"pizza/messages.go", "type OrderPlaced struct", "e.OrderID) }"},
		{"pizza/listen.go", "var StoreService", "\n}}"},
	}},
	{"receipt", "Queue the receipt once", []excerpt{
		{"pizza/listen.go", "func queueReceipt(", "\n}"},
		{"pizza/listen.go", "type PrintReceipt struct", "5 * time.Second}}\n}"},
		{"pizza/listen.go", "func (j PrintReceipt) Handle", "\n}"},
	}},
	{"till", "Add the sale to the till", []excerpt{
		{"pizza/listen.go", "func ring(", "\n}"},
		{"pizza/listen.go", "func countOnce[", "\n}"},
		{"pizza/till.go", "func Buy(", "\n}"},
		{"pizza/till.go", "func spend(", "\n}"},
	}},
	{"workflow", "Run the delivery workflow", []excerpt{
		{"pizza/deliver.go", "type Deliver struct", "\n}"},
		{"pizza/deliver.go", "func (d Deliver) Handle(", "\n}"},
		{"pizza/orders.go", "func Claim[", "\n}"},
	}},
	{"couriers", "Book the cheapest courier", []excerpt{
		{"pizza/couriers.go", "func CourierQuotes(", "\n}"},
		{"pizza/couriers.go", "func BookCheapest(", "\n}"},
		{"demo/couriers.go", "func CourierServices(", "\n}"},
		{"demo/couriers.go", "func (c courier) quote(", "\n}"},
		{"pizza/messages.go", "type CourierRefused struct", "\n}"},
		{"pizza/listen.go", "laravelnats.Event[CourierRefused]", "Queue(\"refusals\"),"},
		{"pizza/listen.go", "func CountRefusal(", "\n}"},
	}},
	{"delivered", "Publish the delivery event", []excerpt{
		{"pizza/deliver.go", "func (d Deliver) handOver", "\n}"},
		{"pizza/messages.go", "type OrderDelivered struct", "e.OrderID) }"},
	}},
	{"stats", "Count the delivery", []excerpt{
		{"pizza/listen.go", "laravelnats.Subscribe(SubjectDelivered", "Durable(\"stats\"),"},
		{"pizza/listen.go", "func countDelivery(", "\n}"},
		{"pizza/listen.go", "func countOnce[", "\n}"},
	}},
	{"tips", "Pay the cook and the driver", []excerpt{
		{"pizza/tips.go", "func TippedWorker(", "\n}"},
		{"pizza/tips.go", "func earn(", "\n}"},
		{"pizza/messages.go", "type TipsEarned struct", "\n}"},
		{"pizza/tips.go", "func payTips(", "\n}"},
		{"pizza/tips.go", "func Scores(", "\n}"},
	}},
}

var sourceHTML = make(map[string]func() (string, error))

func init() {
	for _, example := range examples {
		sourceHTML[example.id] = sync.OnceValues(func() (string, error) {
			var html strings.Builder
			err := sourceCode(example.id, example.parts).Render(context.Background(), &html)
			return html.String(), err
		})
	}
}

func SourceHTML(id string) (string, error) {
	render := sourceHTML[id]
	if render == nil {
		return "", nil
	}
	return render()
}

func (e excerpt) read() (code, url string) {
	data, _ := fs.ReadFile(Source, e.file)
	before, rest, found := strings.Cut(string(data), e.start)
	body, _, ended := strings.Cut(rest, e.end)
	ref := Commit
	if ref == "" {
		ref = "HEAD"
	}
	url = "https://github.com/danielmichaels/laravel-nats-pizza/blob/" + ref + "/" + e.file
	if !found || !ended {
		return "", url
	}
	start := len(before)
	indent := before[strings.LastIndex(before, "\n")+1:]
	// The comment above the code explains it, so the excerpt starts there.
	for {
		above := strings.TrimSuffix(before[:start], "\n"+indent)
		line := strings.LastIndex(above, "\n") + 1
		if len(above) == start || !strings.HasPrefix(above[line:], indent+"//") {
			break
		}
		start = line + len(indent)
	}
	code = before[start:] + e.start + body + e.end
	line := strings.Count(before[:start], "\n") + 1
	return strings.ReplaceAll(code, "\n"+indent, "\n"), fmt.Sprintf("%s#L%d-L%d", url, line, line+strings.Count(code, "\n"))
}

type codeSpan struct{ class, text string }

func highlightGo(code string) []codeSpan {
	file := token.NewFileSet().AddFile("", -1, len(code))
	var s scanner.Scanner
	s.Init(file, []byte(code), nil, scanner.ScanComments)
	var spans []codeSpan
	last := 0
	for {
		pos, tok, lit := s.Scan()
		if tok == token.EOF {
			return append(spans, codeSpan{"", code[last:]})
		}
		start := file.Offset(pos)
		end := start + len(lit)
		var class string
		switch {
		case tok.IsKeyword():
			class = "go-keyword"
		case tok == token.COMMENT:
			class = "go-comment"
		case tok == token.STRING || tok == token.CHAR:
			class = "go-string"
		case tok == token.IDENT:
			switch lit {
			case "true", "false", "nil":
				class = "go-value"
			case "string", "int", "int64", "bool", "error", "any":
				class = "go-type"
			default:
				if strings.HasPrefix(code[end:], "(") || strings.HasPrefix(code[end:], "[") {
					class = "go-func"
				} else if token.IsExported(lit) {
					class = "go-name"
				}
			}
		case tok.IsLiteral():
			class = "go-value"
		}
		if class != "" {
			spans = append(spans, codeSpan{"", code[last:start]}, codeSpan{class, code[start:end]})
			last = end
		}
	}
}
