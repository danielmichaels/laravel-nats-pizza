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
		{"handlers/pages.go", "job := pizza.PlaceOrder", ".Dispatch(r, job)"},
		{"pizza/orders.go", "func (PlaceOrder) JobName", "\n}"},
	}},
	{"quote", "Request a price", []excerpt{
		{"pizza/orders.go", "const QuoteWithin", "\n}"},
		{"pizza/listen.go", "var PricingService", "\n}"},
		{"pizza/orders.go", "func Price(", "\n}"},
	}},
	{"save", "Save the order and start delivery", []excerpt{
		{"pizza/orders.go", "err = db.Transaction(", "\n\t})"},
	}},
	{"placed", "Publish the order to JetStream", []excerpt{
		{"pizza/messages.go", "func (OrderPlaced) PublishDurableOn", "e.OrderID) }"},
		{"pizza/listen.go", "laravelnats.Subscribe(SubjectPlaced, queueReceipt", "Durable(\"receipts\"),"},
		{"pizza/listen.go", "laravelnats.Subscribe(SubjectPlaced, ring", "Durable(\"till\"),"},
	}},
	{"receipt", "Queue the receipt once", []excerpt{
		{"pizza/listen.go", "func queueReceipt(", "\n}"},
		{"pizza/listen.go", "func (PrintReceipt) JobName", "\n}"},
	}},
	{"till", "Add the sale to the till", []excerpt{
		{"pizza/listen.go", "func ring(", "\n}"},
		{"pizza/listen.go", "func countOnce[", "\n}"},
	}},
	{"workflow", "Run the delivery workflow", []excerpt{
		{"pizza/deliver.go", "func (Deliver) WorkflowName", "\n}"},
		{"pizza/deliver.go", "func waitOrBot(", "\n}"},
		{"pizza/orders.go", "func Claim[", "\n}"},
	}},
	{"couriers", "Book the cheapest courier", []excerpt{
		{"pizza/couriers.go", "func CourierServices(", "\n}"},
		{"pizza/couriers.go", "func BookCheapest(", "\n}"},
		{"pizza/couriers.go", "func (c Courier) quote(", "\n}"},
		{"pizza/couriers.go", "func (c Courier) turnDown(", "\n}"},
		{"pizza/listen.go", "laravelnats.Event[CourierRefused]", "Queue(\"refusals\"),"},
		{"pizza/listen.go", "func CountRefusal(", "\n}"},
	}},
	{"delivered", "Publish the delivery event", []excerpt{
		{"pizza/deliver.go", "func (d Deliver) handOver", "\n}"},
		{"pizza/messages.go", "func (OrderDelivered) PublishDurableOn", "e.OrderID) }"},
	}},
	{"stats", "Count the delivery", []excerpt{
		{"pizza/listen.go", "laravelnats.Subscribe(SubjectDelivered", "Durable(\"stats\"),"},
		{"pizza/listen.go", "func countDelivery(", "\n}"},
		{"pizza/listen.go", "func countOnce[", "\n}"},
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
	code = e.start + body + e.end
	line := strings.Count(before, "\n") + 1
	indent := before[strings.LastIndex(before, "\n")+1:]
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
