// Package redact replaces the private values that pass through the store,
// guest IDs, session IDs, CSRF tokens, lock owners, and IP addresses, with a
// short keyed hash. The same value gets the same hash, so the NATS wire and
// the logs still show which messages belong together, but nobody can recover it.
package redact

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/netip"
	"os"
	"regexp"
	"strings"
	"sync"
)

var private = []*regexp.Regexp{
	// Guest IDs and form IDs are 16 hex digits.
	regexp.MustCompile(`\b[0-9a-f]{16}\b`),
	// Rate limit keys are 32 hex digits made from the guest ID or the IP
	// address, which an unkeyed hash can't hide.
	regexp.MustCompile(`\b[0-9a-f]{32}\b`),
	// Lock owners are 26 base32 characters.
	regexp.MustCompile(`\b[A-Z2-7]{26}\b`),
	// Session IDs and CSRF tokens are 40 letters and digits.
	regexp.MustCompile(`\b[A-Za-z0-9]{40}\b`),
}

var (
	ipv4 = regexp.MustCompile(`[0-9.]+`)
	ipv6 = regexp.MustCompile(`[0-9A-Fa-f:]*:[0-9A-Fa-f:]*:[0-9A-Fa-f:.]*`)
)

var key = sync.OnceValue(func() []byte {
	if k := os.Getenv("APP_KEY"); k != "" {
		return []byte(k)
	}
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return b
})

func hash(s string) string {
	m := hmac.New(sha256.New, key())
	m.Write([]byte(s))
	return "hash:" + hex.EncodeToString(m.Sum(nil)[:4])
}

// String replaces every private value in s with its hash.
func String(s string) string {
	// KV subjects escape a key's punctuation, such as : as =3A and | as
	// =7C, which would join a value to the letters before it.
	var b strings.Builder
	from := 0
	for _, at := range escape.FindAllStringIndex(s, -1) {
		b.WriteString(plain(s[from:at[0]]))
		b.WriteString(s[at[0]:at[1]])
		from = at[1]
	}
	b.WriteString(plain(s[from:]))
	return b.String()
}

var escape = regexp.MustCompile(`=[0-9A-F]{2}`)

func plain(s string) string {
	for _, re := range private {
		s = re.ReplaceAllStringFunc(s, hash)
	}
	s = ipv4.ReplaceAllStringFunc(s, func(run string) string {
		addr := strings.Trim(run, ".")
		if strings.Count(addr, ".") != 3 {
			return run
		}
		if ip, err := netip.ParseAddr(addr); err != nil || ip.IsLoopback() {
			return run
		}
		return strings.Replace(run, addr, hash(addr), 1)
	})
	return ipv6.ReplaceAllStringFunc(s, func(run string) string {
		if ip, err := netip.ParseAddr(run); err != nil || ip.IsLoopback() {
			return run
		}
		return hash(run)
	})
}

// Handler redacts each log record's message and attributes before next
// writes it.
func Handler(next slog.Handler) slog.Handler { return handler{next} }

type handler struct{ next slog.Handler }

func (h handler) Enabled(ctx context.Context, l slog.Level) bool { return h.next.Enabled(ctx, l) }

func (h handler) Handle(ctx context.Context, r slog.Record) error {
	out := slog.NewRecord(r.Time, r.Level, String(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		out.AddAttrs(attr(a))
		return true
	})
	return h.next.Handle(ctx, out)
}

func (h handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	for i, a := range attrs {
		attrs[i] = attr(a)
	}
	return handler{h.next.WithAttrs(attrs)}
}

func (h handler) WithGroup(name string) slog.Handler { return handler{h.next.WithGroup(name)} }

func attr(a slog.Attr) slog.Attr {
	v := a.Value.Resolve()
	switch v.Kind() {
	case slog.KindString:
		return slog.String(a.Key, String(v.String()))
	case slog.KindGroup:
		group := v.Group()
		out := make([]any, len(group))
		for i, g := range group {
			out[i] = attr(g)
		}
		return slog.Group(a.Key, out...)
	case slog.KindAny:
		if s := v.String(); String(s) != s {
			return slog.String(a.Key, String(s))
		}
	}
	return slog.Attr{Key: a.Key, Value: v}
}
