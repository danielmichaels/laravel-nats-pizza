package pizza

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// Every open page keeps a key in the presence bucket while its stream is
// connected. It refreshes the key every PresenceBeat and deletes it when
// the page closes. A page that stops without deleting it, such as one
// whose server crashed, expires after the bucket's TTL.
const (
	PresenceBeat = 5 * time.Second
	presenceTTL  = 15 * time.Second
)

// Presence is one connected page.
type Presence struct {
	Conn    string    `json:"conn"`
	GuestID string    `json:"guest_id"`
	Name    string    `json:"name"`
	Page    string    `json:"page"`
	Device  string    `json:"device"`
	Since   time.Time `json:"since"`
	Seen    time.Time `json:"seen"`
}

var (
	presenceMu sync.Mutex
	presenceKV jetstream.KeyValue
)

// PresenceBucket is the presence bucket, created in memory on first use.
func PresenceBucket(ctx context.Context) (jetstream.KeyValue, error) {
	presenceMu.Lock()
	defer presenceMu.Unlock()
	if presenceKV != nil {
		return presenceKV, nil
	}
	js, err := laravelnats.JetStream(ctx)
	if err != nil {
		return nil, err
	}
	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: "PIZZA_PRESENCE", TTL: presenceTTL, Storage: jetstream.MemoryStorage, MaxBytes: 1 << 20,
	})
	if err != nil {
		return nil, err
	}
	presenceKV = kv
	return kv, nil
}

// Announce puts the page's presence.
func Announce(ctx context.Context, kv jetstream.KeyValue, p Presence) error {
	p.Seen = time.Now()
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	_, err = kv.Put(ctx, p.Conn, b)
	return err
}

// Device is a rough name for the browser's device.
func Device(userAgent string) string {
	switch {
	case strings.Contains(userAgent, "iPad"), strings.Contains(userAgent, "Tablet"):
		return "tablet"
	case strings.Contains(userAgent, "Mobi"), strings.Contains(userAgent, "Android"):
		return "phone"
	}
	return "computer"
}

// Online tracks the presence bucket from a watcher's updates.
type Online map[string]Presence

// Apply records one update, and reports whether the list changed.
func (o Online) Apply(e jetstream.KeyValueEntry) bool {
	if e == nil {
		return false
	}
	if e.Operation() != jetstream.KeyValuePut {
		_, had := o[e.Key()]
		delete(o, e.Key())
		return had
	}
	var p Presence
	if json.Unmarshal(e.Value(), &p) != nil {
		return false
	}
	_, had := o[e.Key()]
	o[e.Key()] = p
	return !had
}

// Prune drops pages that stopped refreshing, and reports whether any did.
func (o Online) Prune() bool {
	changed := false
	for k, p := range o {
		if time.Since(p.Seen) > presenceTTL {
			delete(o, k)
			changed = true
		}
	}
	return changed
}

// List is the connected pages, oldest first.
func (o Online) List() []Presence {
	out := make([]Presence, 0, len(o))
	for _, p := range o {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b Presence) int {
		if order := a.Since.Compare(b.Since); order != 0 {
			return order
		}
		return strings.Compare(a.Conn, b.Conn)
	})
	return out
}
