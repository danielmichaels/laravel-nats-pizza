package live

import (
	"cmp"
	"context"
	"sync"
	"time"

	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

// Page reads can be a few seconds behind. Never use these snapshots to
// decide whether to accept a write.
var boards snapshot[views.Board]

// Every viewer of the Stats page shares one discovery request.
var services = snapshot[web.Event]{every: 5 * time.Second}

const (
	fresh       = time.Second
	staleFor    = 10 * time.Second
	loadBudget  = 2 * time.Second
	failBackoff = time.Second
)

// A snapshot keeps the last good value. When it expires, one caller loads
// a new value while the others keep the old one, up to staleFor after it
// loaded. Callers without a usable value wait for the load. Published
// values and their slices are immutable.
type snapshot[T any] struct {
	now func() time.Time
	// every replaces fresh when it is set.
	every time.Duration

	mu        sync.Mutex
	value     T
	loaded    bool
	loadedAt  time.Time
	gen       uint64
	loadedGen uint64
	loading   *load[T]
	failedAt  time.Time
	failed    error

	loads   int
	slowest time.Duration
}

type load[T any] struct {
	done      chan struct{}
	value     T
	err       error
	abandoned bool
	current   bool
}

func (s *snapshot[T]) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// get returns the value, and whether no invalidation arrived after it loaded.
func (s *snapshot[T]) get(ctx context.Context, fetch func(context.Context) (T, error)) (T, bool, error) {
	for {
		s.mu.Lock()
		now := s.clock()
		current := s.loaded && s.loadedGen == s.gen
		if current && now.Sub(s.loadedAt) < cmp.Or(s.every, fresh) {
			v := s.value
			s.mu.Unlock()
			return v, true, nil
		}
		usable := s.loaded && now.Sub(s.loadedAt) < staleFor
		l := s.loading
		if l == nil && s.failed != nil && now.Sub(s.failedAt) < failBackoff {
			v, err := s.value, s.failed
			s.mu.Unlock()
			if usable {
				return v, false, nil
			}
			var zero T
			return zero, false, err
		}
		if l != nil {
			v := s.value
			s.mu.Unlock()
			if usable {
				return v, false, nil
			}
			select {
			case <-ctx.Done():
				var zero T
				return zero, false, ctx.Err()
			case <-l.done:
			}
			if l.abandoned {
				continue
			}
			return l.value, l.current, l.err
		}
		l = &load[T]{done: make(chan struct{})}
		s.loading = l
		gen, old, loadedAt := s.gen, s.value, s.loadedAt
		s.mu.Unlock()
		s.run(ctx, l, gen, fetch)
		if l.abandoned {
			var zero T
			return zero, false, ctx.Err()
		}
		if l.err != nil && usable && s.clock().Sub(loadedAt) < staleFor {
			return old, false, nil
		}
		return l.value, l.current, l.err
	}
}

// run loads the value with the caller's context, so Laravel's services
// stay available. When the caller leaves, the load fails without blame and
// the next caller tries again.
func (s *snapshot[T]) run(ctx context.Context, l *load[T], gen uint64, fetch func(context.Context) (T, error)) {
	lctx, cancel := context.WithTimeout(ctx, loadBudget)
	start := s.clock()
	l.value, l.err = fetch(lctx)
	cancel()
	s.mu.Lock()
	now := s.clock()
	s.loads++
	s.slowest = max(s.slowest, now.Sub(start))
	switch {
	case l.err == nil:
		l.current = s.gen == gen
		s.value, s.loaded, s.loadedAt, s.loadedGen = l.value, true, now, gen
		s.failed = nil
	case ctx.Err() != nil:
		l.abandoned = true
	default:
		s.failed, s.failedAt = l.err, now
	}
	s.loading = nil
	s.mu.Unlock()
	close(l.done)
}

// invalidate makes the next reader load again. The feed calls it, so it
// never waits for a load.
func (s *snapshot[T]) invalidate() {
	s.mu.Lock()
	s.gen++
	s.mu.Unlock()
}

// stats returns the loads and the slowest load since the last call.
func (s *snapshot[T]) stats() (int, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, d := s.loads, s.slowest
	s.loads, s.slowest = 0, 0
	return n, d
}

// Board is the store as it was up to a few seconds ago.
func Board(ctx context.Context) (views.Board, error) {
	b, _, err := boards.get(ctx, loadBoard)
	return b, err
}

func loadServices(ctx context.Context) (web.Event, error) {
	instances, err := pizza.Discover(ctx)
	if err != nil {
		return web.Event{}, err
	}
	return publicPatch(views.Services(instances))
}
