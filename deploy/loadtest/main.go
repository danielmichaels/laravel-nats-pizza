// Command loadtest measures the store under page reads and live viewers.
// Each stage opens the given number of viewers, waits for them to settle,
// then measures for a fixed time. Run it outside the store's CPU and memory
// limit. See README.md.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	base      = flag.String("url", "http://127.0.0.1:8000", "store URL")
	stages    = flag.String("stages", "0,100,200,0", "viewers in each stage")
	page      = flag.String("page", "store", "page the viewers watch: store or stats")
	repeat    = flag.Int("repeat", 3, "runs of each stage")
	dur       = flag.Duration("dur", 60*time.Second, "measured time of each run")
	settle    = flag.Duration("settle", 5*time.Second, "wait after viewers connect")
	getters   = flag.Int("get", 8, "concurrent page readers")
	paths     = flag.String("paths", "/", "pages the readers get in turn; /orders/ picks a recent order")
	orders    = flag.Duration("orders", 0, "place an order this often (0 for none)")
	reconnect = flag.Duration("reconnect", 0, "reconnect half the viewers at once this often (0 for never)")
	stall     = flag.Int("stall", 0, "streams that are opened and never read")
	cgroup    = flag.String("cgroup", "", "cgroup directory of the store, to report CPU and memory")
)

var (
	orderLink = regexp.MustCompile(`/orders/(\d+)"`)
	tokenRe   = regexp.MustCompile(`name="_token" value="([^"]+)"`)
	formRe    = regexp.MustCompile(`name="pizza" value="([^"]+)"[^>]*>\s*<input type="hidden" name="nonce" value="([^"]+)"`)
	recentIDs atomic.Pointer[[]string]
)

func main() {
	flag.Parse()
	ctx := context.Background()
	if *orders > 0 {
		go placeOrders(ctx)
	}
	var held []net.Conn
	for range *stall {
		c, err := stalledStream()
		if err != nil {
			fail(err)
		}
		held = append(held, c)
	}
	warm(ctx)
	fmt.Println("stage\trun\tviewers\tget/s\tp50ms\tp95ms\tp99ms\terrors\tticking\tlost\tmaxgap_s\tgaps>2s\tMB_in\tcpu_%\tthrottled\tmem_peak_MB")
	for _, field := range strings.Split(*stages, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(field))
		if err != nil {
			fail(err)
		}
		for run := 1; run <= *repeat; run++ {
			fmt.Println(measure(ctx, field, run, n))
		}
	}
	for _, c := range held {
		c.Close()
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func client() *http.Client {
	jar, _ := cookiejar.New(nil)
	return &http.Client{Jar: jar, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
}

func warm(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var r readers
	r.run(ctx)
}

func measure(ctx context.Context, stage string, run, n int) string {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	vs := make([]*viewer, n)
	var wg sync.WaitGroup
	for i := range vs {
		vs[i] = &viewer{c: client()}
		wg.Go(func() { vs[i].run(ctx) })
	}
	if *reconnect > 0 && n > 0 {
		go func() {
			t := time.NewTicker(*reconnect)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					for _, v := range vs[:n/2] {
						v.restart()
					}
				}
			}
		}()
	}
	time.Sleep(*settle)
	for _, v := range vs {
		v.reset()
	}
	before := readCgroup()
	r := &readers{measuring: true}
	rctx, rcancel := context.WithTimeout(ctx, *dur)
	start := time.Now()
	r.run(rctx)
	rcancel()
	elapsed := time.Since(start)
	after := readCgroup()

	ticking, lost, gaps := 0, 0, 0
	var maxGap time.Duration
	var bytesIn int64
	for _, v := range vs {
		s := v.snapshot(time.Now())
		if s.maxGap <= 3*time.Second && s.ticks > 0 {
			ticking++
		}
		lost += s.lost
		gaps += s.gaps
		maxGap = max(maxGap, s.maxGap)
		bytesIn += s.bytes
	}
	cancel()
	wg.Wait()
	bytesIn += r.bytes.Load()

	lat := r.latencies()
	cpu := float64(after.usage-before.usage) / float64(elapsed.Microseconds()) * 100
	return fmt.Sprintf("%s\t%d\t%d\t%.0f\t%.1f\t%.1f\t%.1f\t%d\t%d\t%d\t%.1f\t%d\t%.1f\t%.0f\t%d\t%.0f",
		stage, run, n, float64(len(lat))/elapsed.Seconds(), pct(lat, 50), pct(lat, 95), pct(lat, 99), r.errors.Load(),
		ticking, lost, maxGap.Seconds(), gaps, float64(bytesIn)/1e6, cpu, after.throttled-before.throttled, float64(after.peak)/1e6)
}

func pct(sorted []time.Duration, p int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return float64(sorted[(len(sorted)-1)*p/100].Microseconds()) / 1000
}

type readers struct {
	measuring bool
	errors    atomic.Int64
	bytes     atomic.Int64
	mu        sync.Mutex
	lat       []time.Duration
}

func (r *readers) run(ctx context.Context) {
	list := strings.Split(*paths, ",")
	var wg sync.WaitGroup
	for i := range *getters {
		wg.Go(func() {
			c := client()
			for j := i; ctx.Err() == nil; j++ {
				r.get(ctx, c, list[j%len(list)])
			}
		})
	}
	wg.Wait()
}

func (r *readers) get(ctx context.Context, c *http.Client, path string) {
	if path == "/orders/" {
		ids := recentIDs.Load()
		if ids == nil || len(*ids) == 0 {
			path = "/"
		} else {
			path += (*ids)[rand.IntN(len(*ids))]
		}
	}
	start := time.Now()
	req, _ := http.NewRequestWithContext(ctx, "GET", *base+path, nil)
	res, err := c.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			r.errors.Add(1)
		}
		return
	}
	body, err := io.ReadAll(res.Body)
	res.Body.Close()
	if ctx.Err() != nil {
		return
	}
	took := time.Since(start)
	r.bytes.Add(int64(len(body)))
	if err != nil || res.StatusCode != http.StatusOK {
		r.errors.Add(1)
		return
	}
	if path == "/" {
		var ids []string
		for _, m := range orderLink.FindAllSubmatch(body, -1) {
			ids = append(ids, string(m[1]))
		}
		if len(ids) > 0 {
			recentIDs.Store(&ids)
		}
	}
	if r.measuring {
		r.mu.Lock()
		r.lat = append(r.lat, took)
		r.mu.Unlock()
	}
}

func (r *readers) latencies() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	slices.Sort(r.lat)
	return r.lat
}

// A viewer keeps a stream open like a browser tab and counts the
// per-second rate patch, which every stream gets.
type viewer struct {
	c *http.Client

	mu     sync.Mutex
	stop   context.CancelFunc
	from   time.Time
	last   time.Time
	ticks  int
	gaps   int
	maxGap time.Duration
	lost   int
	bytes  int64
}

type viewerStats struct {
	ticks, gaps, lost int
	maxGap            time.Duration
	bytes             int64
}

func (v *viewer) run(ctx context.Context) {
	if res, err := v.c.Get(*base + "/"); err == nil {
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
	}
	for ctx.Err() == nil {
		sctx, stop := context.WithCancel(ctx)
		v.mu.Lock()
		v.stop = stop
		v.mu.Unlock()
		err := v.stream(sctx)
		restarted := sctx.Err() != nil
		stop()
		if ctx.Err() != nil {
			return
		}
		if !restarted {
			v.mu.Lock()
			v.lost++
			v.mu.Unlock()
			_ = err
			time.Sleep(time.Second)
		}
	}
}

func (v *viewer) restart() {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stop != nil {
		v.stop()
	}
}

func (v *viewer) stream(ctx context.Context) error {
	req, _ := http.NewRequestWithContext(ctx, "GET", *base+"/stream?page="+url.QueryEscape(*page), nil)
	req.Header.Set("Datastar-Request", "true")
	c := *v.c
	c.Timeout = 0
	res, err := c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("stream: %s", res.Status)
	}
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		v.mu.Lock()
		v.bytes += int64(len(line) + 1)
		if strings.Contains(line, `id="wire-rate"`) {
			v.tick(time.Now())
		}
		v.mu.Unlock()
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return errors.New("stream ended")
}

func (v *viewer) tick(now time.Time) {
	if !v.from.IsZero() {
		gap := now.Sub(later(v.last, v.from))
		v.maxGap = max(v.maxGap, gap)
		if gap > 2*time.Second {
			v.gaps++
		}
		v.ticks++
	}
	v.last = now
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (v *viewer) reset() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.from = time.Now()
	v.ticks, v.gaps, v.maxGap, v.lost, v.bytes = 0, 0, 0, 0, 0
}

func (v *viewer) snapshot(now time.Time) viewerStats {
	v.mu.Lock()
	defer v.mu.Unlock()
	tail := now.Sub(later(v.last, v.from))
	return viewerStats{ticks: v.ticks, gaps: v.gaps, lost: v.lost, maxGap: max(v.maxGap, tail), bytes: v.bytes}
}

// stalledStream opens a stream and never reads it, like a frozen tab on a
// connection that still accepts packets.
func stalledStream() (net.Conn, error) {
	u, err := url.Parse(*base)
	if err != nil {
		return nil, err
	}
	c, err := net.Dial("tcp", u.Host)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetReadBuffer(4096)
	}
	_, err = fmt.Fprintf(c, "GET /stream?page=store HTTP/1.1\r\nHost: %s\r\nDatastar-Request: true\r\n\r\n", u.Host)
	return c, err
}

// placeOrders orders as a new guest from a new address each time, so the
// rate limits don't stop the workload.
func placeOrders(ctx context.Context) {
	t := time.NewTicker(*orders)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := placeOrder(); err != nil {
				fmt.Fprintln(os.Stderr, "order:", err)
			}
		}
	}
}

func placeOrder() error {
	c := client()
	ip := fmt.Sprintf("10.%d.%d.%d", rand.IntN(256), rand.IntN(256), rand.IntN(254)+1)
	get, _ := http.NewRequest("GET", *base+"/", nil)
	get.Header.Set("X-Forwarded-For", ip)
	res, err := c.Do(get)
	if err != nil {
		return err
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	token, form := tokenRe.FindSubmatch(body), formRe.FindSubmatch(body)
	if token == nil || form == nil {
		return errors.New("no order form")
	}
	values := url.Values{"_token": {string(token[1])}, "pizza": {string(form[1])}, "nonce": {string(form[2])}}
	post, _ := http.NewRequest("POST", *base+"/orders", strings.NewReader(values.Encode()))
	post.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	post.Header.Set("X-Forwarded-For", ip)
	res, err = c.Do(post)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode >= 400 {
		return fmt.Errorf("place: %s", res.Status)
	}
	return nil
}

type cgroupStats struct {
	usage, throttled, peak int64
}

func readCgroup() cgroupStats {
	var s cgroupStats
	if *cgroup == "" {
		return s
	}
	if b, err := os.ReadFile(*cgroup + "/cpu.stat"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			k, v, _ := strings.Cut(line, " ")
			n, _ := strconv.ParseInt(v, 10, 64)
			switch k {
			case "usage_usec":
				s.usage = n
			case "nr_throttled":
				s.throttled = n
			}
		}
	}
	if b, err := os.ReadFile(*cgroup + "/memory.peak"); err == nil {
		s.peak, _ = strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	}
	return s
}
