// marginalia streams Wikipedia's recent-changes firehose, curates one
// human edit at a time, and narrates it onto a quiet page.
//
// Pipeline: ingest (SSE, reconnecting) → filter → curate (windowed
// best-of) → hub (fan-out) → /events (SSE) → the page.
package main

import (
	"bufio"
	"context"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"math"
	"net/http"
	"net/url"
	"os/signal"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed web
var webFS embed.FS

const streamURL = "https://stream.wikimedia.org/v2/stream/recentchange"

// change is the slice of the Wikimedia recentchange schema we care about.
type change struct {
	Title      string `json:"title"`
	Type       string `json:"type"` // "edit" | "new" | "log" | "categorize"
	Bot        bool   `json:"bot"`
	Minor      bool   `json:"minor"`
	User       string `json:"user"`
	Comment    string `json:"comment"`
	ServerName string `json:"server_name"`
	Namespace  int    `json:"namespace"`
	Length     struct {
		Old int `json:"old"`
		New int `json:"new"`
	} `json:"length"`
	Revision struct {
		Old int64 `json:"old"`
		New int64 `json:"new"`
	} `json:"revision"`
	Meta struct {
		Dt  time.Time `json:"dt"`
		URI string    `json:"uri"`
	} `json:"meta"`
}

// card is what the page receives: one edit, already narrated.
type card struct {
	Title   string    `json:"title"`
	URL     string    `json:"url"`
	DiffURL string    `json:"diffUrl"`
	Verb    string    `json:"verb"`
	Who     string    `json:"who"`
	Delta   int       `json:"delta"`
	Section string    `json:"section"`
	Note    string    `json:"note"`
	New     bool      `json:"isNew"`
	When    time.Time `json:"when"`
}

func main() {
	addr := flag.String("addr", ":8090", "listen address")
	wiki := flag.String("wiki", "en.wikipedia.org", "which wiki to listen to")
	cadence := flag.Duration("cadence", 7*time.Second, "how often to surface one edit")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	h := newHub()
	changes := make(chan change, 64)
	go ingest(ctx, *wiki, changes)
	go curate(ctx, changes, h, *cadence)

	web, err := fs.Sub(webFS, "web")
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/", http.FileServerFS(web))
	mux.HandleFunc("/events", h.serveSSE)

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		srv.Shutdown(shutCtx)
	}()

	log.Printf("marginalia listening on %s (watching %s, one edit every %s)", *addr, *wiki, *cadence)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

// ingest holds a connection to the Wikimedia EventStream open, forwarding
// changes that pass the filter. Reconnects with capped backoff.
func ingest(ctx context.Context, wiki string, out chan<- change) {
	backoff := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := streamOnce(ctx, wiki, out)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			backoff = time.Second // a long-lived connection earns a fresh start
		}
		log.Printf("stream dropped (%v), reconnecting in %s", err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func streamOnce(ctx context.Context, wiki string, out chan<- change) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "marginalia/0.1 (personal art project)")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stream returned %s", resp.Status)
	}

	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var data strings.Builder
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "data:"):
			data.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		case line == "" && data.Len() > 0:
			var c change
			if json.Unmarshal([]byte(data.String()), &c) == nil && keep(c, wiki) {
				select {
				case out <- c:
				default: // curator is behind; the river keeps flowing
				}
			}
			data.Reset()
		}
	}
	return sc.Err()
}

// keep decides whether an edit is worth considering at all.
func keep(c change, wiki string) bool {
	return c.ServerName == wiki &&
		(c.Type == "edit" || c.Type == "new") &&
		!c.Bot &&
		c.Namespace == 0 && // articles only, no talk pages or user pages
		c.Title != ""
}

// curate buffers the stream and, on each tick, surfaces the single most
// interesting edit from the window. This is the taste.
func curate(ctx context.Context, in <-chan change, h *hub, every time.Duration) {
	var buf []change
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case c := <-in:
			buf = append(buf, c)
			if len(buf) > 512 {
				buf = buf[1:]
			}
		case <-t.C:
			if len(buf) == 0 {
				continue
			}
			best := buf[0]
			for _, c := range buf[1:] {
				if score(c) > score(best) {
					best = c
				}
			}
			buf = buf[:0]
			h.publish(narrate(best))
		}
	}
}

func score(c change) float64 {
	s := math.Min(math.Abs(float64(c.Length.New-c.Length.Old)), 1500)
	_, note := parseComment(c.Comment)
	if note != "" {
		s += 300 // the editor left a note in their own words
	}
	if c.Type == "new" {
		s += 800 // a page that did not exist a moment ago
	}
	if c.Minor {
		s -= 200
	}
	if strings.HasPrefix(c.Title, "List of") {
		s -= 400
	}
	return s
}

var wikiLink = regexp.MustCompile(`\[\[(?:[^]|]*\|)?([^]]*)\]\]`)

// cleanNote turns a MediaWiki edit summary into something a person would
// say: wiki-links become their labels, autogenerated page dumps vanish,
// and anything long is cut short.
func cleanNote(note string) string {
	note = wikiLink.ReplaceAllString(note, "$1")
	note = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(note), "←"))
	if strings.HasPrefix(note, "Created page with") || strings.HasPrefix(note, "Undid revision") {
		return ""
	}
	if r := []rune(note); len(r) > 160 {
		note = strings.TrimSpace(string(r[:157])) + "…"
	}
	return note
}

// parseComment splits MediaWiki's "/* Section */ note" comment convention.
func parseComment(raw string) (section, note string) {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "/*") {
		if end := strings.Index(raw, "*/"); end >= 0 {
			return strings.TrimSpace(raw[2:end]), strings.TrimSpace(raw[end+2:])
		}
	}
	return "", raw
}

// narrate turns a raw change into the sentence the page will show.
func narrate(c change) card {
	section, note := parseComment(c.Comment)
	note = cleanNote(note)
	who := c.User
	if strings.Count(who, ".") == 3 || strings.Contains(who, ":") || strings.HasPrefix(who, "~") {
		who = "" // an IP or temp account; the page calls them a passing stranger
	}
	pageURL := c.Meta.URI
	if pageURL == "" {
		pageURL = "https://" + c.ServerName + "/wiki/" + url.PathEscape(strings.ReplaceAll(c.Title, " ", "_"))
	}
	diffURL := pageURL
	if c.Revision.New > 0 {
		diffURL = fmt.Sprintf("https://%s/w/index.php?diff=%d", c.ServerName, c.Revision.New)
	}
	return card{
		Title:   c.Title,
		URL:     pageURL,
		DiffURL: diffURL,
		Verb:    verbFor(c),
		Who:     who,
		Delta:   c.Length.New - c.Length.Old,
		Section: section,
		Note:    note,
		New:     c.Type == "new",
		When:    c.Meta.Dt,
	}
}

func verbFor(c change) string {
	// Deterministic variety: the revision id picks among synonyms.
	pick := func(vs ...string) string { return vs[int(c.Revision.New)%len(vs)] }
	delta := c.Length.New - c.Length.Old
	switch {
	case c.Type == "new":
		return pick("began an article on", "started a page for", "opened a new entry on")
	case delta > 400:
		return pick("expanded", "built out", "grew the entry on")
	case delta > 0:
		return pick("touched up", "added a few words to", "amended")
	case delta < -400:
		return pick("pruned", "cut away at", "thinned")
	case delta < 0:
		return pick("trimmed", "tidied", "smoothed over")
	default:
		return pick("reworked", "revised", "reshuffled")
	}
}

// hub fans one curated card out to every open browser.
type hub struct {
	mu   sync.Mutex
	subs map[chan card]struct{}
	last *card
}

func newHub() *hub {
	return &hub{subs: make(map[chan card]struct{})}
}

func (h *hub) publish(c card) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last = &c
	for ch := range h.subs {
		select {
		case ch <- c:
		default: // a slow browser never stalls the room
		}
	}
}

func (h *hub) subscribe() (chan card, *card) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ch := make(chan card, 8)
	h.subs[ch] = struct{}{}
	return ch, h.last
}

func (h *hub) unsubscribe(ch chan card) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.subs, ch)
}

func (h *hub) serveSSE(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	ch, last := h.subscribe()
	defer h.unsubscribe(ch)

	send := func(c card) bool {
		b, err := json.Marshal(c)
		if err != nil {
			return true
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		fl.Flush()
		return true
	}
	if last != nil && !send(*last) {
		return
	}

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case c := <-ch:
			if !send(c) {
				return
			}
		case <-ping.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			fl.Flush()
		}
	}
}
