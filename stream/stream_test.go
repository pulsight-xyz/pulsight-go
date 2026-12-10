package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	pulsight "github.com/pulsight-xyz/pulsight-go"
)

const (
	testToken   = "pk_live_test"
	testTimeout = 5 * time.Second
)

type fakeServer struct {
	srv      *httptest.Server
	conns    chan *fakeConn
	attempts atomic.Int32

	mu  sync.Mutex
	all []*fakeConn
}

type fakeConn struct {
	ws     *websocket.Conn
	header http.Header
	query  url.Values
	in     chan []byte
	gone   chan struct{}
	err    error
}

type clientMsg struct {
	Type  string   `json:"type"`
	ID    string   `json:"id"`
	Rooms []string `json:"rooms"`
	T0US  int64    `json:"t0_us"`
}

func newFakeServer(t *testing.T, refuse func(attempt int32) int) *fakeServer {
	t.Helper()
	fs := &fakeServer{conns: make(chan *fakeConn, 16)}
	fs.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := fs.attempts.Add(1)
		if refuse != nil {
			if status := refuse(n); status != 0 {
				http.Error(w, http.StatusText(status), status)
				return
			}
		}
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionNoContextTakeover})
		if err != nil {
			return
		}
		c := &fakeConn{ws: ws, header: r.Header.Clone(), query: r.URL.Query(), in: make(chan []byte, 256), gone: make(chan struct{})}
		go c.readLoop()
		fs.mu.Lock()
		fs.all = append(fs.all, c)
		fs.mu.Unlock()
		fs.conns <- c
	}))
	t.Cleanup(func() {
		fs.mu.Lock()
		for _, c := range fs.all {
			_ = c.ws.CloseNow()
		}
		fs.mu.Unlock()
		fs.srv.Close()
	})
	return fs
}

func (fs *fakeServer) url() string { return "ws" + strings.TrimPrefix(fs.srv.URL, "http") + "/" }

func (fs *fakeServer) accept(t *testing.T) *fakeConn {
	t.Helper()
	select {
	case c := <-fs.conns:
		return c
	case <-time.After(testTimeout):
		t.Fatal("the client did not connect")
	}
	return nil
}

func (c *fakeConn) readLoop() {
	defer close(c.gone)
	for {
		_, b, err := c.ws.Read(context.Background())
		if err != nil {
			c.err = err
			return
		}
		c.in <- b
	}
}

func (c *fakeConn) send(t *testing.T, frame string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := c.ws.Write(ctx, websocket.MessageText, []byte(frame)); err != nil {
		t.Fatalf("send: %v", err)
	}
}

func (c *fakeConn) expect(t *testing.T, typ string) clientMsg {
	t.Helper()
	select {
	case b, ok := <-c.in:
		if !ok {
			<-c.gone
			t.Fatalf("the client closed while a %s was expected: %v", typ, c.err)
		}
		var m clientMsg
		if err := json.Unmarshal(b, &m); err != nil || m.Type != typ {
			t.Fatalf("got %s, want a %s", b, typ)
		}
		return m
	case <-time.After(testTimeout):
		t.Fatalf("no %s arrived", typ)
	}
	return clientMsg{}
}

func (c *fakeConn) closeWith(code int, reason string) {
	_ = c.ws.Close(websocket.StatusCode(code), reason)
}

func (c *fakeConn) closeAsGolden(t *testing.T, name string) {
	t.Helper()
	for _, g := range loadGolden(t) {
		if g.Name != name {
			continue
		}
		if g.Frame != "" {
			c.send(t, g.Frame)
		}
		c.closeWith(g.Close.Code, g.Close.Reason)
		return
	}
	t.Fatalf("no golden close is named %s", name)
}

func (c *fakeConn) closeStatus(t *testing.T) websocket.StatusCode {
	t.Helper()
	select {
	case <-c.gone:
		return websocket.CloseStatus(c.err)
	case <-time.After(testTimeout):
		t.Fatal("the client did not close the connection")
	}
	return 0
}

type recorder struct {
	mu     sync.Mutex
	sleeps []time.Duration
	slept  chan time.Duration
}

func (r *recorder) sleep(ctx context.Context, d time.Duration) error {
	r.mu.Lock()
	r.sleeps = append(r.sleeps, d)
	r.mu.Unlock()
	r.slept <- d
	return ctx.Err()
}

func (r *recorder) all() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Duration(nil), r.sleeps...)
}

func testConfig(u string, opts ...Option) (config, *recorder) {
	rec := &recorder{slept: make(chan time.Duration, 64)}
	cfg := config{
		url:         u,
		compression: true,
		buffer:      defaultBuffer,
		now:         time.Now,
		sleep:       rec.sleep,
		pulse:       func(ctx context.Context, _ time.Duration) error { <-ctx.Done(); return ctx.Err() },
		jitter:      func(int64) int64 { return 0 },
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg, rec
}

func welcomeFrame(t *testing.T, edit func(*Welcome)) string {
	t.Helper()
	var w Welcome
	if err := json.Unmarshal([]byte(goldenNamed(t, "welcome")), &w); err != nil {
		t.Fatal(err)
	}
	if edit != nil {
		edit(&w)
	}
	b, err := json.Marshal(&w)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func dialTest(t *testing.T, fs *fakeServer, opts ...Option) (*Stream, *recorder, *fakeConn) {
	t.Helper()
	return dialWelcomed(t, fs, welcomeFrame(t, nil), opts...)
}

func dialWelcomed(t *testing.T, fs *fakeServer, welcome string, opts ...Option) (*Stream, *recorder, *fakeConn) {
	t.Helper()
	cfg, rec := testConfig(fs.url(), opts...)
	type dialed struct {
		s   *Stream
		err error
	}
	done := make(chan dialed, 1)
	go func() {
		s, err := dial(context.Background(), testToken, cfg)
		done <- dialed{s, err}
	}()
	c := fs.accept(t)
	c.send(t, welcome)
	d := <-done
	if d.err != nil {
		t.Fatal(d.err)
	}
	t.Cleanup(func() { _ = d.s.Close() })
	return d.s, rec, c
}

func joinedReply(id string, joined []string, refused map[string]Code) string {
	f := joinedFrame{Type: "joined", ID: &id, Rooms: []joinedRoom{}, Refused: []refusal{}}
	for _, room := range joined {
		f.Rooms = append(f.Rooms, joinedRoom{Room: room, Class: ClassBulk, Kind: KindTrade})
	}
	for _, room := range slices.Sorted(maps.Keys(refused)) {
		f.Refused = append(f.Refused, refusal{Room: room, Code: refused[room], Message: "refused"})
	}
	b, _ := json.Marshal(f)
	return string(b)
}

func joinAll(t *testing.T, s *Stream, c *fakeConn, rooms ...string) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := s.Join(context.Background(), rooms...)
		done <- err
	}()
	m := c.expect(t, "join")
	if !slices.Equal(m.Rooms, rooms) {
		t.Fatalf("joined %v, want %v", m.Rooms, rooms)
	}
	c.send(t, joinedReply(m.ID, rooms, nil))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func next(t *testing.T, s *Stream) Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	m, err := s.Next(ctx)
	if err != nil {
		t.Fatalf("next: %v", err)
	}
	return m
}

func nextAs[T Message](t *testing.T, s *Stream) T {
	t.Helper()
	m := next(t, s)
	v, ok := m.(T)
	if !ok {
		t.Fatalf("got %T, want %T", m, *new(T))
	}
	return v
}

func reconnected(t *testing.T, s *Stream) *Reconnected {
	t.Helper()
	d := nextAs[*Disconnected](t, s)
	r := nextAs[*Reconnected](t, s)
	if r.Cause != d.Cause {
		t.Fatalf("reconnected after %v, but the drop reported %v", r.Cause, d.Cause)
	}
	return r
}

func ended(t *testing.T, s *Stream) error {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(testTimeout):
		t.Fatal("the stream did not end")
	}
	m, err := s.Next(context.Background())
	if err == nil {
		t.Fatalf("got %T before the error that ended the stream", m)
	}
	return err
}

func probe(n int) string {
	return fmt.Sprintf(`{"type":"event","room":"r","kind":"probe","data":{"n":%d}}`, n)
}

func TestDialAuthenticatesWithTheTokenAndExposesTheWelcome(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialWelcomed(t, fs, welcomeFrame(t, func(w *Welcome) { w.Timing = true }), WithTiming())
	if got := c.header.Get("Authorization"); got != "Bearer "+testToken {
		t.Errorf("Authorization %q", got)
	}
	if c.query.Get("timing") != "1" {
		t.Errorf("query %v, want timing=1", c.query)
	}
	if !strings.Contains(c.header.Get("Sec-WebSocket-Extensions"), "permessage-deflate") {
		t.Errorf("compression is offered by default, extensions %q", c.header.Get("Sec-WebSocket-Extensions"))
	}
	w := s.Welcome()
	if w.ConnectionID == "" || w.Limits.MaxRooms != 20 || w.Metering.Mode != MeteringShadow || !w.Timing {
		t.Errorf("welcome %+v", w)
	}

	plain := newFakeServer(t, nil)
	_, _, pc := dialTest(t, plain, WithCompression(false))
	if ext := pc.header.Get("Sec-WebSocket-Extensions"); ext != "" {
		t.Errorf("compression disabled still offers %q", ext)
	}
	if pc.query.Has("timing") {
		t.Errorf("timing is off by default, query %v", pc.query)
	}
}

func TestDialMakesOneAttemptAndReturnsTheServersRefusal(t *testing.T) {
	busy := newFakeServer(t, func(int32) int { return http.StatusServiceUnavailable })
	cfg, _ := testConfig(busy.url())
	_, err := dial(context.Background(), testToken, cfg)
	var he *HandshakeError
	if !errors.As(err, &he) || he.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("got %v, want a HandshakeError 503", err)
	}
	if n := busy.attempts.Load(); n != 1 {
		t.Errorf("%d attempts, want 1", n)
	}

	refusing := newFakeServer(t, nil)
	cfg, _ = testConfig(refusing.url())
	done := make(chan error, 1)
	go func() {
		_, err := dial(context.Background(), testToken, cfg)
		done <- err
	}()
	refusing.accept(t).closeAsGolden(t, "error.fatal.UNAUTHENTICATED")
	err = <-done
	var ce *CloseError
	if !errors.As(err, &ce) || ce.Status != 4002 || ce.Code != CodeUnauthenticated {
		t.Fatalf("got %v, want a CloseError 4002 UNAUTHENTICATED", err)
	}
}

func TestJoinReturnsEachRoomsOwnOutcome(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	type joined struct {
		rooms []RoomResult
		err   error
	}
	done := make(chan joined, 1)
	go func() {
		rooms, err := s.Join(context.Background(), "trades.mint.A", "price.mint.A", "legs.mint.A", "trades.mint.A")
		done <- joined{rooms, err}
	}()
	m := c.expect(t, "join")
	if want := []string{"trades.mint.A", "price.mint.A", "legs.mint.A"}; !slices.Equal(m.Rooms, want) {
		t.Fatalf("joined %v, want %v", m.Rooms, want)
	}
	c.send(t, fmt.Sprintf(`{"type":"joined","id":%q,"rooms":[`+
		`{"room":"trades.mint.A","class":"bulk","kind":"trade","from":{"slot":7,"tx_index":2}},`+
		`{"room":"legs.mint.A","class":"bulk","from":null}],`+
		`"refused":[{"room":"price.mint.A","code":"ROOM_LIMIT","message":"this stream already holds the 1 rooms its plan allows"}]}`, m.ID))
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	if len(r.rooms) != 3 {
		t.Fatalf("got %+v", r.rooms)
	}
	trades, price, legs := r.rooms[0], r.rooms[1], r.rooms[2]
	if !trades.Joined() || trades.Class != ClassBulk || trades.Kind != KindTrade || trades.From == nil || *trades.From != (Position{Slot: 7, TxIndex: 2}) {
		t.Errorf("trades %+v", trades)
	}
	if price.Joined() || price.Refusal.Code != CodeRoomLimit || price.Room != "price.mint.A" {
		t.Errorf("price %+v", price)
	}
	if !legs.Joined() || legs.Kind != "" {
		t.Errorf("a joined room without a kind is joined with an unknown kind, got %+v", legs)
	}
	if got := s.Rooms(); len(got) != 2 || got[0].Name != "trades.mint.A" || got[1].Name != "legs.mint.A" {
		t.Errorf("held %+v", got)
	}
}

func TestJoinSplitsRoomsByTheWelcomeLimits(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialWelcomed(t, fs, welcomeFrame(t, func(w *Welcome) {
		w.Limits.MaxRoomsPerMessage = 2
		w.Limits.MaxClientMessageBytes = 120
	}))
	long := "trades.mint." + strings.Repeat("x", 100)
	done := make(chan []RoomResult, 1)
	go func() {
		rooms, err := s.Join(context.Background(), "r1", "r2", long, "r3", "r4", "r5")
		if err != nil {
			t.Error(err)
		}
		done <- rooms
	}()
	for _, want := range [][]string{{"r1", "r2"}, {"r3", "r4"}, {"r5"}} {
		m := c.expect(t, "join")
		if !slices.Equal(m.Rooms, want) {
			t.Fatalf("joined %v, want %v", m.Rooms, want)
		}
		c.send(t, joinedReply(m.ID, m.Rooms, nil))
	}
	rooms := <-done
	var names []string
	for _, r := range rooms {
		names = append(names, r.Room)
	}
	if want := []string{"r1", "r2", long, "r3", "r4", "r5"}; !slices.Equal(names, want) {
		t.Fatalf("outcomes for %v, want %v", names, want)
	}
	if rooms[2].Joined() || rooms[2].Refusal.Code != CodeInvalidRoom {
		t.Errorf("a room too long for a message is refused, got %+v", rooms[2])
	}
}

func TestJoinRefusedAsAWholeIsARequestError(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	done := make(chan error, 1)
	go func() {
		_, err := s.Join(context.Background(), "trades.mint.A")
		done <- err
	}()
	m := c.expect(t, "join")
	c.send(t, strings.Replace(goldenNamed(t, "error.BAD_REQUEST"), `"j7"`, fmt.Sprintf("%q", m.ID), 1))
	var re *RequestError
	if err := <-done; !errors.As(err, &re) || re.Code != CodeBadRequest {
		t.Fatalf("got %v, want a BAD_REQUEST RequestError", err)
	}
}

func TestEventsArriveTypedWithTheirRoom(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	c.send(t, goldenNamed(t, "event.trade"))
	ev := nextAs[*Event](t, s)
	trade, ok := ev.Data.(*Trade)
	if !ok || ev.Kind != KindTrade || !strings.HasPrefix(ev.Room, "trades.mint.") || trade.Qty.String() != "35000000000" {
		t.Fatalf("event %+v data %+v", ev, ev.Data)
	}
	if trade.Value.SOL == nil || *trade.Value.SOL != 1_000_000_000 {
		t.Errorf("value %+v", trade.Value)
	}
}

func TestAKindAFieldOrAMessageTheSDKDoesNotKnowArrivesRaw(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	c.send(t, `{"type":"event","room":"whales.orca","kind":"whale_alert","data":{"size":1}}`)
	c.send(t, strings.Replace(goldenNamed(t, "event.trade"), `"data":{`, `"data":{"novel":{"x":1},`, 1))
	c.send(t, `{"type":"news","text":"maintenance at noon"}`)
	c.send(t, `{"type":"event","room":"trades.mint.A","kind":"trade","data":{"slot":"soon"}}`)
	c.send(t, goldenNamed(t, "gap"))

	unknownKind := nextAs[*Event](t, s)
	if unknownKind.Data != nil || unknownKind.DecodeErr != nil || string(unknownKind.Raw) != `{"size":1}` {
		t.Errorf("unknown kind %+v", unknownKind)
	}
	novel := nextAs[*Event](t, s)
	if _, ok := novel.Data.(*Trade); !ok || !strings.Contains(string(novel.Raw), `"novel":{"x":1}`) {
		t.Errorf("a trade with a new field %+v", novel)
	}
	news := nextAs[*Unknown](t, s)
	if news.Type != "news" || string(news.Raw) != `{"type":"news","text":"maintenance at noon"}` {
		t.Errorf("unknown message %+v", news)
	}
	mistyped := nextAs[*Event](t, s)
	if mistyped.Data != nil || mistyped.DecodeErr == nil || string(mistyped.Raw) != `{"slot":"soon"}` {
		t.Errorf("a payload that does not decode %+v", mistyped)
	}
	nextAs[*Gap](t, s)
}

func TestAGapIsDeliveredAndNeverFilled(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	c.send(t, goldenNamed(t, "gap"))
	c.send(t, goldenNamed(t, "usage.enforce"))
	gap := nextAs[*Gap](t, s)
	if gap.Source != "trades" || len(gap.Rooms) != 1 || gap.Last != (Position{Slot: 380000502, TxIndex: 42}) || gap.Next != (Position{Slot: 380000504, TxIndex: 42}) {
		t.Errorf("gap %+v", gap)
	}
	usage := nextAs[*Usage](t, s)
	if usage.Mode != MeteringEnforce || usage.MonthBytes == nil || *usage.MonthBytes != 1609 {
		t.Errorf("usage %+v", usage)
	}
}

func TestADroppedRoomIsReportedAndNoLongerHeld(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	room := "stats.mint.9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump"
	joinAll(t, s, c, room, "arbs")
	c.send(t, goldenNamed(t, "error.ROOM_UNAVAILABLE"))
	dropped := nextAs[*RoomDropped](t, s)
	if dropped.Room != room || dropped.Code != CodeRoomUnavailable {
		t.Errorf("dropped %+v", dropped)
	}
	if got := s.Rooms(); len(got) != 1 || got[0].Name != "arbs" {
		t.Errorf("held %+v", got)
	}
}

func TestAReconnectRejoinsTheRoomsAndReportsItsCauseAndOutcome(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, rec, c := dialTest(t, fs)
	joinAll(t, s, c, "trades.mint.A", "price.mint.A")
	c.closeAsGolden(t, "error.fatal.SLOW_CONSUMER")

	c2 := fs.accept(t)
	if got := c2.header.Get("Authorization"); got != "Bearer "+testToken {
		t.Errorf("the reconnect's Authorization is %q", got)
	}
	c2.send(t, welcomeFrame(t, nil))
	m := c2.expect(t, "join")
	if want := []string{"trades.mint.A", "price.mint.A"}; !slices.Equal(m.Rooms, want) {
		t.Fatalf("rejoined %v, want %v", m.Rooms, want)
	}
	c2.send(t, goldenNamed(t, "usage"))
	c2.send(t, joinedReply(m.ID, []string{"trades.mint.A"}, map[string]Code{"price.mint.A": CodeCapacity}))

	r := reconnected(t, s)
	if r.Cause == nil || r.Cause.Status != 4008 || r.Cause.Code != CodeSlowConsumer || r.Cause.Reason != "SLOW_CONSUMER" {
		t.Errorf("cause %+v", r.Cause)
	}
	if r.Attempts != 1 || r.Welcome.ConnectionID == "" {
		t.Errorf("reconnected %+v", r)
	}
	if len(r.Rooms) != 2 || !r.Rooms[0].Joined() || r.Rooms[0].Room != "trades.mint.A" ||
		r.Rooms[1].Joined() || r.Rooms[1].Refusal.Code != CodeCapacity {
		t.Errorf("rooms %+v", r.Rooms)
	}
	nextAs[*Usage](t, s)
	if got := s.Rooms(); len(got) != 1 || got[0].Name != "trades.mint.A" {
		t.Errorf("held %+v", got)
	}
	if got := rec.all(); !slices.Equal(got, []time.Duration{500 * time.Millisecond}) {
		t.Errorf("slept %v before reconnecting, want one jittered 1 s backoff", got)
	}
}

func TestARejoinKeepsReadingWhileItPacesItsJoins(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	rooms := []string{"r1", "r2", "r3", "r4", "r5"}
	joinAll(t, s, c, rooms...)
	c.closeAsGolden(t, "close.restarting")

	c2 := fs.accept(t)
	c2.send(t, welcomeFrame(t, func(w *Welcome) {
		w.Limits.MaxRoomsPerMessage = 1
		w.Limits.ClientMessagesPerSecond = 2
	}))
	first := c2.expect(t, "join")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := c2.ws.Ping(ctx); err != nil {
		t.Fatalf("the client stopped reading while it paced its rejoin: %v", err)
	}
	c2.send(t, joinedReply(first.ID, first.Rooms, nil))
	for range len(rooms) - 1 {
		m := c2.expect(t, "join")
		c2.send(t, joinedReply(m.ID, m.Rooms, nil))
	}
	r := reconnected(t, s)
	var names []string
	for _, room := range r.Rooms {
		names = append(names, room.Room)
	}
	if !slices.Equal(names, rooms) {
		t.Errorf("rejoined %v, want %v", names, rooms)
	}
}

func TestAnAbnormalDropReconnects(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	_ = c.ws.CloseNow()
	c2 := fs.accept(t)
	c2.send(t, welcomeFrame(t, nil))
	r := reconnected(t, s)
	if r.Cause.Status != statusAbnormal || len(r.Rooms) != 0 {
		t.Errorf("reconnected %+v cause %v", r, r.Cause)
	}
}

func TestADropIsReportedAsItHappensBeforeTheReconnect(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	joinAll(t, s, c, "trades.mint.A")
	c.send(t, goldenNamed(t, "event.trade"))
	c.send(t, goldenNamed(t, "gap"))
	c.closeAsGolden(t, "close.restarting")
	c2 := fs.accept(t)
	nextAs[*Event](t, s)
	nextAs[*Gap](t, s)
	d := nextAs[*Disconnected](t, s)
	if d.Cause == nil || d.Cause.Status != statusGoingAway || d.Cause.Reason != "the server is restarting" {
		t.Fatalf("disconnected %+v", d.Cause)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if m, err := s.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %T %v while the stream reconnects", m, err)
	}
	c2.send(t, welcomeFrame(t, nil))
	m := c2.expect(t, "join")
	c2.send(t, goldenNamed(t, "event.trade"))
	c2.send(t, joinedReply(m.ID, m.Rooms, nil))
	if r := nextAs[*Reconnected](t, s); r.Cause != d.Cause || r.Attempts != 1 || len(r.Rooms) != 1 || !r.Rooms[0].Joined() {
		t.Errorf("reconnected %+v", r)
	}
	nextAs[*Event](t, s)
}

func TestAnOutageIsOneDisconnectedHoweverManyAttemptsItTakes(t *testing.T) {
	fs := newFakeServer(t, func(attempt int32) int {
		if attempt == 2 {
			return http.StatusServiceUnavailable
		}
		return 0
	})
	s, _, c := dialTest(t, fs)
	joinAll(t, s, c, "trades.mint.A")
	c.closeAsGolden(t, "close.restarting")
	opened := fs.accept(t)
	opened.send(t, welcomeFrame(t, nil))
	opened.expect(t, "join")
	_ = opened.ws.CloseNow()
	last := fs.accept(t)
	last.send(t, welcomeFrame(t, nil))
	m := last.expect(t, "join")
	last.send(t, joinedReply(m.ID, m.Rooms, nil))
	last.send(t, goldenNamed(t, "event.trade"))

	d := nextAs[*Disconnected](t, s)
	r := nextAs[*Reconnected](t, s)
	if d.Cause.Status != statusGoingAway || r.Cause != d.Cause || r.Attempts != 3 {
		t.Errorf("disconnected by %v, then reconnected after %v in %d attempts", d.Cause, r.Cause, r.Attempts)
	}
	nextAs[*Event](t, s)
}

func TestADisconnectedIsDeliveredWithTheBufferFullAndNeverCounts(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs, WithBuffer(2))
	c.send(t, probe(0))
	c.send(t, probe(1))
	c.closeAsGolden(t, "close.restarting")
	c2 := fs.accept(t)
	if ev := nextAs[*Event](t, s); string(ev.Raw) != `{"n":0}` {
		t.Fatalf("event %s", ev.Raw)
	}
	c2.send(t, welcomeFrame(t, nil))
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := c2.ws.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if ev := nextAs[*Event](t, s); string(ev.Raw) != `{"n":1}` {
		t.Fatalf("event %s", ev.Raw)
	}
	reconnected(t, s)
	c2.send(t, probe(2))
	if ev := nextAs[*Event](t, s); string(ev.Raw) != `{"n":2}` {
		t.Fatalf("event %s", ev.Raw)
	}
}

func TestEveryReconnectNamesTheConnectionItFollows(t *testing.T) {
	const firstID, secondID = "0190c3a2-7d1e-7c4b-9f2a-000000000001", "0190c3a2-7d1e-7c4b-9f2a-000000000002"
	fs := newFakeServer(t, nil)
	s, _, c := dialWelcomed(t, fs, welcomeFrame(t, func(w *Welcome) { w.ConnectionID = firstID }), WithTiming())
	if c.query.Has("replaces") || c.query.Get("timing") != "1" {
		t.Fatalf("the first connection's query is %v", c.query)
	}
	_ = c.ws.CloseNow()
	refused := fs.accept(t)
	refused.closeAsGolden(t, "error.fatal.STREAM_LIMIT")
	accepted := fs.accept(t)
	accepted.send(t, welcomeFrame(t, func(w *Welcome) { w.ConnectionID = secondID }))
	if r := reconnected(t, s); r.Attempts != 2 || r.Welcome.ConnectionID != secondID {
		t.Fatalf("reconnected %+v", r)
	}
	for _, attempt := range []*fakeConn{refused, accepted} {
		if got := attempt.query.Get("replaces"); got != firstID || attempt.query.Get("timing") != "1" {
			t.Errorf("a reconnect's query is %v, want replaces=%s beside timing=1", attempt.query, firstID)
		}
	}
	accepted.closeAsGolden(t, "close.restarting")
	if got := fs.accept(t).query.Get("replaces"); got != secondID {
		t.Errorf("the next reconnect named %q, want the connection it follows, %s", got, secondID)
	}
}

func TestA5xxBeforeTheUpgradeIsRetriedAndAnotherStatusEndsTheStream(t *testing.T) {
	answering := func(status int) *fakeServer {
		return newFakeServer(t, func(attempt int32) int {
			if attempt == 2 {
				return status
			}
			return 0
		})
	}

	busy := answering(http.StatusServiceUnavailable)
	s, _, c := dialTest(t, busy)
	_ = c.ws.CloseNow()
	busy.accept(t).send(t, welcomeFrame(t, nil))
	if r := reconnected(t, s); r.Cause.Status != statusAbnormal || r.Attempts != 2 {
		t.Errorf("reconnected %+v cause %v, want the second attempt after a 503", r, r.Cause)
	}

	refusing := answering(http.StatusBadRequest)
	s, _, c = dialTest(t, refusing)
	_ = c.ws.CloseNow()
	nextAs[*Disconnected](t, s)
	var he *HandshakeError
	if err := ended(t, s); !errors.As(err, &he) || he.StatusCode != http.StatusBadRequest {
		t.Fatalf("the stream ended with %v, want the 400 the upgrade answered", err)
	}
}

func TestTheSDKWaitsAtLeastFiveSecondsAfterA1012To1014CloseOrA429(t *testing.T) {
	for status, closeIt := range map[int]func(*testing.T, *fakeConn){
		statusServiceRestart: func(_ *testing.T, c *fakeConn) { c.closeWith(statusServiceRestart, "service restart") },
		statusTryAgain:       func(t *testing.T, c *fakeConn) { c.closeAsGolden(t, "close.capacity") },
		statusBadGateway:     func(_ *testing.T, c *fakeConn) { c.closeWith(statusBadGateway, "bad gateway") },
	} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			fs := newFakeServer(t, func(attempt int32) int {
				if attempt == 2 {
					return http.StatusTooManyRequests
				}
				return 0
			})
			s, rec, c := dialTest(t, fs)
			closeIt(t, c)
			fs.accept(t).send(t, welcomeFrame(t, nil))
			r := reconnected(t, s)
			if r.Cause.Status != status || r.Attempts != 2 {
				t.Errorf("reconnected %+v cause %v", r, r.Cause)
			}
			slept := rec.all()
			if len(slept) != 2 {
				t.Fatalf("slept %v", slept)
			}
			for _, d := range slept {
				if d < busyFloor {
					t.Errorf("slept %v after a %d or a 429, want at least %v", d, status, busyFloor)
				}
			}
		})
	}
}

type fakeClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.at = c.at.Add(d)
	c.mu.Unlock()
}

func withClock(clock *fakeClock) Option {
	return func(cfg *config) {
		sleep := cfg.sleep
		cfg.now = clock.now
		cfg.sleep = func(ctx context.Context, d time.Duration) error {
			clock.advance(d)
			return sleep(ctx, d)
		}
	}
}

func TestAStreamLimitAfterADropIsRetriedWhileTheDeadConnectionMayHoldTheSlot(t *testing.T) {
	const pingInterval = 25 * time.Second
	dialDropped := func(t *testing.T) (*Stream, *recorder, *fakeServer, *fakeClock) {
		t.Helper()
		clock := &fakeClock{at: time.Unix(1_800_000_000, 0)}
		fs := newFakeServer(t, nil)
		welcome := welcomeFrame(t, func(w *Welcome) { w.Limits.PingIntervalMS = pingInterval.Milliseconds() })
		s, rec, c := dialWelcomed(t, fs, welcome, withClock(clock))
		_ = c.ws.CloseNow()
		return s, rec, fs, clock
	}

	t.Run("until the slot is free", func(t *testing.T) {
		s, rec, fs, _ := dialDropped(t)
		fs.accept(t).closeAsGolden(t, "error.fatal.STREAM_LIMIT")
		fs.accept(t).send(t, welcomeFrame(t, nil))
		r := reconnected(t, s)
		if r.Cause.Status != statusAbnormal || r.Attempts != 2 {
			t.Errorf("reconnected %+v cause %v", r, r.Cause)
		}
		if slept := rec.all(); len(slept) != 2 || slept[1] < busyFloor {
			t.Errorf("slept %v, want at least %v after the 4004", slept, busyFloor)
		}
	})

	t.Run("until the dead connection must be gone", func(t *testing.T) {
		s, rec, fs, clock := dialDropped(t)
		deadline := clock.now().Add(pingInterval + serverPingTimeout)
		var tried []time.Time
		for over := false; !over; {
			select {
			case c := <-fs.conns:
				tried = append(tried, clock.now())
				c.closeAsGolden(t, "error.fatal.STREAM_LIMIT")
			case <-s.done:
				over = true
			case <-time.After(testTimeout):
				t.Fatal("the stream neither reconnected nor ended")
			}
		}
		if d := nextAs[*Disconnected](t, s); d.Cause.Status != statusAbnormal {
			t.Errorf("disconnected by %v", d.Cause)
		}
		var ce *CloseError
		if err := ended(t, s); !errors.As(err, &ce) || ce.Status != statusStreamLimit || ce.Code != CodeStreamLimit {
			t.Fatalf("got %v, want the 4004 STREAM_LIMIT", err)
		}
		if len(tried) < 3 {
			t.Fatalf("%d attempts", len(tried))
		}
		for _, at := range tried[:len(tried)-1] {
			if !at.Before(deadline) {
				t.Errorf("a 4004 at %v was retried past the deadline", at.Sub(deadline))
			}
		}
		if last := tried[len(tried)-1]; last.Before(deadline) {
			t.Errorf("the stream ended %v before the deadline", deadline.Sub(last))
		}
		for _, d := range rec.all()[1:] {
			if d < busyFloor {
				t.Errorf("slept %v after a 4004, want at least %v", d, busyFloor)
			}
		}
	})
}

func TestAStreamLimitOnDialOrAfterAServerCloseEndsTheStream(t *testing.T) {
	refusing := newFakeServer(t, nil)
	cfg, _ := testConfig(refusing.url())
	done := make(chan error, 1)
	go func() {
		_, err := dial(context.Background(), testToken, cfg)
		done <- err
	}()
	refusing.accept(t).closeAsGolden(t, "error.fatal.STREAM_LIMIT")
	var ce *CloseError
	if err := <-done; !errors.As(err, &ce) || ce.Status != statusStreamLimit {
		t.Fatalf("dial got %v, want the 4004", err)
	}

	fs := newFakeServer(t, nil)
	s, rec, c := dialTest(t, fs)
	c.closeAsGolden(t, "close.restarting")
	fs.accept(t).closeAsGolden(t, "error.fatal.STREAM_LIMIT")
	if d := nextAs[*Disconnected](t, s); d.Cause.Status != statusGoingAway {
		t.Errorf("disconnected by %v", d.Cause)
	}
	if err := ended(t, s); !errors.As(err, &ce) || ce.Status != statusStreamLimit || ce.Code != CodeStreamLimit {
		t.Fatalf("got %v, want the 4004 STREAM_LIMIT", err)
	}
	if n := fs.attempts.Load(); n != 2 || len(rec.all()) != 1 {
		t.Errorf("%d connections and %v of backoff, want one reconnect", n, rec.all())
	}
}

func TestAnUpgradeRefusedWithTheAPIsErrorUnwrapsToTheRESTClientsError(t *testing.T) {
	refuse := func(t *testing.T, status int, body string) error {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		cfg, _ := testConfig("ws" + strings.TrimPrefix(srv.URL, "http") + "/")
		_, err := dial(context.Background(), testToken, cfg)
		var he *HandshakeError
		if !errors.As(err, &he) || he.StatusCode != status {
			t.Fatalf("got %v, want a HandshakeError %d", err, status)
		}
		return err
	}

	err := refuse(t, http.StatusForbidden, `{"error":"api token lacks the stream:read scope"}`)
	var scope *pulsight.MissingScopeError
	if !errors.As(err, &scope) || scope.Message != "api token lacks the stream:read scope" {
		t.Errorf("a 403 with the API's error: %v", err)
	}
	if !strings.Contains(err.Error(), "stream:read") {
		t.Errorf("the error %q does not carry the server's message", err)
	}

	err = refuse(t, http.StatusUnauthorized, `{"error":"invalid api token"}`)
	var api *pulsight.APIError
	if !errors.As(err, &api) || api.StatusCode != http.StatusUnauthorized {
		t.Errorf("a 401 with the API's error: %v", err)
	}

	for status, body := range map[int]string{
		http.StatusForbidden:    "<html>blocked at the edge</html>",
		http.StatusUnauthorized: "",
		http.StatusNotFound:     `{"error":"not found"}`,
	} {
		if inner := errors.Unwrap(refuse(t, status, body)); inner != nil {
			t.Errorf("HTTP %d %q maps to %v", status, body, inner)
		}
	}
}

func TestBackoffDoublesToItsCapWithJitter(t *testing.T) {
	low := func(int64) int64 { return 0 }
	high := func(n int64) int64 { return n - 1 }
	for attempt, base := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second} {
		if lo, hi := backoff(attempt, false, low), backoff(attempt, false, high); lo != base/2 || hi != base {
			t.Errorf("attempt %d: %v..%v, want %v..%v", attempt, lo, hi, base/2, base)
		}
		if lo := backoff(attempt, true, low); lo < busyFloor {
			t.Errorf("attempt %d when busy: %v", attempt, lo)
		}
	}
}

var fatalCloses = map[string]struct {
	status int
	code   Code
	rest   func(error) bool
}{
	"error.fatal.MISSING_SCOPE": {4003, CodeMissingScope, func(err error) bool {
		var e *pulsight.MissingScopeError
		return errors.As(err, &e)
	}},
	"error.fatal.CREDIT_EXHAUSTED": {4005, CodeCreditExhausted, func(err error) bool {
		var e *pulsight.CreditExhaustedError
		return errors.As(err, &e)
	}},
	"error.fatal.RATE_LIMITED": {4010, CodeRateLimited, func(err error) bool {
		var e *pulsight.RateLimitedError
		return errors.As(err, &e)
	}},
	"error.fatal.STREAM_LIMIT":   {4004, CodeStreamLimit, nil},
	"error.fatal.PROTOCOL_ERROR": {4009, CodeProtocolError, nil},
	"error.fatal.EGRESS_LIMIT":   {4012, CodeEgressLimit, nil},
	"error.fatal.REPLACED":       {4013, CodeReplaced, nil},
	"error.fatal.MONTHLY_CAP":    {4006, CodeMonthlyCap, nil},
	"close.message_too_big":      {1009, "", nil},
}

func TestAFatalCloseEndsTheStreamWithItsTypedError(t *testing.T) {
	for name, want := range fatalCloses {
		t.Run(name, func(t *testing.T) {
			fs := newFakeServer(t, nil)
			s, rec, c := dialTest(t, fs)
			c.send(t, goldenNamed(t, "event.trade"))
			c.closeAsGolden(t, name)
			if _, ok := next(t, s).(*Event); !ok {
				t.Fatal("the messages before the close are delivered first")
			}
			err := ended(t, s)
			var ce *CloseError
			if !errors.As(err, &ce) || ce.Status != want.status || ce.Code != want.code {
				t.Fatalf("got %v, want %d %s", err, want.status, want.code)
			}
			if want.rest != nil && !want.rest(err) {
				t.Errorf("%v does not unwrap to the REST client's error", err)
			}
			if n := fs.attempts.Load(); n != 1 || len(rec.all()) != 0 {
				t.Errorf("%d connections and %v of backoff after a fatal close", n, rec.all())
			}
		})
	}
}

func TestAFatalErrorWhoseCloseIsLostStillEndsTheStreamWithItsTypedError(t *testing.T) {
	for name, want := range fatalCloses {
		if want.code == "" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			fs := newFakeServer(t, nil)
			s, rec, c := dialTest(t, fs)
			c.send(t, goldenNamed(t, "event.trade"))
			c.send(t, goldenNamed(t, name))
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
			defer cancel()
			if err := c.ws.Ping(ctx); err != nil {
				t.Fatal(err)
			}
			_ = c.ws.CloseNow()
			if _, ok := next(t, s).(*Event); !ok {
				t.Fatal("the messages before the error are delivered first")
			}
			err := ended(t, s)
			var ce *CloseError
			if !errors.As(err, &ce) || ce.Status != want.status || ce.Code != want.code {
				t.Fatalf("got %v, want %d %s", err, want.status, want.code)
			}
			if want.rest != nil && !want.rest(err) {
				t.Errorf("%v does not unwrap to the REST client's error", err)
			}
			if n := fs.attempts.Load(); n != 1 || len(rec.all()) != 0 {
				t.Errorf("%d connections and %v of backoff after a fatal error", n, rec.all())
			}
		})
	}
}

func TestALeaveLetsGoOfItsRoomsAtOnceSoADropBeforeTheAnswerDoesNotRejoinThem(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	joinAll(t, s, c, "trades.mint.A", "trades.mint.B")
	left := make(chan error, 1)
	go func() { left <- s.Leave(context.Background(), "trades.mint.A") }()
	if m := c.expect(t, "leave"); !slices.Equal(m.Rooms, []string{"trades.mint.A"}) {
		t.Fatalf("left %v", m.Rooms)
	}
	held := func() []string {
		var names []string
		for _, r := range s.Rooms() {
			names = append(names, r.Name)
		}
		return names
	}
	if names := held(); !slices.Equal(names, []string{"trades.mint.B"}) {
		t.Fatalf("holding %v while the leave is unanswered", names)
	}
	_ = c.ws.CloseNow()
	select {
	case err := <-left:
		if err != nil {
			t.Fatalf("the leave failed with %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("the leave did not return after the drop")
	}
	c2 := fs.accept(t)
	c2.send(t, welcomeFrame(t, nil))
	m := c2.expect(t, "join")
	if !slices.Equal(m.Rooms, []string{"trades.mint.B"}) {
		t.Fatalf("the rejoin names %v", m.Rooms)
	}
	c2.send(t, joinedReply(m.ID, m.Rooms, nil))
	if r := reconnected(t, s); len(r.Rooms) != 1 || r.Rooms[0].Room != "trades.mint.B" {
		t.Errorf("reconnected %+v", r.Rooms)
	}
	if names := held(); !slices.Equal(names, []string{"trades.mint.B"}) {
		t.Errorf("holding %v after the rejoin", names)
	}
}

func eventOfSize(n int) string {
	const head, tail = `{"type":"event","room":"r","kind":"probe","data":"`, `"}`
	return head + strings.Repeat("a", n-len(head)-len(tail)) + tail
}

func TestAMessagePastTheReadBoundEndsTheStream(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, rec, c := dialTest(t, fs)
	c.send(t, eventOfSize(readLimit))
	if e := nextAs[*Event](t, s); e.Kind != "probe" {
		t.Fatalf("the message at the bound arrived as %+v", e)
	}
	c.send(t, eventOfSize(readLimit+1))
	var ce *CloseError
	if err := ended(t, s); !errors.As(err, &ce) || ce.Status != 1009 || ce.Reason != "a message exceeded the SDK's read bound of 16777216 bytes" {
		t.Fatalf("ended with %v, want a final 1009 naming the read bound", err)
	}
	if n := fs.attempts.Load(); n != 1 {
		t.Fatalf("%d connections, want no reconnect", n)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.sleeps) != 0 {
		t.Fatalf("backed off %v", rec.sleeps)
	}
}

func TestFallingBehindEndsTheStreamWithoutDroppingAMessage(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs, WithBuffer(4))
	for i := range 5 {
		c.send(t, probe(i))
	}
	select {
	case <-s.done:
	case <-time.After(testTimeout):
		t.Fatal("the stream did not end")
	}
	for i := range 4 {
		ev := nextAs[*Event](t, s)
		if want := fmt.Sprintf(`{"n":%d}`, i); string(ev.Raw) != want {
			t.Fatalf("event %d is %s", i, ev.Raw)
		}
	}
	var overflow *BufferOverflowError
	if _, err := s.Next(context.Background()); !errors.As(err, &overflow) || overflow.Capacity != 4 {
		t.Fatalf("got %v, want a BufferOverflowError of 4", err)
	}
	if status := c.closeStatus(t); status != websocket.StatusNormalClosure {
		t.Errorf("closed with %d", status)
	}
}

func TestClockOffsetComesFromTheSDKsOwnPings(t *testing.T) {
	const skew = 2 * time.Second
	fs := newFakeServer(t, nil)
	s, _, c := dialWelcomed(t, fs, welcomeFrame(t, func(w *Welcome) { w.Timing = true }), WithTiming())
	if _, ok := s.ClockOffset(); ok {
		t.Fatal("an offset before any pong")
	}
	pong := func(m clientMsg, t0 int64) string {
		recv := time.Now().Add(skew).UnixMicro()
		return fmt.Sprintf(`{"type":"pong","id":%q,"t0_us":%d,"recv_us":%d,"send_us":%d,"slot":1}`, m.ID, t0, recv, recv+50)
	}
	first := c.expect(t, "ping")
	if first.ID == "" || first.T0US == 0 {
		t.Fatalf("ping %+v", first)
	}
	c.send(t, pong(first, first.T0US+1))
	second := c.expect(t, "ping")
	if _, ok := s.ClockOffset(); ok {
		t.Fatal("a pong that does not echo the ping's t0 was measured")
	}
	c.send(t, pong(second, second.T0US))
	deadline := time.Now().Add(testTimeout)
	for {
		off, ok := s.ClockOffset()
		if ok {
			if diff := (off.Offset - skew).Abs(); diff > off.Uncertainty+time.Millisecond {
				t.Errorf("offset %v ± %v, want %v", off.Offset, off.Uncertainty, skew)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no offset was measured")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestServerPingsAreAnswered(t *testing.T) {
	fs := newFakeServer(t, nil)
	_, _, c := dialTest(t, fs)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := c.ws.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

type pacer struct {
	asked   chan time.Duration
	release chan struct{}
}

func newPacer() *pacer {
	return &pacer{asked: make(chan time.Duration, 16), release: make(chan struct{})}
}

func (p *pacer) pulse(ctx context.Context, d time.Duration) error {
	p.asked <- d
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *pacer) await(t *testing.T, want time.Duration) {
	t.Helper()
	select {
	case d := <-p.asked:
		if d != want {
			t.Fatalf("the heartbeat waited %v, want %v", d, want)
		}
	case <-time.After(testTimeout):
		t.Fatalf("the heartbeat did not wait %v", want)
	}
}

func (p *pacer) fire(t *testing.T) {
	t.Helper()
	select {
	case p.release <- struct{}{}:
	case <-time.After(testTimeout):
		t.Fatal("the heartbeat was not waiting")
	}
}

func withPacer(p *pacer) Option { return func(cfg *config) { cfg.pulse = p.pulse } }

func heartbeatPing(t *testing.T, p *pacer, c *fakeConn) clientMsg {
	t.Helper()
	p.await(t, heartbeatInterval)
	p.fire(t)
	ping := c.expect(t, "ping")
	if ping.ID == "" || ping.T0US == 0 {
		t.Fatalf("ping %+v", ping)
	}
	p.await(t, heartbeatTimeout)
	return ping
}

func pongTo(ping clientMsg, skew time.Duration) string {
	recv := time.Now().Add(skew).UnixMicro()
	return fmt.Sprintf(`{"type":"pong","id":%q,"t0_us":%d,"recv_us":%d,"send_us":%d,"slot":1}`, ping.ID, ping.T0US, recv, recv+50)
}

func readUpTo(t *testing.T, c *fakeConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := c.ws.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func stillUp(t *testing.T, p *pacer, fs *fakeServer) {
	t.Helper()
	p.await(t, heartbeatInterval-heartbeatTimeout)
	if n := fs.attempts.Load(); n != 1 {
		t.Fatalf("%d connections, want the first one still up", n)
	}
}

func TestASilentConnectionIsADropOnceTheHeartbeatTimesOut(t *testing.T) {
	fs := newFakeServer(t, nil)
	p := newPacer()
	s, _, c := dialTest(t, fs, withPacer(p))
	first := s.Welcome().ConnectionID
	heartbeatPing(t, p, c)
	p.fire(t)
	p.await(t, readerTurn)
	p.fire(t)
	d := nextAs[*Disconnected](t, s)
	if d.Cause.Status != statusAbnormal || !errors.Is(d.Cause, errSilent) {
		t.Fatalf("dropped with %v, want a 1006 for the silence", d.Cause)
	}
	if status := c.closeStatus(t); status != -1 {
		t.Errorf("the silent connection closed with %d, want no close frame", status)
	}
	refused := fs.accept(t)
	refused.closeAsGolden(t, "error.fatal.STREAM_LIMIT")
	c2 := fs.accept(t)
	for _, attempt := range []*fakeConn{refused, c2} {
		if got := attempt.query.Get("replaces"); got != first {
			t.Errorf("reconnected replacing %q, want %q", got, first)
		}
	}
	c2.send(t, welcomeFrame(t, nil))
	if r := nextAs[*Reconnected](t, s); r.Cause != d.Cause || r.Attempts != 2 {
		t.Errorf("reconnected after %v in %d attempts", r.Cause, r.Attempts)
	}
}

func TestEventsKeepAConnectionUpWhileItsPongIsWithheld(t *testing.T) {
	fs := newFakeServer(t, nil)
	p := newPacer()
	s, _, c := dialTest(t, fs, withPacer(p))
	heartbeatPing(t, p, c)
	c.send(t, probe(1))
	if e := nextAs[*Event](t, s); string(e.Raw) != `{"n":1}` {
		t.Fatalf("event %s", e.Raw)
	}
	p.fire(t)
	stillUp(t, p, fs)
	p.fire(t)
	c.expect(t, "ping")
}

func TestAPongInTimeKeepsTheConnectionUp(t *testing.T) {
	fs := newFakeServer(t, nil)
	p := newPacer()
	_, _, c := dialTest(t, fs, withPacer(p))
	ping := heartbeatPing(t, p, c)
	c.send(t, pongTo(ping, 0))
	readUpTo(t, c)
	p.fire(t)
	stillUp(t, p, fs)
}

func TestALateVerdictGivesTheMessagesStillArrivingTheirTurn(t *testing.T) {
	fs := newFakeServer(t, nil)
	p := newPacer()
	s, _, c := dialTest(t, fs, withPacer(p))
	heartbeatPing(t, p, c)
	p.fire(t)
	p.await(t, readerTurn)
	c.send(t, probe(1))
	if e := nextAs[*Event](t, s); string(e.Raw) != `{"n":1}` {
		t.Fatalf("event %s", e.Raw)
	}
	p.fire(t)
	stillUp(t, p, fs)
}

func TestTheHeartbeatsPongsFeedTheClockOffsetOnlyWithTiming(t *testing.T) {
	const skew = 2 * time.Second
	t.Run("without timing", func(t *testing.T) {
		fs := newFakeServer(t, nil)
		p := newPacer()
		s, _, c := dialTest(t, fs, withPacer(p))
		ping := heartbeatPing(t, p, c)
		c.send(t, pongTo(ping, skew))
		readUpTo(t, c)
		p.fire(t)
		stillUp(t, p, fs)
		if off, ok := s.ClockOffset(); ok {
			t.Fatalf("an offset of %v without timing", off.Offset)
		}
	})
	t.Run("with timing", func(t *testing.T) {
		fs := newFakeServer(t, nil)
		p := newPacer()
		s, _, c := dialWelcomed(t, fs, welcomeFrame(t, func(w *Welcome) { w.Timing = true }), WithTiming(), withPacer(p))
		for range timingBurst {
			burst := c.expect(t, "ping")
			burst.T0US++
			c.send(t, pongTo(burst, skew))
		}
		ping := heartbeatPing(t, p, c)
		if _, ok := s.ClockOffset(); ok {
			t.Fatal("a pong that does not echo its ping's t0 was measured")
		}
		c.send(t, pongTo(ping, skew))
		deadline := time.Now().Add(testTimeout)
		for {
			if off, ok := s.ClockOffset(); ok {
				if diff := (off.Offset - skew).Abs(); diff > off.Uncertainty+time.Millisecond {
					t.Errorf("offset %v ± %v, want %v", off.Offset, off.Uncertainty, skew)
				}
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the heartbeat's pong was not measured")
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

func TestLeaveStopsRejoiningTheRoom(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	joinAll(t, s, c, "trades.mint.A", "price.mint.A")
	done := make(chan error, 1)
	go func() { done <- s.Leave(context.Background(), "price.mint.A") }()
	m := c.expect(t, "leave")
	c.send(t, fmt.Sprintf(`{"type":"left","id":%q,"rooms":["price.mint.A"]}`, m.ID))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.closeAsGolden(t, "close.restarting")
	c2 := fs.accept(t)
	c2.send(t, welcomeFrame(t, nil))
	if m := c2.expect(t, "join"); !slices.Equal(m.Rooms, []string{"trades.mint.A"}) {
		t.Fatalf("rejoined %v", m.Rooms)
	}
}

func TestAJoinWhileReconnectingWaitsForTheRejoin(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, rec, c := dialTest(t, fs)
	joinAll(t, s, c, "trades.mint.A")
	c.closeAsGolden(t, "close.restarting")
	<-rec.slept
	done := make(chan []RoomResult, 1)
	go func() {
		rooms, err := s.Join(context.Background(), "price.mint.A")
		if err != nil {
			t.Error(err)
		}
		done <- rooms
	}()
	c2 := fs.accept(t)
	c2.send(t, welcomeFrame(t, nil))
	rejoin := c2.expect(t, "join")
	if !slices.Equal(rejoin.Rooms, []string{"trades.mint.A"}) {
		t.Fatalf("the rejoin carries %v", rejoin.Rooms)
	}
	c2.send(t, joinedReply(rejoin.ID, rejoin.Rooms, nil))
	join := c2.expect(t, "join")
	c2.send(t, joinedReply(join.ID, join.Rooms, nil))
	if rooms := <-done; len(rooms) != 1 || !rooms[0].Joined() {
		t.Fatalf("joined %+v", rooms)
	}
	reconnected(t, s)
}

func TestAJoinTheConnectionDropsBeforeAnsweringIsNotHeld(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	done := make(chan error, 1)
	go func() {
		_, err := s.Join(context.Background(), "trades.mint.A")
		done <- err
	}()
	c.expect(t, "join")
	c.closeAsGolden(t, "close.restarting")
	if err := <-done; !errors.Is(err, ErrDisconnected) {
		t.Fatalf("got %v, want ErrDisconnected", err)
	}
	c2 := fs.accept(t)
	c2.send(t, welcomeFrame(t, nil))
	if r := reconnected(t, s); len(r.Rooms) != 0 {
		t.Errorf("rejoined %+v", r.Rooms)
	}
	if got := s.Rooms(); len(got) != 0 {
		t.Errorf("held %+v", got)
	}
}

func TestCloseEndsTheStream(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Next(context.Background()); !errors.Is(err, ErrClosed) {
		t.Errorf("next after close: %v", err)
	}
	if _, err := s.Join(context.Background(), "arbs"); !errors.Is(err, ErrClosed) {
		t.Errorf("join after close: %v", err)
	}
	if status := c.closeStatus(t); status != websocket.StatusNormalClosure {
		t.Errorf("closed with %d", status)
	}
	if n := fs.attempts.Load(); n != 1 {
		t.Errorf("%d connections", n)
	}
}

func TestRoomsKeepTheirJoinOrderAcrossJoinRefusalLeaveAndRejoin(t *testing.T) {
	fs := newFakeServer(t, nil)
	s, _, c := dialTest(t, fs)
	held := func() []string {
		var names []string
		for _, r := range s.Rooms() {
			names = append(names, r.Name)
		}
		return names
	}
	joinAll(t, s, c, "a", "b", "c")
	if got := held(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("holding %v", got)
	}

	done := make(chan error, 1)
	go func() {
		_, err := s.Join(context.Background(), "d", "b", "d", "e")
		done <- err
	}()
	m := c.expect(t, "join")
	if !slices.Equal(m.Rooms, []string{"d", "b", "e"}) {
		t.Fatalf("joined %v, want a room named twice sent once, where first named", m.Rooms)
	}
	c.send(t, joinedReply(m.ID, []string{"d", "b"}, map[string]Code{"e": CodeRoomLimit}))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := held(); !slices.Equal(got, []string{"a", "b", "c", "d"}) {
		t.Fatalf("holding %v after a join that named b again and was refused e", got)
	}

	go func() { done <- s.Leave(context.Background(), "b") }()
	m = c.expect(t, "leave")
	c.send(t, fmt.Sprintf(`{"type":"left","id":%q,"rooms":["b"]}`, m.ID))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	joinAll(t, s, c, "b")
	if got := held(); !slices.Equal(got, []string{"a", "c", "d", "b"}) {
		t.Fatalf("holding %v after leaving b and joining it again", got)
	}

	c.closeAsGolden(t, "close.restarting")
	c2 := fs.accept(t)
	c2.send(t, welcomeFrame(t, nil))
	m = c2.expect(t, "join")
	if !slices.Equal(m.Rooms, []string{"a", "c", "d", "b"}) {
		t.Fatalf("rejoined %v", m.Rooms)
	}
	c2.send(t, joinedReply(m.ID, []string{"a", "d", "b"}, map[string]Code{"c": CodeRoomLimit}))
	r := reconnected(t, s)
	var outcome []string
	for _, room := range r.Rooms {
		outcome = append(outcome, fmt.Sprintf("%s:%v", room.Room, room.Joined()))
	}
	if !slices.Equal(outcome, []string{"a:true", "c:false", "d:true", "b:true"}) {
		t.Fatalf("reconnected %v", outcome)
	}
	if got := held(); !slices.Equal(got, []string{"a", "d", "b"}) {
		t.Fatalf("holding %v after the rejoin", got)
	}
}
