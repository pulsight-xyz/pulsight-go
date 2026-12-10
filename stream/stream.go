package stream

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultURL is the Datastream endpoint.
const DefaultURL = "wss://stream.pulsight.xyz/"

const defaultBuffer = 4096

type config struct {
	url         string
	timing      bool
	compression bool
	buffer      int
	httpClient  *http.Client
	now         func() time.Time
	sleep       func(context.Context, time.Duration) error
	pulse       func(context.Context, time.Duration) error
	jitter      func(int64) int64
}

// Option configures Dial.
type Option func(*config)

// WithURL connects to u instead of DefaultURL.
func WithURL(u string) Option { return func(c *config) { c.url = u } }

// WithTiming opens the stream with timing=1: every event carries its Timing, and the stream
// measures the server's clock against this host's from its own pings (ClockOffset).
func WithTiming() Option { return func(c *config) { c.timing = true } }

// WithCompression offers permessage-deflate when enabled, the default, and nothing otherwise.
// Compression changes nothing the caller receives, and metering counts uncompressed bytes.
func WithCompression(enabled bool) Option { return func(c *config) { c.compression = enabled } }

// WithBuffer sets how many messages the stream holds for Next, 4096 by default, besides the
// Disconnected messages, which never count. A caller that falls further behind ends the stream
// with a BufferOverflowError.
func WithBuffer(messages int) Option {
	return func(c *config) {
		if messages > 0 {
			c.buffer = messages
		}
	}
}

// WithHTTPClient dials through client.
func WithHTTPClient(client *http.Client) Option { return func(c *config) { c.httpClient = client } }

// Room is a room the stream holds.
type Room struct {
	Name  string
	Class Class
	// Kind is the kind of the room's events, empty when the server did not name it.
	Kind Kind
}

// Refusal is the server's reason for refusing a room.
type Refusal struct {
	Code    Code
	Message string
}

// RoomResult is one room's outcome of a Join, or of the rejoin after a reconnect.
type RoomResult struct {
	Room string
	// Class and Kind describe a joined room; Kind is empty when the server did not name it.
	Class Class
	Kind  Kind
	// From is the position of the last event of the room's source the server had handled
	// before the room went live, nil when unknown.
	From *Position
	// Refusal is why the room was refused, nil when it was joined.
	Refusal *Refusal
}

// Joined reports whether the room was joined.
func (r RoomResult) Joined() bool { return r.Refusal == nil }

// Stream is an open Datastream connection that reconnects by itself. Its methods are safe
// for concurrent use; Next is meant for one reader.
type Stream struct {
	cfg    config
	token  string
	url    *url.URL
	ctx    context.Context
	cancel context.CancelFunc

	inbox chan Message
	done  chan struct{}
	err   error
	sent  uint64
	drops []uint64

	closing   atomic.Bool
	closeOnce sync.Once

	mu      sync.Mutex
	live    *session
	ready   *session
	readyCh chan struct{}
	welcome Welcome
	held    map[string]*list.Element
	order   list.List
	calls   map[string]*call
	seq     uint64
	clock   clockEstimator

	attempt int
}

// Dial opens a stream with an api token carrying the stream:read scope. It makes one attempt
// and returns its failure: a *HandshakeError when the server answered the upgrade with an
// HTTP status, a *CloseError when it refused the connection, or the transport error. Once
// open, the stream reconnects by itself.
func Dial(ctx context.Context, apiToken string, opts ...Option) (*Stream, error) {
	cfg := config{
		url:         DefaultURL,
		compression: true,
		buffer:      defaultBuffer,
		now:         time.Now,
		sleep:       sleep,
		pulse:       sleep,
		jitter:      rand.Int64N,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return dial(ctx, apiToken, cfg)
}

func dial(ctx context.Context, apiToken string, cfg config) (*Stream, error) {
	u, err := streamURL(cfg.url, cfg.timing)
	if err != nil {
		return nil, err
	}
	s := &Stream{
		cfg:     cfg,
		token:   apiToken,
		url:     u,
		inbox:   make(chan Message, 2*cfg.buffer+1),
		done:    make(chan struct{}),
		readyCh: make(chan struct{}),
		calls:   map[string]*call{},
		held:    map[string]*list.Element{},
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	sess, err := s.connect(ctx, "")
	if err != nil {
		s.cancel()
		return nil, err
	}
	s.mu.Lock()
	s.live = sess
	s.mu.Unlock()
	s.markReady(sess)
	go s.run(sess)
	return s, nil
}

func streamURL(raw string, timing bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("pulsight stream: the URL does not parse: %w", err)
	}
	switch u.Scheme {
	case "ws", "wss", "http", "https":
	default:
		return nil, fmt.Errorf("pulsight stream: the URL's scheme is %q, not wss", u.Scheme)
	}
	if timing {
		q := u.Query()
		q.Set("timing", "1")
		u.RawQuery = q.Encode()
	}
	return u, nil
}

func (s *Stream) dialURL(replaces string) string {
	u := *s.url
	if replaces != "" {
		q := u.Query()
		q.Set("replaces", replaces)
		u.RawQuery = q.Encode()
	}
	return u.String()
}

// Welcome returns the welcome of the stream's connection, the last one while it reconnects.
func (s *Stream) Welcome() Welcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.welcome
}

// Rooms returns the rooms the stream holds, in the order they were joined. The stream
// rejoins them after a reconnect.
func (s *Stream) Rooms() []Room {
	s.mu.Lock()
	defer s.mu.Unlock()
	rooms := make([]Room, 0, len(s.held))
	for e := s.order.Front(); e != nil; e = e.Next() {
		rooms = append(rooms, e.Value.(Room))
	}
	return rooms
}

// ClockOffset returns the server's clock against this host's, measured on the current
// connection of a stream opened WithTiming; false until a measurement exists.
func (s *Stream) ClockOffset() (ClockOffset, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.clock.best()
}

// Next returns the next message: *Event, *Gap, *Usage, *RoomDropped, *Disconnected,
// *Reconnected or *Unknown. Once the stream has ended it returns the messages still buffered, then the error
// that ended it: a *CloseError, a *HandshakeError or a *BufferOverflowError. After Close it
// returns ErrClosed.
func (s *Stream) Next(ctx context.Context) (Message, error) {
	if s.closing.Load() {
		return nil, ErrClosed
	}
	select {
	case m := <-s.inbox:
		return m, nil
	default:
	}
	select {
	case m := <-s.inbox:
		return m, nil
	case <-s.done:
		select {
		case m := <-s.inbox:
			return m, nil
		default:
			return nil, s.terminal()
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Join joins rooms and returns each one's outcome in the order given, duplicates removed:
// joined with its class and kind, or refused with its code. A refused room is never retried
// by the SDK. Join waits while the stream reconnects. When the connection drops before the
// server answers, Join returns ErrDisconnected with the outcomes answered so far; the rooms
// it did not answer are not held.
func (s *Stream) Join(ctx context.Context, rooms ...string) ([]RoomResult, error) {
	names := unique(rooms)
	answered := make(map[string]RoomResult, len(names))
	ordered := func() []RoomResult {
		out := make([]RoomResult, 0, len(answered))
		for _, name := range names {
			if r, ok := answered[name]; ok {
				out = append(out, r)
			}
		}
		return out
	}
	for remaining := names; len(remaining) > 0; {
		sess, err := s.readySession(ctx)
		if err != nil {
			return ordered(), err
		}
		chunk, rest, oversized := sess.nextChunk(remaining)
		for _, name := range oversized {
			answered[name] = RoomResult{Room: name, Refusal: &Refusal{Code: CodeInvalidRoom,
				Message: "the room name does not fit in a client message"}}
		}
		if len(chunk) > 0 {
			id := s.nextID("j")
			reply, err := s.roundTrip(ctx, sess, id, roomsMessage{Type: "join", ID: id, Rooms: chunk})
			switch {
			case errors.Is(err, errStale):
				continue
			case errors.Is(err, errSessionEnded):
				return ordered(), ErrDisconnected
			case err != nil:
				return ordered(), err
			}
			switch r := reply.(type) {
			case *joinedFrame:
				for _, j := range r.Rooms {
					answered[j.Room] = RoomResult{Room: j.Room, Class: j.Class, Kind: j.Kind, From: j.From}
				}
				for _, f := range r.Refused {
					answered[f.Room] = RoomResult{Room: f.Room, Refusal: &Refusal{Code: f.Code, Message: f.Message}}
				}
			case *errorFrame:
				return ordered(), &RequestError{Code: r.Code, Message: r.Message}
			}
		}
		remaining = rest
	}
	return ordered(), nil
}

// Leave leaves rooms. The stream stops rejoining them at once, so a leave the connection
// drops before the server answers has still taken effect. Leave waits while the stream
// reconnects.
func (s *Stream) Leave(ctx context.Context, rooms ...string) error {
	for remaining := unique(rooms); len(remaining) > 0; {
		sess, err := s.readySession(ctx)
		if err != nil {
			return err
		}
		chunk, rest, oversized := sess.nextChunk(remaining)
		s.release(oversized)
		if len(chunk) > 0 {
			s.release(chunk)
			id := s.nextID("l")
			reply, err := s.roundTrip(ctx, sess, id, roomsMessage{Type: "leave", ID: id, Rooms: chunk})
			switch {
			case errors.Is(err, errStale):
				continue
			case errors.Is(err, errSessionEnded):
			case err != nil:
				return err
			}
			if r, ok := reply.(*errorFrame); ok {
				return &RequestError{Code: r.Code, Message: r.Message}
			}
		}
		remaining = rest
	}
	return nil
}

// Close closes the stream. It returns once the connection is closed; Next then returns
// ErrClosed.
func (s *Stream) Close() error {
	s.closeOnce.Do(func() {
		s.closing.Store(true)
		s.mu.Lock()
		live := s.live
		s.mu.Unlock()
		if live != nil {
			_ = live.conn.Close(statusNormal, "")
		}
		s.cancel()
	})
	<-s.done
	return nil
}

func (s *Stream) terminal() error {
	if s.closing.Load() {
		return ErrClosed
	}
	<-s.done
	return s.err
}

func (s *Stream) readySession(ctx context.Context) (*session, error) {
	for {
		if s.closing.Load() {
			return nil, ErrClosed
		}
		s.mu.Lock()
		sess, wait := s.ready, s.readyCh
		s.mu.Unlock()
		if sess != nil {
			return sess, nil
		}
		select {
		case <-wait:
		case <-s.done:
			return nil, s.terminal()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *Stream) nextID(prefix string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	return prefix + strconv.FormatUint(s.seq, 10)
}

var (
	errStale        = errors.New("pulsight stream: the connection changed before the request was sent")
	errSessionEnded = errors.New("pulsight stream: the connection ended before the server answered")
)

type call struct {
	sess  *session
	reply chan any
}

func (s *Stream) roundTrip(ctx context.Context, sess *session, id string, msg any) (any, error) {
	c := &call{sess: sess, reply: make(chan any, 1)}
	s.mu.Lock()
	if s.ready != sess {
		s.mu.Unlock()
		return nil, errStale
	}
	s.calls[id] = c
	s.mu.Unlock()
	if err := sess.send(ctx, msg); err != nil {
		s.forget(id)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errSessionEnded
	}
	select {
	case r := <-c.reply:
		if err, ok := r.(error); ok {
			return nil, err
		}
		return r, nil
	case <-ctx.Done():
		s.forget(id)
		return nil, ctx.Err()
	case <-s.done:
		return nil, s.terminal()
	}
}

func (s *Stream) forget(id string) {
	s.mu.Lock()
	delete(s.calls, id)
	s.mu.Unlock()
}

func (s *Stream) resolve(id *string, v any) {
	if id == nil {
		return
	}
	s.mu.Lock()
	c := s.calls[*id]
	delete(s.calls, *id)
	s.mu.Unlock()
	if c != nil {
		c.reply <- v
	}
}

func (s *Stream) keep(rooms []joinedRoom) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range rooms {
		room := Room{Name: r.Room, Class: r.Class, Kind: r.Kind}
		if e, ok := s.held[r.Room]; ok {
			e.Value = room
			continue
		}
		s.held[r.Room] = s.order.PushBack(room)
	}
}

func (s *Stream) release(names []string) {
	if len(names) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range names {
		if e, ok := s.held[name]; ok {
			s.order.Remove(e)
			delete(s.held, name)
		}
	}
}

func unique(rooms []string) []string {
	seen := make(map[string]bool, len(rooms))
	out := make([]string, 0, len(rooms))
	for _, r := range rooms {
		if !seen[r] {
			seen[r] = true
			out = append(out, r)
		}
	}
	return out
}

type roomsMessage struct {
	Type  string   `json:"type"`
	ID    string   `json:"id"`
	Rooms []string `json:"rooms"`
}

type pingMessage struct {
	Type string `json:"type"`
	ID   string `json:"id"`
	T0US int64  `json:"t0_us"`
}

var envelopeBytes = func() int {
	b, _ := json.Marshal(roomsMessage{Type: "leave", ID: "l18446744073709551615", Rooms: []string{}})
	return len(b)
}()

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
