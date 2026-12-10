package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	readLimit         = 16 << 20
	dialTimeout       = 30 * time.Second
	writeTimeout      = 10 * time.Second
	clockPingTimeout  = 10 * time.Second
	serverPingTimeout = 60 * time.Second
	heartbeatInterval = 15 * time.Second
	heartbeatTimeout  = 10 * time.Second
	readerTurn        = 100 * time.Millisecond
	timingBurst       = 4
	timingBurstGap    = 250 * time.Millisecond
	minBackoff        = time.Second
	maxBackoff        = 30 * time.Second
	busyFloor         = 5 * time.Second

	closeFellBehind = "the client fell behind"
)

var errSilent = fmt.Errorf("no message arrived in the %d s after a ping", heartbeatTimeout/time.Second)

var tooBigReason = fmt.Sprintf("a message exceeded the SDK's read bound of %d bytes", readLimit)

var closeStatusOf = map[Code]int{
	CodeAuthRequired:         4001,
	CodeUnauthenticated:      4002,
	CodeMissingScope:         4003,
	CodeCredentialNotAllowed: 4003,
	CodeAccountInactive:      4003,
	CodeStreamsNotInPlan:     4003,
	CodeStreamLimit:          4004,
	CodeCreditExhausted:      4005,
	CodeMonthlyCap:           4006,
	CodeLimitsReduced:        4007,
	CodeSlowConsumer:         4008,
	CodeProtocolError:        4009,
	CodeRateLimited:          4010,
	CodePingTimeout:          4011,
	CodeEgressLimit:          4012,
	CodeReplaced:             statusReplaced,
}

type session struct {
	conn    *websocket.Conn
	welcome Welcome
	opened  time.Time
	limiter *limiter
	ctx     context.Context
	cancel  context.CancelFunc

	received atomic.Uint64
	beat     atomic.Pointer[beat]
	silent   atomic.Bool

	fatal    *errorFrame
	rejoin   map[string][]string
	results  map[string]RoomResult
	order    []string
	hold     []Message
	cause    *CloseError
	attempts int
}

func (s *Stream) connect(ctx context.Context, replaces string) (*session, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	mode := websocket.CompressionDisabled
	if s.cfg.compression {
		mode = websocket.CompressionNoContextTakeover
	}
	conn, resp, err := websocket.Dial(ctx, s.dialURL(replaces), &websocket.DialOptions{
		HTTPClient:      s.cfg.httpClient,
		HTTPHeader:      http.Header{"Authorization": []string{"Bearer " + s.token}},
		CompressionMode: mode,
	})
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			return nil, handshakeError(resp)
		}
		return nil, err
	}
	conn.SetReadLimit(readLimit)
	var fatal *errorFrame
	for {
		_, b, err := conn.Read(ctx)
		if err != nil {
			_ = conn.CloseNow()
			if ctx.Err() != nil && websocket.CloseStatus(err) == -1 {
				return nil, ctx.Err()
			}
			return nil, causeOf(err, fatal)
		}
		switch f := parseFrame(b).(type) {
		case *Welcome:
			sctx, cancel := context.WithCancel(s.ctx)
			return &session{
				conn:    conn,
				welcome: *f,
				opened:  s.cfg.now(),
				limiter: newLimiter(f.Limits.ClientMessagesPerSecond),
				ctx:     sctx,
				cancel:  cancel,
			}, nil
		case *errorFrame:
			if f.Fatal {
				fatal = f
			}
		}
	}
}

func causeOf(err error, fatal *errorFrame) *CloseError {
	if errors.Is(err, websocket.ErrMessageTooBig) {
		return &CloseError{Status: statusMessageTooBig, Reason: tooBigReason}
	}
	var ce websocket.CloseError
	if errors.As(err, &ce) {
		cause := &CloseError{Status: int(ce.Code), Reason: ce.Reason}
		if fatal != nil {
			cause.Code, cause.Message = fatal.Code, fatal.Message
		}
		return cause
	}
	if fatal != nil {
		if status, ok := closeStatusOf[fatal.Code]; ok {
			return &CloseError{Status: status, Code: fatal.Code, Message: fatal.Message, err: err}
		}
	}
	return &CloseError{Status: statusAbnormal, err: err}
}

func (sess *session) send(ctx context.Context, msg any) error {
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if err := sess.limiter.wait(ctx); err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	return sess.conn.Write(wctx, websocket.MessageText, b)
}

func (sess *session) nextChunk(rooms []string) (chunk, rest, oversized []string) {
	maxCount, maxBytes := sess.welcome.Limits.MaxRoomsPerMessage, sess.welcome.Limits.MaxClientMessageBytes
	if maxCount <= 0 {
		maxCount = 100
	}
	if maxBytes <= 0 {
		maxBytes = 16 << 10
	}
	size := envelopeBytes
	for i, room := range rooms {
		quoted, _ := json.Marshal(room)
		n := len(quoted) + 1
		if envelopeBytes+n > maxBytes {
			oversized = append(oversized, room)
			continue
		}
		if len(chunk) == maxCount || size+n > maxBytes {
			return chunk, rooms[i:], oversized
		}
		chunk = append(chunk, room)
		size += n
	}
	return chunk, nil, oversized
}

func (s *Stream) run(sess *session) {
	defer close(s.done)
	defer s.cancel()
	for {
		cause, end := s.serve(sess)
		s.endSession(sess)
		if end != nil {
			s.err = end
			return
		}
		if sess.rejoin == nil {
			s.disconnected(cause)
		}
		next, err := s.reconnect(cause, sess)
		if err != nil {
			s.err = err
			return
		}
		sess = next
	}
}

func (s *Stream) serve(sess *session) (*CloseError, error) {
	go s.heartbeat(sess)
	for {
		_, b, err := sess.conn.Read(context.Background())
		if err != nil {
			cause := causeOf(err, sess.fatal)
			if sess.silent.Load() {
				cause = &CloseError{Status: statusAbnormal, err: errSilent}
			}
			switch {
			case s.closing.Load():
				return cause, ErrClosed
			case !reconnectsOn(cause.Status):
				return cause, cause
			}
			return cause, nil
		}
		sess.received.Add(1)
		if err := s.dispatch(sess, b); err != nil {
			_ = sess.conn.Close(statusNormal, closeFellBehind)
			return nil, err
		}
	}
}

func (s *Stream) endSession(sess *session) {
	sess.cancel()
	_ = sess.conn.CloseNow()
	s.mu.Lock()
	if s.ready == sess {
		s.ready = nil
		s.readyCh = make(chan struct{})
	}
	if s.live == sess {
		s.live = nil
	}
	var orphans []*call
	for id, c := range s.calls {
		if c.sess == sess {
			orphans = append(orphans, c)
			delete(s.calls, id)
		}
	}
	s.mu.Unlock()
	for _, c := range orphans {
		c.reply <- errSessionEnded
	}
}

func (s *Stream) dispatch(sess *session, b []byte) error {
	switch f := parseFrame(b).(type) {
	case *Event:
		return s.deliver(sess, f)
	case *Gap:
		return s.deliver(sess, f)
	case *Usage:
		return s.deliver(sess, f)
	case *Unknown:
		return s.deliver(sess, f)
	case *joinedFrame:
		return s.onJoined(sess, f)
	case *leftFrame:
		s.release(f.Rooms)
		s.resolve(f.ID, f)
	case *pongFrame:
		if b := sess.beat.Load(); b != nil && f.ID != nil && *f.ID == b.id {
			s.measure(sess, b.t0, f)
			return nil
		}
		s.resolve(f.ID, f)
	case *errorFrame:
		return s.onError(sess, f, b)
	}
	return nil
}

func (s *Stream) deliver(sess *session, m Message) error {
	if sess.rejoin != nil {
		if len(sess.hold)+2 > s.cfg.buffer-s.buffered() {
			return &BufferOverflowError{Capacity: s.cfg.buffer}
		}
		sess.hold = append(sess.hold, m)
		return nil
	}
	if s.buffered() >= s.cfg.buffer {
		return &BufferOverflowError{Capacity: s.cfg.buffer}
	}
	s.enqueue(m)
	return nil
}

func (s *Stream) disconnected(cause *CloseError) {
	s.drops = append(s.drops, s.sent)
	s.enqueue(&Disconnected{Cause: cause})
}

func (s *Stream) enqueue(m Message) {
	s.sent++
	s.inbox <- m
}

func (s *Stream) buffered() int {
	n := len(s.inbox)
	read := s.sent - uint64(n)
	for len(s.drops) > 0 && s.drops[0] < read {
		s.drops = s.drops[1:]
	}
	return n - len(s.drops)
}

func (s *Stream) onJoined(sess *session, f *joinedFrame) error {
	s.keep(f.Rooms)
	refused := make([]string, 0, len(f.Refused))
	for _, r := range f.Refused {
		refused = append(refused, r.Room)
	}
	s.release(refused)
	if f.ID == nil {
		return nil
	}
	if _, rejoined := sess.rejoin[*f.ID]; !rejoined {
		s.resolve(f.ID, f)
		return nil
	}
	for _, j := range f.Rooms {
		sess.results[j.Room] = RoomResult{Room: j.Room, Class: j.Class, Kind: j.Kind, From: j.From}
	}
	for _, r := range f.Refused {
		sess.results[r.Room] = RoomResult{Room: r.Room, Refusal: &Refusal{Code: r.Code, Message: r.Message}}
	}
	delete(sess.rejoin, *f.ID)
	if len(sess.rejoin) == 0 {
		return s.completeRejoin(sess)
	}
	return nil
}

func (s *Stream) onError(sess *session, f *errorFrame, raw []byte) error {
	switch {
	case f.Fatal:
		sess.fatal = f
	case f.ID != nil:
		rooms, rejoined := sess.rejoin[*f.ID]
		if !rejoined {
			s.resolve(f.ID, f)
			return nil
		}
		for _, room := range rooms {
			sess.results[room] = RoomResult{Room: room, Refusal: &Refusal{Code: f.Code, Message: f.Message}}
		}
		s.release(rooms)
		delete(sess.rejoin, *f.ID)
		if len(sess.rejoin) == 0 {
			return s.completeRejoin(sess)
		}
	case f.Room != nil:
		s.release([]string{*f.Room})
		return s.deliver(sess, &RoomDropped{Room: *f.Room, Code: f.Code, Message: f.Message})
	default:
		return s.deliver(sess, &Unknown{Type: "error", Raw: json.RawMessage(raw)})
	}
	return nil
}

func (s *Stream) reconnect(cause *CloseError, prev *session) (*session, error) {
	busy := waitsLonger(cause.Status)
	slotHeldUntil := s.slotHeldUntil(cause, prev)
	attempts := 0
	if prev.rejoin != nil {
		cause, attempts = prev.cause, prev.attempts
	} else if s.cfg.now().Sub(prev.opened) >= maxBackoff {
		s.attempt = 0
	}
	for {
		if err := s.cfg.sleep(s.ctx, backoff(s.attempt, busy, s.cfg.jitter)); err != nil {
			return nil, ErrClosed
		}
		s.attempt++
		attempts++
		sess, err := s.connect(s.ctx, prev.welcome.ConnectionID)
		if err != nil {
			if s.closing.Load() {
				return nil, ErrClosed
			}
			retry, slow := retryable(err, s.cfg.now().Before(slotHeldUntil))
			if !retry {
				return nil, err
			}
			busy = slow
			continue
		}
		sess.cause, sess.attempts = cause, attempts
		s.mu.Lock()
		s.live = sess
		s.mu.Unlock()
		if s.closing.Load() {
			s.endSession(sess)
			return nil, ErrClosed
		}
		if err := s.rejoin(sess); err != nil {
			_ = sess.conn.Close(statusNormal, closeFellBehind)
			s.endSession(sess)
			return nil, err
		}
		return sess, nil
	}
}

func (s *Stream) slotHeldUntil(cause *CloseError, dropped *session) time.Time {
	if cause.Status != statusAbnormal {
		return time.Time{}
	}
	interval := time.Duration(dropped.welcome.Limits.PingIntervalMS) * time.Millisecond
	return s.cfg.now().Add(interval + serverPingTimeout)
}

func retryable(err error, slotMayBeHeld bool) (retry, busy bool) {
	var he *HandshakeError
	if errors.As(err, &he) {
		return transientStatus(he.StatusCode), he.StatusCode == http.StatusTooManyRequests
	}
	var ce *CloseError
	if errors.As(err, &ce) {
		if ce.Status == statusStreamLimit && slotMayBeHeld {
			return true, true
		}
		return reconnectsOn(ce.Status), waitsLonger(ce.Status)
	}
	return true, false
}

func (s *Stream) rejoin(sess *session) error {
	s.mu.Lock()
	order := make([]string, 0, len(s.held))
	for e := s.order.Front(); e != nil; e = e.Next() {
		order = append(order, e.Value.(Room).Name)
	}
	s.mu.Unlock()
	sess.rejoin, sess.results, sess.order = map[string][]string{}, map[string]RoomResult{}, order
	var joins []roomsMessage
	for remaining := order; len(remaining) > 0; {
		chunk, rest, _ := sess.nextChunk(remaining)
		if len(chunk) > 0 {
			id := s.nextID("r")
			sess.rejoin[id] = chunk
			joins = append(joins, roomsMessage{Type: "join", ID: id, Rooms: chunk})
		}
		remaining = rest
	}
	if len(joins) == 0 {
		return s.completeRejoin(sess)
	}
	go func() {
		for _, join := range joins {
			if sess.send(s.ctx, join) != nil {
				return
			}
		}
	}()
	return nil
}

func (s *Stream) completeRejoin(sess *session) error {
	rooms := make([]RoomResult, 0, len(sess.order))
	for _, name := range sess.order {
		if r, ok := sess.results[name]; ok {
			rooms = append(rooms, r)
		}
	}
	held := sess.hold
	sess.rejoin, sess.hold = nil, nil
	if err := s.deliver(sess, &Reconnected{Cause: sess.cause, Attempts: sess.attempts, Welcome: sess.welcome, Rooms: rooms}); err != nil {
		return err
	}
	for _, m := range held {
		if err := s.deliver(sess, m); err != nil {
			return err
		}
	}
	s.markReady(sess)
	return nil
}

func (s *Stream) markReady(sess *session) {
	s.mu.Lock()
	s.ready = sess
	s.welcome = sess.welcome
	s.clock = clockEstimator{}
	close(s.readyCh)
	s.mu.Unlock()
	if s.cfg.timing {
		go s.measureClock(sess)
	}
}

func (s *Stream) measureClock(sess *session) {
	for i := range timingBurst {
		if i > 0 && sleep(sess.ctx, timingBurstGap) != nil {
			return
		}
		s.sampleClock(sess)
	}
}

func (s *Stream) sampleClock(sess *session) {
	ctx, cancel := context.WithTimeout(sess.ctx, clockPingTimeout)
	defer cancel()
	id := s.nextID("p")
	t0 := s.cfg.now()
	reply, err := s.roundTrip(ctx, sess, id, pingMessage{Type: "ping", ID: id, T0US: t0.UnixMicro()})
	if p, ok := reply.(*pongFrame); err == nil && ok {
		s.measure(sess, t0, p)
	}
}

func (s *Stream) measure(sess *session, t0 time.Time, p *pongFrame) {
	t3 := s.cfg.now()
	if !s.cfg.timing || p.T0US == nil || *p.T0US != t0.UnixMicro() {
		return
	}
	s.mu.Lock()
	if s.ready == sess {
		s.clock.add(offsetSample(t0, t3, p.RecvUS, p.SendUS))
	}
	s.mu.Unlock()
}

type beat struct {
	id string
	t0 time.Time
}

func (s *Stream) heartbeat(sess *session) {
	for wait := heartbeatInterval; s.cfg.pulse(sess.ctx, wait) == nil; wait = heartbeatInterval - heartbeatTimeout {
		b := &beat{id: s.nextID("h"), t0: s.cfg.now()}
		mark := sess.received.Load()
		sess.beat.Store(b)
		if sess.send(sess.ctx, pingMessage{Type: "ping", ID: b.id, T0US: b.t0.UnixMicro()}) != nil {
			return
		}
		if s.cfg.pulse(sess.ctx, heartbeatTimeout) != nil {
			return
		}
		if sess.received.Load() != mark {
			continue
		}
		if s.cfg.pulse(sess.ctx, readerTurn) != nil {
			return
		}
		if sess.received.Load() == mark {
			sess.silent.Store(true)
			_ = sess.conn.CloseNow()
			return
		}
	}
}

func backoff(attempt int, busy bool, jitter func(int64) int64) time.Duration {
	base := maxBackoff
	if attempt < 5 {
		base = min(minBackoff<<attempt, maxBackoff)
	}
	if busy && base < 2*busyFloor {
		base = 2 * busyFloor
	}
	half := base / 2
	return half + time.Duration(jitter(int64(half)+1))
}
