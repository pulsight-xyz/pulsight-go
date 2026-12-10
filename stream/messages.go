package stream

import (
	"encoding/json"
	"fmt"
)

// Message is what Next returns: *Event, *Gap, *Usage, *RoomDropped, *Disconnected,
// *Reconnected or *Unknown.
type Message interface {
	message()
}

// Event is a data message: one payload delivered for one room.
type Event struct {
	// Room is the room the event was delivered for. An event matching several rooms of the
	// stream arrives once per room.
	Room string
	// Kind names the payload's shape.
	Kind Kind
	// Data is the payload decoded by Kind, nil when the SDK does not know Kind or the payload
	// did not decode (DecodeErr then says why).
	Data Payload
	// Raw is the data object as the server sent it, fields the SDK does not know included.
	Raw json.RawMessage
	// Timing is the event's t object on a stream opened WithTiming, nil otherwise.
	Timing *Timing
	// DecodeErr is why Data is nil for a kind the SDK knows.
	DecodeErr error
}

// MarshalJSON writes the event as the server's frame, its data from Data when it decoded.
func (e *Event) MarshalJSON() ([]byte, error) {
	data := json.RawMessage(e.Raw)
	if e.Data != nil {
		b, err := json.Marshal(e.Data)
		if err != nil {
			return nil, err
		}
		data = b
	}
	return json.Marshal(struct {
		Type   string          `json:"type"`
		Room   string          `json:"room"`
		Kind   Kind            `json:"kind"`
		Data   json.RawMessage `json:"data"`
		Timing *Timing         `json:"t,omitempty"`
	}{"event", e.Room, e.Kind, data, e.Timing})
}

// Gap reports events of a source lost upstream between two positions. The server never
// replays them and the SDK never fills them: backfill the rooms from their REST reads.
type Gap struct {
	Source string   `json:"source"`
	Rooms  []string `json:"rooms"`
	Last   Position `json:"last"`
	Next   Position `json:"next"`
}

// MarshalJSON writes the gap as the server's frame.
func (g *Gap) MarshalJSON() ([]byte, error) {
	type plain Gap
	return json.Marshal(struct {
		Type string `json:"type"`
		*plain
	}{"gap", (*plain)(g)})
}

// MeteringMode is how a stream is metered: off, shadow or enforce.
type MeteringMode string

// The metering modes.
const (
	MeteringOff     MeteringMode = "off"
	MeteringShadow  MeteringMode = "shadow"
	MeteringEnforce MeteringMode = "enforce"
)

// ClassBytes are event bytes by room class.
type ClassBytes struct {
	Bulk      int64 `json:"bulk"`
	Conflated int64 `json:"conflated"`
	Discovery int64 `json:"discovery"`
}

// Usage is the stream's metering for one period, about once a minute.
type Usage struct {
	Mode   MeteringMode `json:"mode"`
	FromMS int64        `json:"from_ms"`
	ToMS   int64        `json:"to_ms"`
	// Bytes are this stream's uncompressed event bytes over the period, before multipliers.
	Bytes ClassBytes `json:"bytes"`
	// Credits are this stream's credits for the period.
	Credits int64 `json:"credits"`
	// CreditsRemaining is the account's api credit pool after the period's debit, nil when it
	// could not be read.
	CreditsRemaining *int64 `json:"credits_remaining"`
	// MonthBytes are the account's event bytes this UTC month on a plan with a monthly cap,
	// nil otherwise.
	MonthBytes *int64 `json:"month_bytes"`
}

// MarshalJSON writes the usage as the server's frame.
func (u *Usage) MarshalJSON() ([]byte, error) {
	type plain Usage
	return json.Marshal(struct {
		Type string `json:"type"`
		*plain
	}{"usage", (*plain)(u)})
}

// RoomDropped reports a room the server stopped serving (ROOM_UNAVAILABLE or CAPACITY). The
// room is no longer held; join it again to resume.
type RoomDropped struct {
	Room    string
	Code    Code
	Message string
}

// Disconnected reports a dropped connection as soon as the stream sees it, while the stream
// reconnects. It follows every message the dropped connection delivered, and what follows it
// is the Reconnected that ends the outage, however many attempts that takes, or the error that
// ends the stream. Nothing flows in between, so whatever the caller derived from its rooms is
// stale until then. A close that ends the stream is reported by its error alone.
type Disconnected struct {
	// Cause is why the connection dropped; the Reconnected that follows carries the same one.
	Cause *CloseError
}

// Reconnected ends the outage the Disconnected before it began: a new connection opened and
// the stream rejoined its rooms. Continuity is not guaranteed across it: events between the
// two connections are lost, so a client that needs them compares each room's From with the
// last position it received and backfills the room from its REST read between the two.
type Reconnected struct {
	// Cause is why the previous connection ended.
	Cause *CloseError
	// Attempts is how many connections the reconnect opened, the successful one included.
	Attempts int
	// Welcome is the new connection's welcome.
	Welcome Welcome
	// Rooms holds every room held when the connection dropped: rejoined, or refused and no
	// longer held.
	Rooms []RoomResult
}

// Unknown is a server message of a type the SDK does not know, delivered as received.
type Unknown struct {
	Type string
	Raw  json.RawMessage
}

// MarshalJSON writes the message as received.
func (u *Unknown) MarshalJSON() ([]byte, error) { return u.Raw, nil }

func (*Event) message()        {}
func (*Gap) message()          {}
func (*Usage) message()        {}
func (*RoomDropped) message()  {}
func (*Disconnected) message() {}
func (*Reconnected) message()  {}
func (*Unknown) message()      {}

// Limits are the limits in force for a connection.
type Limits struct {
	MaxRooms                int   `json:"max_rooms"`
	MaxRoomsPerMessage      int   `json:"max_rooms_per_message"`
	QueueMessages           int   `json:"queue_messages"`
	QueueBytes              int64 `json:"queue_bytes"`
	MaxClientMessageBytes   int   `json:"max_client_message_bytes"`
	ClientMessagesPerSecond int   `json:"client_messages_per_second"`
	ConflationMS            int64 `json:"conflation_ms"`
	PingIntervalMS          int64 `json:"ping_interval_ms"`
	Firehose                bool  `json:"firehose"`
}

// Multipliers weigh each room class's bytes.
type Multipliers struct {
	Bulk      float64 `json:"bulk"`
	Conflated float64 `json:"conflated"`
	Discovery float64 `json:"discovery"`
}

// Metering is the metering in force for a connection.
type Metering struct {
	Mode         MeteringMode `json:"mode"`
	CreditsPerMB int64        `json:"credits_per_mb"`
	Multipliers  Multipliers  `json:"multipliers"`
	// MonthlyMBCap is the plan's monthly data cap in megabytes, nil without one.
	MonthlyMBCap *int64 `json:"monthly_mb_cap"`
}

// Welcome is the server's first message on a connection.
type Welcome struct {
	// ConnectionID identifies the connection; quote it when reporting a problem. The stream
	// names it in replaces when it reconnects.
	ConnectionID string   `json:"connection_id"`
	Limits       Limits   `json:"limits"`
	Metering     Metering `json:"metering"`
	// Compression is "permessage-deflate" or "none".
	Compression string `json:"compression"`
	// Timing says whether events carry their Timing.
	Timing       bool  `json:"timing"`
	ServerTimeMS int64 `json:"server_time_ms"`
}

// MarshalJSON writes the welcome as the server's frame.
func (w *Welcome) MarshalJSON() ([]byte, error) {
	type plain Welcome
	return json.Marshal(struct {
		Type string `json:"type"`
		*plain
	}{"welcome", (*plain)(w)})
}

type joinedRoom struct {
	Room  string    `json:"room"`
	Class Class     `json:"class"`
	Kind  Kind      `json:"kind,omitempty"`
	From  *Position `json:"from"`
}

type refusal struct {
	Room    string `json:"room"`
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

type joinedFrame struct {
	Type    string       `json:"type"`
	ID      *string      `json:"id,omitempty"`
	Rooms   []joinedRoom `json:"rooms"`
	Refused []refusal    `json:"refused"`
}

type leftFrame struct {
	Type  string   `json:"type"`
	ID    *string  `json:"id,omitempty"`
	Rooms []string `json:"rooms"`
}

type pongFrame struct {
	Type   string  `json:"type"`
	ID     *string `json:"id,omitempty"`
	T0US   *int64  `json:"t0_us"`
	RecvUS int64   `json:"recv_us"`
	SendUS int64   `json:"send_us"`
	Slot   uint64  `json:"slot"`
}

type errorFrame struct {
	Type    string  `json:"type"`
	ID      *string `json:"id"`
	Code    Code    `json:"code"`
	Message string  `json:"message"`
	Room    *string `json:"room"`
	Fatal   bool    `json:"fatal"`
}

type frameHead struct {
	Type   string          `json:"type"`
	Room   string          `json:"room"`
	Kind   Kind            `json:"kind"`
	Data   json.RawMessage `json:"data"`
	Timing *Timing         `json:"t"`
}

func parseFrame(b []byte) any {
	var head frameHead
	if err := json.Unmarshal(b, &head); err != nil {
		return &Unknown{Raw: json.RawMessage(b)}
	}
	var target any
	switch head.Type {
	case "event":
		return parseEvent(head)
	case "welcome":
		target = new(Welcome)
	case "joined":
		target = new(joinedFrame)
	case "left":
		target = new(leftFrame)
	case "pong":
		target = new(pongFrame)
	case "error":
		target = new(errorFrame)
	case "gap":
		target = new(Gap)
	case "usage":
		target = new(Usage)
	default:
		return &Unknown{Type: head.Type, Raw: json.RawMessage(b)}
	}
	if err := json.Unmarshal(b, target); err != nil {
		return &Unknown{Type: head.Type, Raw: json.RawMessage(b)}
	}
	return target
}

func parseEvent(head frameHead) *Event {
	ev := &Event{Room: head.Room, Kind: head.Kind, Raw: head.Data, Timing: head.Timing}
	newPayload, known := payloadOf[head.Kind]
	if !known {
		return ev
	}
	p := newPayload()
	if err := json.Unmarshal(head.Data, p); err != nil {
		ev.DecodeErr = fmt.Errorf("pulsight stream: %s data: %w", head.Kind, err)
		return ev
	}
	ev.Data = p
	return ev
}
