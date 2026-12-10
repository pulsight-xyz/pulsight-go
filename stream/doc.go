// Package stream is the client of the Pulsight Datastream, the live WebSocket feed of Solana
// DEX data at wss://stream.pulsight.xyz/. Its protocol is the AsyncAPI contract
// sdks/asyncapi/datastream.yaml in the Pulsight repository.
//
// Dial opens a stream with an api token that carries the stream:read scope, Join and Leave
// change the rooms it holds and return each room's own outcome, and Next returns what the
// server sends, in order; the package example is a whole loop.
//
// An event of a kind the SDK does not know arrives with a nil Data and its payload in Raw, and
// a message of an unknown type arrives as *Unknown: the protocol only grows, and nothing new
// on the wire is an error.
//
// The stream reconnects by itself when the server restarts (1001), fails internally (1011),
// is at capacity (1013), closes a slow consumer (4008) or a missed ping (4011), when a proxy
// restarts (1012) or answers for a dead gateway (1014), when a close frame carries no status
// (1005), when the connection drops, and when the
// upgrade is answered with HTTP 429 or a 5xx, with jittered exponential backoff from 1 second
// up to 30, at least 5 seconds after a 1012, 1013, 1014 or 429, as many times as it takes.
// Every reconnect names the connection it follows, the last welcome's ConnectionID, in the
// URL's replaces parameter, and the server admits it in that connection's place even when
// that connection dropped without the server noticing. A server that ignores the parameter
// counts a dropped connection until its pings time it out, so after a drop a STREAM_LIMIT
// refusal (4004) is retried, at least 5 seconds apart, until the welcome's ping_interval_ms
// plus the 60-second ping timeout has passed. Dial itself makes one attempt.
//
// Every 15 seconds the stream sends the protocol's ping message on its connection. If nothing
// at all has arrived in the 10 seconds after one, neither its pong nor any other message, the
// connection is dead: the stream closes it and reconnects as after any drop, reporting a
// *Disconnected whose cause has status 1006 and says that no message arrived. Any message
// proves the connection alive, so a stream whose pong waits behind its events stays up.
//
// A drop is reported as it happens: a *Disconnected naming its cause follows every message the
// dropped connection delivered, and the next message is the *Reconnected naming the same cause,
// the attempts and each rejoined room's outcome, or Next returns the error that ends the
// stream. An outage is one pair however many attempts it takes, and a close that ends the
// stream sends no *Disconnected. Between the two nothing flows, so whatever the caller derived
// from its rooms is stale. Replicas are independent, so nothing carries over: compare each
// room's From in the *Reconnected with the last position received, and backfill the events
// between them from the REST read the room's channel names in the contract, removing
// duplicates by the payload's key. A gap reported by the server is delivered as a *Gap and
// never filled.
//
// Any other close ends the stream: Next returns the buffered messages, then a *CloseError
// whose Code names the refusal (MISSING_SCOPE, CREDIT_EXHAUSTED, STREAM_LIMIT, …). A
// CodeReplaced close (4013) means another stream of the account named this one in replaces;
// it ends the stream too, so two streams naming each other never take turns. For the
// codes the REST client shares, errors.As also finds its typed error
// (*pulsight.MissingScopeError, *pulsight.CreditExhaustedError, *pulsight.RateLimitedError).
// Any other HTTP status answering the upgrade is a *HandshakeError, which for a 401 or 403
// carrying the API's error unwraps to what the REST client returns for that answer.
//
// The stream holds at most WithBuffer messages (4096 by default) for Next. A caller that falls
// further behind ends the stream with a *BufferOverflowError rather than lose a message. A
// *Disconnected never counts: it is delivered however full the buffer is, and never makes
// another message overflow. A message over 16 MiB ends the stream with a *CloseError of status
// 1009: the read stops at that bound, and a reconnect would only meet the same message.
package stream
