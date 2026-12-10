package stream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	pulsight "github.com/pulsight-xyz/pulsight-go"
)

// Code is a protocol error code, carried by refusals, room drops and closes.
type Code string

// The codes the contract defines.
const (
	CodeAuthRequired         Code = "AUTH_REQUIRED"
	CodeUnauthenticated      Code = "UNAUTHENTICATED"
	CodeMissingScope         Code = "MISSING_SCOPE"
	CodeCredentialNotAllowed Code = "CREDENTIAL_NOT_ALLOWED"
	CodeAccountInactive      Code = "ACCOUNT_INACTIVE"
	CodeStreamsNotInPlan     Code = "STREAMS_NOT_IN_PLAN"
	CodeStreamLimit          Code = "STREAM_LIMIT"
	CodeCreditExhausted      Code = "CREDIT_EXHAUSTED"
	CodeMonthlyCap           Code = "MONTHLY_CAP"
	CodeLimitsReduced        Code = "LIMITS_REDUCED"
	CodeSlowConsumer         Code = "SLOW_CONSUMER"
	CodeProtocolError        Code = "PROTOCOL_ERROR"
	CodeRateLimited          Code = "RATE_LIMITED"
	CodePingTimeout          Code = "PING_TIMEOUT"
	CodeEgressLimit          Code = "EGRESS_LIMIT"
	CodeReplaced             Code = "REPLACED"
	CodeBadRequest           Code = "BAD_REQUEST"
	CodeInvalidRoom          Code = "INVALID_ROOM"
	CodeRoomLimit            Code = "ROOM_LIMIT"
	CodeFirehoseNotInPlan    Code = "FIREHOSE_NOT_IN_PLAN"
	CodeFirehoseSeatsFull    Code = "FIREHOSE_SEATS_FULL"
	CodeCapacity             Code = "CAPACITY"
	CodeRoomUnavailable      Code = "ROOM_UNAVAILABLE"
)

// Class is a room's class, which weighs its metering.
type Class string

// The room classes.
const (
	ClassBulk      Class = "bulk"
	ClassConflated Class = "conflated"
	ClassDiscovery Class = "discovery"
)

// ErrClosed is returned once Close has been called.
var ErrClosed = errors.New("pulsight stream: closed")

// ErrDisconnected is returned by a Join whose connection dropped before the server answered:
// its rooms are not held, and joining them again is the caller's decision.
var ErrDisconnected = errors.New("pulsight stream: the connection dropped before the server answered")

// CloseError is how a connection ended. It is the stream's terminal error when the SDK does
// not reconnect, and a Reconnected's Cause when it does.
type CloseError struct {
	// Status is the close frame's status, 1006 when the connection ended without one, and 1009
	// when the SDK closed it over a message past its 16 MiB read bound.
	Status int
	// Reason is the close frame's reason; for the SDK's own 1009, the read bound.
	Reason string
	// Code is the code of the error message the server sent before closing, empty when it
	// sent none.
	Code Code
	// Message is that error message's text.
	Message string
	err     error
}

func (e *CloseError) Error() string {
	switch {
	case e.Code != "":
		return fmt.Sprintf("pulsight stream: closed with %d %s: %s", e.Status, e.Code, e.Message)
	case e.err != nil:
		return fmt.Sprintf("pulsight stream: connection lost: %v", e.err)
	case e.Reason != "":
		return fmt.Sprintf("pulsight stream: closed with %d: %s", e.Status, e.Reason)
	}
	return fmt.Sprintf("pulsight stream: closed with %d", e.Status)
}

// Unwrap returns the REST client's typed error for the codes the two share
// (*pulsight.MissingScopeError, *pulsight.CreditExhaustedError, *pulsight.RateLimitedError),
// and the transport error behind a 1006.
func (e *CloseError) Unwrap() error {
	switch e.Code {
	case CodeMissingScope:
		return &pulsight.MissingScopeError{Message: e.Message}
	case CodeCreditExhausted:
		return &pulsight.CreditExhaustedError{Pool: "api"}
	case CodeRateLimited:
		return &pulsight.RateLimitedError{}
	}
	return e.err
}

// HandshakeError is an upgrade the server answered with an HTTP status instead of a
// connection.
type HandshakeError struct {
	StatusCode int
	message    string
	err        error
}

func (e *HandshakeError) Error() string {
	if e.message != "" {
		return fmt.Sprintf("pulsight stream: the upgrade was answered with HTTP %d: %s", e.StatusCode, e.message)
	}
	return fmt.Sprintf("pulsight stream: the upgrade was answered with HTTP %d", e.StatusCode)
}

// Unwrap returns the REST client's typed error for a 401 or 403 whose body is the API's error
// (*pulsight.MissingScopeError for a 403, *pulsight.APIError for a 401), and nil otherwise.
func (e *HandshakeError) Unwrap() error {
	return e.err
}

func handshakeError(resp *http.Response) *HandshakeError {
	he := &HandshakeError{StatusCode: resp.StatusCode}
	if (resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden) || resp.Body == nil {
		return he
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, handshakeBodyLimit))
	var payload struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &payload) != nil || payload.Error == "" {
		return he
	}
	answer := *resp
	answer.Body = io.NopCloser(bytes.NewReader(body))
	he.message, he.err = payload.Error, pulsight.ErrorFromResponse(&answer)
	return he
}

// BufferOverflowError ends a stream whose caller fell behind: its inbound buffer held Capacity
// messages when the next one arrived.
type BufferOverflowError struct {
	Capacity int
}

func (e *BufferOverflowError) Error() string {
	return fmt.Sprintf("pulsight stream: the caller fell %d messages behind, the inbound buffer's capacity", e.Capacity)
}

// RequestError is the server's refusal of a whole join or leave.
type RequestError struct {
	Code    Code
	Message string
}

func (e *RequestError) Error() string {
	return fmt.Sprintf("pulsight stream: %s: %s", e.Code, e.Message)
}

const (
	statusNormal         = 1000
	statusGoingAway      = 1001
	statusNoStatus       = 1005
	statusAbnormal       = 1006
	statusMessageTooBig  = 1009
	statusInternal       = 1011
	statusServiceRestart = 1012
	statusTryAgain       = 1013
	statusBadGateway     = 1014
	statusStreamLimit    = 4004
	statusSlowConsumer   = 4008
	statusPingTimeout    = 4011
	statusReplaced       = 4013

	handshakeBodyLimit = 4 << 10
)

func reconnectsOn(status int) bool {
	switch status {
	case statusGoingAway, statusNoStatus, statusAbnormal, statusInternal, statusServiceRestart,
		statusTryAgain, statusBadGateway, statusSlowConsumer, statusPingTimeout:
		return true
	}
	return false
}

func waitsLonger(status int) bool {
	return status == statusServiceRestart || status == statusTryAgain || status == statusBadGateway
}

func transientStatus(code int) bool {
	return code == 429 || code >= 500
}
