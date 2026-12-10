package stream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/coder/websocket"
	pulsight "github.com/pulsight-xyz/pulsight-go"
)

type goldenFrame struct {
	Name  string `json:"name"`
	Frame string `json:"frame"`
	Close *struct {
		Code   int    `json:"code"`
		Reason string `json:"reason"`
	} `json:"close"`
}

func loadGolden(t *testing.T) []goldenFrame {
	t.Helper()
	b, err := os.ReadFile("testdata/golden-frames.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Frames []goldenFrame `json:"frames"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Frames) == 0 {
		t.Fatal("the golden file holds no frame")
	}
	return doc.Frames
}

type goldenCloseRule struct {
	Close  *int   `json:"close"`
	HTTP   string `json:"http"`
	Action string `json:"action"`
	Except *struct {
		Action string `json:"action"`
	} `json:"except"`
}

func loadGoldenCloses(t *testing.T) []goldenCloseRule {
	t.Helper()
	b, err := os.ReadFile("testdata/golden-frames.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Closes []goldenCloseRule `json:"closes"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Closes) == 0 {
		t.Fatal("the golden file holds no close list")
	}
	return doc.Closes
}

func verdict(retry, busy bool) string {
	switch {
	case !retry:
		return "final"
	case busy:
		return "wait"
	}
	return "reconnect"
}

func answerClass(status int) string {
	switch {
	case status == http.StatusTooManyRequests:
		return "429"
	case status >= 500:
		return "5xx"
	}
	return "other"
}

func goldenNamed(t *testing.T, name string) string {
	t.Helper()
	for _, g := range loadGolden(t) {
		if g.Name == name {
			return g.Frame
		}
	}
	t.Fatalf("no golden frame is named %s", name)
	return ""
}

func decodeValue(t *testing.T, b []byte) any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	return v
}

func jsonDiff(want, got any, path string) string {
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return path
		}
		keys := make([]string, 0, len(w)+len(g))
		for k := range w {
			keys = append(keys, k)
		}
		for k := range g {
			if _, ok := w[k]; !ok {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			wv, inWant := w[k]
			gv, inGot := g[k]
			switch {
			case !inGot:
				return path + "." + k + " is missing"
			case !inWant:
				return path + "." + k + " is extra"
			}
			if d := jsonDiff(wv, gv, path+"."+k); d != "" {
				return d
			}
		}
		return ""
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return path
		}
		for i := range w {
			if d := jsonDiff(w[i], g[i], fmt.Sprintf("%s[%d]", path, i)); d != "" {
				return d
			}
		}
		return ""
	case json.Number:
		g, ok := got.(json.Number)
		if !ok {
			return path
		}
		wr, okW := new(big.Rat).SetString(string(w))
		gr, okG := new(big.Rat).SetString(string(g))
		if !okW || !okG || wr.Cmp(gr) != 0 {
			return path
		}
		return ""
	}
	if !reflect.DeepEqual(want, got) {
		return path
	}
	return ""
}

func TestEveryGoldenFrameDecodesToItsTypeAndReencodesToTheSameJSON(t *testing.T) {
	for _, g := range loadGolden(t) {
		if g.Frame == "" {
			continue
		}
		t.Run(g.Name, func(t *testing.T) {
			parsed := parseFrame([]byte(g.Frame))
			switch m := parsed.(type) {
			case *Unknown:
				t.Fatalf("decoded as an unknown %q message", m.Type)
			case *Event:
				if m.DecodeErr != nil {
					t.Fatal(m.DecodeErr)
				}
				newPayload, known := payloadOf[m.Kind]
				if !known {
					t.Fatalf("kind %q has no payload type", m.Kind)
				}
				if want := reflect.TypeOf(newPayload()); reflect.TypeOf(m.Data) != want {
					t.Fatalf("kind %q decoded into %T, want %v", m.Kind, m.Data, want)
				}
			}
			b, err := json.Marshal(parsed)
			if err != nil {
				t.Fatal(err)
			}
			if d := jsonDiff(decodeValue(t, []byte(g.Frame)), decodeValue(t, b), "$"); d != "" {
				t.Errorf("the re-encoded frame differs at %s\n got %s\nwant %s", d, b, g.Frame)
			}
		})
	}
}

func TestTheGoldenFramesHoldEveryKindMessageAndCode(t *testing.T) {
	kinds, types, codes := map[Kind]bool{}, map[string]bool{}, map[Code]bool{}
	for _, g := range loadGolden(t) {
		if g.Frame == "" {
			continue
		}
		var f struct {
			Type    string `json:"type"`
			Kind    Kind   `json:"kind"`
			Code    Code   `json:"code"`
			Refused []struct {
				Code Code `json:"code"`
			} `json:"refused"`
		}
		if err := json.Unmarshal([]byte(g.Frame), &f); err != nil {
			t.Fatal(err)
		}
		types[f.Type], kinds[f.Kind], codes[f.Code] = true, true, true
		for _, r := range f.Refused {
			codes[r.Code] = true
		}
	}
	for kind := range payloadOf {
		if !kinds[kind] {
			t.Errorf("no golden event of kind %s", kind)
		}
	}
	for _, typ := range []string{"welcome", "joined", "left", "pong", "error", "event", "gap", "usage"} {
		if !types[typ] {
			t.Errorf("no golden %s message", typ)
		}
	}
	for _, code := range []Code{
		CodeAuthRequired, CodeUnauthenticated, CodeMissingScope, CodeCredentialNotAllowed,
		CodeAccountInactive, CodeStreamsNotInPlan, CodeStreamLimit, CodeCreditExhausted,
		CodeMonthlyCap, CodeLimitsReduced, CodeSlowConsumer, CodeProtocolError, CodeRateLimited,
		CodePingTimeout, CodeEgressLimit, CodeBadRequest, CodeInvalidRoom, CodeRoomLimit,
		CodeFirehoseNotInPlan, CodeFirehoseSeatsFull, CodeCapacity, CodeRoomUnavailable,
	} {
		if !codes[code] {
			t.Errorf("no golden message carries %s", code)
		}
	}
}

func TestEveryGoldenCloseIsClassifiedByTheReconnectRule(t *testing.T) {
	actions := map[int]string{}
	for _, rule := range loadGoldenCloses(t) {
		if rule.Close != nil {
			actions[*rule.Close] = rule.Action
		}
	}
	for _, g := range loadGolden(t) {
		if g.Close == nil {
			continue
		}
		t.Run(g.Name, func(t *testing.T) {
			var fatal *errorFrame
			if g.Frame != "" {
				f, ok := parseFrame([]byte(g.Frame)).(*errorFrame)
				if !ok || !f.Fatal {
					t.Fatalf("a close's frame is a fatal error, got %s", g.Frame)
				}
				fatal = f
			}
			err := fmt.Errorf("read: %w", websocket.CloseError{Code: websocket.StatusCode(g.Close.Code), Reason: g.Close.Reason})
			cause := causeOf(err, fatal)
			if cause.Status != g.Close.Code || cause.Reason != g.Close.Reason {
				t.Errorf("cause %d %q, want %d %q", cause.Status, cause.Reason, g.Close.Code, g.Close.Reason)
			}
			if fatal != nil && (cause.Code != fatal.Code || cause.Message != fatal.Message) {
				t.Errorf("cause carries %s %q, want %s %q", cause.Code, cause.Message, fatal.Code, fatal.Message)
			}
			action, ok := actions[g.Close.Code]
			if !ok {
				t.Fatalf("the close list has no %d", g.Close.Code)
			}
			if got := reconnectsOn(cause.Status); got != (action != "final") {
				t.Errorf("reconnects on %d: %v, the list says %s", g.Close.Code, got, action)
			}
		})
	}
}

func TestEveryLineOfTheCloseListIsTheSDKsVerdict(t *testing.T) {
	answers := map[string]string{}
	for _, rule := range loadGoldenCloses(t) {
		if rule.Close == nil {
			answers[rule.HTTP] = rule.Action
			continue
		}
		err := &CloseError{Status: *rule.Close}
		if got := verdict(retryable(err, false)); got != rule.Action {
			t.Errorf("close %d: %s, the list says %s", *rule.Close, got, rule.Action)
		}
		held := rule.Action
		if rule.Except != nil {
			held = rule.Except.Action
		}
		if got := verdict(retryable(err, true)); got != held {
			t.Errorf("close %d while a dropped connection may hold the slot: %s, the list says %s", *rule.Close, got, held)
		}
	}
	for status := 100; status < 600; status++ {
		want, ok := answers[answerClass(status)]
		if !ok {
			t.Fatalf("the close list has no line for HTTP %d", status)
		}
		if got := verdict(retryable(&HandshakeError{StatusCode: status}, false)); got != want {
			t.Errorf("HTTP %d: %s, the list says %s", status, got, want)
		}
	}
}

func TestAFatalCloseUnwrapsToTheRESTClientsTypedError(t *testing.T) {
	cases := map[string]func(error) bool{
		"error.fatal.MISSING_SCOPE": func(err error) bool {
			var e *pulsight.MissingScopeError
			return errors.As(err, &e) && strings.Contains(e.Message, "stream:read")
		},
		"error.fatal.CREDIT_EXHAUSTED": func(err error) bool {
			var e *pulsight.CreditExhaustedError
			return errors.As(err, &e)
		},
		"error.fatal.RATE_LIMITED": func(err error) bool {
			var e *pulsight.RateLimitedError
			return errors.As(err, &e)
		},
	}
	for name, matches := range cases {
		fatal := parseFrame([]byte(goldenNamed(t, name))).(*errorFrame)
		cause := causeOf(websocket.CloseError{Code: websocket.StatusCode(closeStatusOf[fatal.Code]), Reason: string(fatal.Code)}, fatal)
		if !matches(cause) {
			t.Errorf("%s: %v does not unwrap to the REST client's error", name, cause)
		}
	}
}

func TestTheAwkwardGoldenValuesKeepTheirMeaning(t *testing.T) {
	two64 := new(big.Int).Lsh(big.NewInt(1), 64)

	complete := parseFrame([]byte(goldenNamed(t, "event.curve.complete"))).(*Event).Data.(*Curve)
	if complete.Done == nil || complete.Done.Int().Cmp(two64) <= 0 || complete.Done.String() != "23058430092136939520" {
		t.Errorf("done %v, want 23058430092136939520 held whole", complete.Done)
	}
	if complete.Target == nil || complete.Target.Int().Cmp(two64) != 0 {
		t.Errorf("target %v, want 2^64", complete.Target)
	}

	unmeasured := parseFrame([]byte(goldenNamed(t, "event.curve.unmeasured"))).(*Event).Data.(*Curve)
	if unmeasured.Done != nil || unmeasured.Target != nil || unmeasured.QuoteMint != nil || unmeasured.TargetValue != nil {
		t.Errorf("an unmeasured curve's done, target, quote mint and target value are null, got %+v", unmeasured)
	}

	leg := parseFrame([]byte(goldenNamed(t, "event.leg"))).(*Event).Data.(*Leg)
	unpricedLeg := parseFrame([]byte(goldenNamed(t, "event.leg.unpriced"))).(*Event).Data.(*Leg)
	if !moneyWithOneNull(leg.Value) && !moneyWithOneNull(unpricedLeg.Value) {
		t.Errorf("no leg value keeps one figure null: %+v, %+v", leg.Value, unpricedLeg.Value)
	}

	created := parseFrame([]byte(goldenNamed(t, "event.pool_created"))).(*Event).Data.(*PoolCreated)
	if created.QuoteMintID == nil || *created.QuoteMintID != 14834973663119319336 {
		t.Errorf("a ledger id past 2^63 is held whole, got %v", created.QuoteMintID)
	}

	stats := parseFrame([]byte(goldenNamed(t, "event.mint_stats"))).(*Event).Data.(*MintStats)
	if stats.Lifetime.VolumeSol != 63333335333333333 || stats.Lifetime.VolumeUSD != 9500000400000001 {
		t.Errorf("lifetime volumes past 2^53 are held whole, got %d and %d", stats.Lifetime.VolumeSol, stats.Lifetime.VolumeUSD)
	}
	if pnl := parseFrame([]byte(goldenNamed(t, "event.pnl"))).(*Event).Data.(*Pnl); pnl.Version != 9007199254740993 {
		t.Errorf("a pnl version past 2^53 is held whole, got %d", pnl.Version)
	}
}

func moneyWithOneNull(m Money) bool {
	return (m.SOL == nil) != (m.USD == nil)
}
