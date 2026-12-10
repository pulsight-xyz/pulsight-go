package stream_test

import (
	"context"
	"log"
	"os"

	"github.com/pulsight-xyz/pulsight-go/stream"
)

func Example() {
	ctx := context.Background()
	mint := "9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump"
	s, err := stream.Dial(ctx, os.Getenv("PULSIGHT_API_TOKEN"))
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	results, err := s.Join(ctx, "trades.mint."+mint, "price.mint."+mint)
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range results {
		if !r.Joined() {
			log.Printf("%s refused: %s %s", r.Room, r.Refusal.Code, r.Refusal.Message)
		}
	}

	for {
		msg, err := s.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		switch m := msg.(type) {
		case *stream.Event:
			if t, ok := m.Data.(*stream.Trade); ok {
				log.Println(m.Room, t.Signature, t.Kind, t.Qty)
			}
		case *stream.Gap:
			log.Printf("%s lost events between %+v and %+v: backfill %v from REST", m.Source, m.Last, m.Next, m.Rooms)
		case *stream.Disconnected:
			log.Printf("disconnected by %v: the rooms are stale until the stream reconnects", m.Cause)
		case *stream.Reconnected:
			log.Printf("reconnected after %v: backfill %+v from REST", m.Cause, m.Rooms)
		}
	}
}
