package integration

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestPubSubWithGoRedis(t *testing.T) {
	t.Parallel()
	rdb := client(t)
	ch, pat := key(t, "news"), key(t, "news")+".*"

	sub := rdb.Subscribe(ctx, ch)
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil { // subscription confirmation
		t.Fatal(err)
	}
	if err := sub.PSubscribe(ctx, pat); err != nil {
		t.Fatal(err)
	}
	// PSubscribe only sends the command: wait for its confirmation, or
	// the PUBLISH below may reach the server first.
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	msgs := sub.Channel()

	if n := rdb.Publish(ctx, ch, "hello").Val(); n != 1 {
		t.Fatalf("PUBLISH = %d", n)
	}
	if n := rdb.Publish(ctx, ch+".go", "pattern").Val(); n != 1 {
		t.Fatalf("PUBLISH to pattern = %d", n)
	}
	for _, want := range []redis.Message{
		{Channel: ch, Payload: "hello"},
		{Channel: ch + ".go", Pattern: pat, Payload: "pattern"},
	} {
		select {
		case m := <-msgs:
			if m.Channel != want.Channel || m.Pattern != want.Pattern || m.Payload != want.Payload {
				t.Fatalf("got %+v, want %+v", *m, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no message for %+v", want)
		}
	}
	if n := rdb.PubSubNumSub(ctx, ch).Val()[ch]; n != 1 {
		t.Fatalf("NUMSUB = %d", n)
	}
}

// Several publishers, several subscribers: every subscriber gets every
// message, each publisher's messages in the order it sent them.
func TestPubSubFanOut(t *testing.T) {
	t.Parallel()
	ch := key(t, "c")
	const subscribers, publishers, perPublisher = 4, 4, 100

	var subs []*redis.PubSub
	for range subscribers {
		sub := client(t).Subscribe(ctx, ch)
		t.Cleanup(func() { sub.Close() })
		if _, err := sub.Receive(ctx); err != nil {
			t.Fatal(err)
		}
		subs = append(subs, sub)
	}

	var wg sync.WaitGroup
	for p := range publishers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pub := client(t)
			for i := range perPublisher {
				pub.Publish(ctx, ch, fmt.Sprintf("%d:%d", p, i))
			}
		}()
	}

	for _, sub := range subs {
		next := make([]int, publishers)
		for range publishers * perPublisher {
			m, err := sub.ReceiveMessage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var p, i int
			fmt.Sscanf(m.Payload, "%d:%d", &p, &i)
			if i != next[p] {
				t.Fatalf("publisher %d: got message %d, want %d", p, i, next[p])
			}
			next[p]++
		}
	}
	wg.Wait()
}
