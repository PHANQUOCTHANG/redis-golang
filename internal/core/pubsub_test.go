package core

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestPublishSubscribe(t *testing.T) {
	s := startServer(t, nil)
	sub, pub := dial(t, s), dial(t, s)
	sub.send(encode("SUBSCRIBE", "news", "sport"))
	for _, want := range []string{`["subscribe" "news" :1]`, `["subscribe" "sport" :2]`} {
		if got := sub.read(); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	if got := pub.do("PUBLISH", "news", "hello"); got != ":1" {
		t.Fatalf("PUBLISH = %s", got)
	}
	if got := pub.do("PUBLISH", "nobody", "x"); got != ":0" {
		t.Fatalf("PUBLISH to no one = %s", got)
	}
	if got := sub.read(); got != `["message" "news" "hello"]` {
		t.Fatalf("message = %s", got)
	}
	// Subscribing twice to one channel counts once.
	sub.send(encode("SUBSCRIBE", "news"))
	if got := sub.read(); got != `["subscribe" "news" :2]` {
		t.Fatalf("got %s", got)
	}
	if got := pub.do("PUBLISH", "news", "again"); got != ":1" {
		t.Fatalf("PUBLISH = %s", got)
	}
	if got := sub.read(); got != `["message" "news" "again"]` {
		t.Fatalf("message = %s", got)
	}
}

func TestPatternSubscribe(t *testing.T) {
	s := startServer(t, nil)
	sub, pub := dial(t, s), dial(t, s)
	sub.send(encode("PSUBSCRIBE", "news.*"))
	sub.read()
	sub.send(encode("SUBSCRIBE", "news.it"))
	sub.read()
	// Subscribed to the channel and to a matching pattern: two deliveries.
	if got := pub.do("PUBLISH", "news.it", "go"); got != ":2" {
		t.Fatalf("PUBLISH = %s", got)
	}
	got := []string{sub.read(), sub.read()}
	want := map[string]bool{`["message" "news.it" "go"]`: true, `["pmessage" "news.*" "news.it" "go"]`: true}
	for _, g := range got {
		if !want[g] {
			t.Fatalf("unexpected delivery %s (all: %v)", g, got)
		}
	}
	if got := pub.do("PUBSUB", "NUMPAT"); got != ":1" {
		t.Fatalf("NUMPAT = %s", got)
	}
	sub.send(encode("PUNSUBSCRIBE"))
	if got := sub.read(); got != `["punsubscribe" "news.*" :1]` {
		t.Fatalf("got %s", got)
	}
	if got := pub.do("PUBLISH", "news.fr", "x"); got != ":0" {
		t.Fatalf("PUBLISH after PUNSUBSCRIBE = %s", got)
	}
}

// A subscribed RESP2 connection may only send (un)subscribe commands,
// PING, QUIT and RESET.
func TestSubscribedContext(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	c.send(encode("SUBSCRIBE", "a"))
	c.read()
	want := "-ERR Can't execute 'get': " + errPubSubContext
	if got := c.do("GET", "k"); got != want {
		t.Fatalf("GET = %s", got)
	}
	if got := c.do("PING"); got != `["pong" ""]` {
		t.Fatalf("PING = %s", got)
	}
	if got := c.do("PING", "x"); got != `["pong" "x"]` {
		t.Fatalf("PING x = %s", got)
	}
	c.send(encode("UNSUBSCRIBE"))
	if got := c.read(); got != `["unsubscribe" "a" :0]` {
		t.Fatalf("got %s", got)
	}
	// Back to normal.
	if got := c.do("PING"); got != "+PONG" {
		t.Fatalf("PING = %s", got)
	}
	if got := c.do("UNSUBSCRIBE"); got != `["unsubscribe" $nil :0]` {
		t.Fatalf("UNSUBSCRIBE with nothing = %s", got)
	}
}

func TestPubSubIntrospection(t *testing.T) {
	s := startServer(t, nil)
	a, b, q := dial(t, s), dial(t, s), dial(t, s)
	a.send(encode("SUBSCRIBE", "x", "y"))
	a.read()
	a.read()
	b.send(encode("SUBSCRIBE", "y"))
	b.read()
	b.send(encode("PSUBSCRIBE", "y*", "z*"))
	b.read()
	b.read()
	if got := q.do("PUBSUB", "CHANNELS"); got != `["x" "y"]` {
		t.Fatalf("CHANNELS = %s", got)
	}
	if got := q.do("PUBSUB", "CHANNELS", "x*"); got != `["x"]` {
		t.Fatalf("CHANNELS x* = %s", got)
	}
	if got := q.do("PUBSUB", "NUMSUB", "x", "y", "none"); got != `["x" :1 "y" :2 "none" :0]` {
		t.Fatalf("NUMSUB = %s", got)
	}
	if got := q.do("PUBSUB", "NUMPAT"); got != ":2" {
		t.Fatalf("NUMPAT = %s", got)
	}
}

// A subscriber that disconnects is removed from every channel.
func TestSubscriberDisconnect(t *testing.T) {
	s := startServer(t, nil)
	sub, pub := dial(t, s), dial(t, s)
	sub.send(encode("SUBSCRIBE", "a"))
	sub.read()
	sub.send(encode("PSUBSCRIBE", "a*"))
	sub.read()
	_ = sub.nc.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if pub.do("PUBLISH", "a", "x") == ":0" && pub.do("PUBSUB", "NUMPAT") == ":0" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("subscriptions of a closed connection are still there")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Messages published in a pipeline reach the subscriber in order, and the
// publisher's own replies are not mixed with them.
func TestPublishOrder(t *testing.T) {
	s := startServer(t, nil)
	sub, pub := dial(t, s), dial(t, s)
	sub.send(encode("SUBSCRIBE", "c"))
	sub.read()
	var pipe strings.Builder
	for i := range 100 {
		pipe.WriteString(encode("PUBLISH", "c", strconv.Itoa(i)))
	}
	pub.send(pipe.String())
	for i := range 100 {
		if got := pub.read(); got != ":1" {
			t.Fatalf("PUBLISH %d = %s", i, got)
		}
		if got, want := sub.read(), `["message" "c" "`+strconv.Itoa(i)+`"]`; got != want {
			t.Fatalf("message %d = %s, want %s", i, got, want)
		}
	}
}
