package core

import (
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/PHANQUOCTHANG/redis-golang/internal/network"
)

// slowSubscriber subscribes to ch and then stops reading.
func slowSubscriber(t *testing.T, s *Server, ch string) *testConn {
	t.Helper()
	sub := dial(t, s)
	if err := sub.nc.(*net.TCPConn).SetReadBuffer(4 << 10); err != nil {
		t.Fatal(err)
	}
	sub.send(encode("SUBSCRIBE", ch))
	if got := sub.read(); !strings.HasPrefix(got, `["subscribe"`) {
		t.Fatalf("SUBSCRIBE = %s", got)
	}
	return sub
}

// waitClosed reads (and drops) what the server sent until it closes the
// connection.
func waitClosed(t *testing.T, c *testConn, within time.Duration) {
	t.Helper()
	_ = c.nc.SetReadDeadline(time.Now().Add(within))
	if _, err := io.Copy(io.Discard, c.nc); err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatal("the server did not close the connection")
		}
	}
}

// A subscriber that does not read is disconnected at the pubsub hard
// limit; the publisher and the other clients do not slow down.
func TestSlowSubscriberHitsHardLimit(t *testing.T) {
	s := startServer(t, func(c *Config) {
		c.OutputLimitPubSub = network.OutputLimit{Class: "pubsub", Hard: 256 << 10}
	})
	sub := slowSubscriber(t, s, "c")
	pub := dial(t, s)
	msg := strings.Repeat("m", 8<<10)
	start := time.Now()
	delivered := 0
	for i := 0; i < 2000; i++ {
		if pub.do("PUBLISH", "c", msg) == ":0" {
			break // the subscriber is gone
		}
		delivered++
	}
	if delivered == 2000 {
		t.Fatal("16MB published to a subscriber that does not read, and it is still subscribed")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("publishing took %v: the slow subscriber slowed the publisher", d)
	}
	waitClosed(t, sub, 5*time.Second)
	if got := pub.do("PUBSUB", "NUMSUB", "c"); got != `["c" :0]` {
		t.Fatalf("NUMSUB = %s", got)
	}
}

// Over the soft limit, the subscriber is disconnected once it stayed
// there for longer than the allowed time.
func TestSlowSubscriberHitsSoftLimit(t *testing.T) {
	s := startServer(t, func(c *Config) {
		c.OutputLimitPubSub = network.OutputLimit{Class: "pubsub", Soft: 128 << 10, SoftFor: 200 * time.Millisecond}
	})
	sub := slowSubscriber(t, s, "c")
	pub := dial(t, s)
	msg := strings.Repeat("m", 4<<10)
	start := time.Now()
	for {
		if pub.do("PUBLISH", "c", msg) == ":0" {
			break
		}
		if time.Since(start) > 5*time.Second {
			t.Fatal("subscriber over the soft limit was never disconnected")
		}
		time.Sleep(time.Millisecond)
	}
	if d := time.Since(start); d < 200*time.Millisecond {
		t.Fatalf("disconnected after %v, before the soft limit time", d)
	}
	waitClosed(t, sub, 5*time.Second)
}

// A subscriber that reads its messages is never disconnected, however
// many there are.
func TestReadingSubscriberStays(t *testing.T) {
	s := startServer(t, func(c *Config) {
		c.OutputLimitPubSub = network.OutputLimit{Class: "pubsub", Hard: 64 << 10}
	})
	sub, pub := dial(t, s), dial(t, s)
	sub.send(encode("SUBSCRIBE", "c"))
	sub.read()
	msg := strings.Repeat("m", 1<<10)
	for i := range 2000 { // 2MB in all, far over the limit
		if got := pub.do("PUBLISH", "c", msg); got != ":1" {
			t.Fatalf("PUBLISH %d = %s", i, got)
		}
		sub.read()
	}
}

// The class follows the subscriptions: after UNSUBSCRIBE the client is a
// normal client again, with the normal limit.
func TestClientClassFollowsSubscriptions(t *testing.T) {
	s := startServer(t, func(c *Config) {
		c.OutputLimitPubSub = network.OutputLimit{Class: "pubsub", Hard: 64 << 10}
	})
	c := dial(t, s)
	c.do("SET", "big", strings.Repeat("x", 1<<20))
	c.send(encode("SUBSCRIBE", "a"))
	c.read()
	c.send(encode("UNSUBSCRIBE"))
	c.read()
	if got := c.do("STRLEN", "big"); got != ":1048576" {
		t.Fatal(got)
	}
	c.send(encode("GET", "big"))
	got, err := c.r.ReadValue()
	if err != nil || len(got.Str) != 1<<20 {
		t.Fatalf("GET of 1MB as a normal client: %v", err)
	}
}
