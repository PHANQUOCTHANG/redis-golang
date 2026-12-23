package network

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
)

// A client that sends large commands faster than they are parsed always has
// more in the read buffer. They must still reach the executor in small
// batches: until then nothing can count or limit them.
func TestBatchIsBoundedInBytes(t *testing.T) {
	const commands, argSize = 64, 100 << 10
	client, server := net.Pipe()
	defer client.Close()
	c := &Conn{nc: server, log: slog.New(slog.NewTextHandler(io.Discard, nil)), wake: make(chan struct{}, 1), quit: make(chan struct{})}
	c.SetAuthenticated(true) // large commands allowed
	events, done := make(chan Event), make(chan struct{})
	go c.readLoop(events, done, 1024)
	go func() {
		cmd := fmt.Sprintf("*2\r\n$4\r\nECHO\r\n$%d\r\n%s\r\n", argSize, strings.Repeat("x", argSize))
		io.WriteString(client, strings.Repeat(cmd, commands))
		client.Close()
	}()
	got := 0
	for ev := range events {
		if ev.Kind == EventClose {
			break
		}
		size := 0
		for _, cmd := range ev.Commands {
			got++
			for _, a := range cmd {
				size += len(a)
			}
		}
		// The command that crosses the bound still belongs to the batch.
		if size > maxBatchBytes+argSize+4 {
			t.Errorf("one batch holds %d bytes in %d commands", size, len(ev.Commands))
		}
	}
	if got != commands {
		t.Fatalf("%d commands, want %d", got, commands)
	}
}
