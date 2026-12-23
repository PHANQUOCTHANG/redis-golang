package core

import (
	"slices"
	"strings"

	"github.com/PHANQUOCTHANG/redis-golang/internal/command"
	"github.com/PHANQUOCTHANG/redis-golang/internal/datastruct/glob"
)

// Pub/Sub: PUBLISH delivers a message to every client subscribed to the
// channel, and to every client subscribed to a pattern matching it. A
// message is not stored: a client that is not subscribed at that moment
// never gets it.
//
// Delivery appends the message to the subscriber's reply buffer and puts
// the subscriber in the list of replies to hand out at the end of the loop
// iteration, like any reply. A subscriber that does not read its messages
// is disconnected by its output buffer limit, so it cannot make the server
// hold an unbounded backlog (see the pubsub client class).
//
// PUBLISH is not written to the AOF: messages are not data. (Redis sends
// it to replicas; that comes with replication.)

type pubsub struct {
	// channels maps a channel to its subscribers, in subscription order.
	channels map[string][]*command.Client
	// patterns maps a pattern to its subscribers, in subscription order.
	patterns map[string][]*command.Client
}

const errPubSubContext = "only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"

func (s *Server) registerPubSubCommands() {
	s.pubsub = pubsub{channels: make(map[string][]*command.Client), patterns: make(map[string][]*command.Client)}
	flags := command.FlagPubSub | command.FlagNoScript | command.FlagLoading | command.FlagStale
	r := s.registry
	r.Register(&command.Command{Name: "subscribe", Arity: -2, Flags: flags, Handler: s.subscribeCommand})
	r.Register(&command.Command{Name: "unsubscribe", Arity: -1, Flags: flags, Handler: s.unsubscribeCommand})
	r.Register(&command.Command{Name: "psubscribe", Arity: -2, Flags: flags, Handler: s.psubscribeCommand})
	r.Register(&command.Command{Name: "punsubscribe", Arity: -1, Flags: flags, Handler: s.punsubscribeCommand})
	r.Register(&command.Command{Name: "publish", Arity: 3,
		Flags:   command.FlagPubSub | command.FlagLoading | command.FlagStale | command.FlagFast,
		Handler: s.publishCommand})
	meta := command.FlagPubSub | command.FlagLoading | command.FlagStale
	r.Register(&command.Command{Name: "pubsub", Arity: -2, Flags: meta, Subcommands: map[string]*command.Command{
		"channels": {Name: "channels", Arity: -2, Flags: meta, Handler: s.pubsubChannels},
		"numsub":   {Name: "numsub", Arity: -2, Flags: meta, Handler: s.pubsubNumsub},
		"numpat":   {Name: "numpat", Arity: 2, Flags: meta | command.FlagFast, Handler: s.pubsubNumpat},
		"help":     {Name: "help", Arity: 2, Flags: meta, Handler: pubsubHelp},
	}})
}

// allowedWhileSubscribed: in RESP2 a subscribed connection only carries
// Pub/Sub messages, so it may only send these commands. RESP3 tells
// messages (pushes) from replies, so there any command is allowed.
func allowedWhileSubscribed(c *command.Client, cmd *command.Command) bool {
	if c.Sub.Count() == 0 || c.Reply.RESP3() {
		return true
	}
	switch cmd.FullName() {
	case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ssubscribe", "sunsubscribe",
		"ping", "quit", "reset":
		return true
	}
	return false
}

// SUBSCRIBE channel [channel ...]
func (s *Server) subscribeCommand(c *command.Ctx, args [][]byte) {
	for _, ch := range args[1:] {
		name := string(ch)
		if c.Sub.Channels.Add(name) {
			s.pubsub.channels[name] = append(s.pubsub.channels[name], c.Client)
		}
		replySubscription(c.Client, "subscribe", ch)
	}
	s.updateClientClass(c.Client)
}

// PSUBSCRIBE pattern [pattern ...]
func (s *Server) psubscribeCommand(c *command.Ctx, args [][]byte) {
	for _, p := range args[1:] {
		name := string(p)
		if c.Sub.Patterns.Add(name) {
			s.pubsub.patterns[name] = append(s.pubsub.patterns[name], c.Client)
		}
		replySubscription(c.Client, "psubscribe", p)
	}
	s.updateClientClass(c.Client)
}

// UNSUBSCRIBE [channel ...]: without arguments, from every channel.
func (s *Server) unsubscribeCommand(c *command.Ctx, args [][]byte) {
	s.unsubscribe(c.Client, args[1:], false, true)
	s.updateClientClass(c.Client)
}

// PUNSUBSCRIBE [pattern ...]: without arguments, from every pattern.
func (s *Server) punsubscribeCommand(c *command.Ctx, args [][]byte) {
	s.unsubscribe(c.Client, args[1:], true, true)
	s.updateClientClass(c.Client)
}

// updateClientClass gives a client the output buffer limit of its class:
// pubsub while it has a subscription, normal otherwise. Before AUTH the
// normal limit is lowered to maxUnauthOutput.
func (s *Server) updateClientClass(c *command.Client) {
	conn := s.connOf[c]
	if conn == nil {
		return
	}
	limit := s.cfg.OutputLimitNormal
	switch {
	case c.Sub.Count() > 0:
		limit = s.cfg.OutputLimitPubSub
	case !c.Authenticated && (limit.Hard <= 0 || limit.Hard > maxUnauthOutput):
		limit.Class, limit.Hard = "unauthenticated", maxUnauthOutput
	}
	conn.SetOutputLimit(limit)
}

// unsubscribe removes c from the given channels (or patterns), from all
// of them when names is empty, replying once per name if notify is set.
func (s *Server) unsubscribe(c *command.Client, names [][]byte, patterns, notify bool) {
	set, index, kind := &c.Sub.Channels, s.pubsub.channels, "unsubscribe"
	if patterns {
		set, index, kind = &c.Sub.Patterns, s.pubsub.patterns, "punsubscribe"
	}
	if len(names) == 0 {
		if set.Len() == 0 {
			if notify {
				replySubscription(c, kind, nil)
			}
			return
		}
		for _, n := range set.Values() {
			names = append(names, []byte(n))
		}
	}
	for _, n := range names {
		name := string(n)
		if set.Remove(name) {
			subs := slices.DeleteFunc(index[name], func(o *command.Client) bool { return o == c })
			if len(subs) == 0 {
				delete(index, name)
			} else {
				index[name] = subs
			}
		}
		if notify {
			replySubscription(c, kind, n)
		}
	}
}

// replySubscription writes a (un)subscribe confirmation: its kind, the
// channel or pattern (nil: none), and the client's subscription count.
func replySubscription(c *command.Client, kind string, name []byte) {
	pushHeader(c, 3)
	c.Reply.BulkString(kind)
	if name == nil {
		c.Reply.NullBulk()
	} else {
		c.Reply.Bulk(name)
	}
	c.Reply.Integer(int64(c.Sub.Count()))
}

// pushHeader starts an out-of-band message: a RESP3 push, an array in
// RESP2.
func pushHeader(c *command.Client, n int) { c.Reply.PushHeader(n) }

// PUBLISH channel message: the reply is the number of deliveries.
func (s *Server) publishCommand(c *command.Ctx, args [][]byte) {
	c.Reply.Integer(int64(s.publish(args[1], args[2])))
}

func (s *Server) publish(channel, msg []byte) int {
	n := 0
	for _, sub := range s.pubsub.channels[string(channel)] {
		pushHeader(sub, 3)
		sub.Reply.BulkString("message")
		sub.Reply.Bulk(channel)
		sub.Reply.Bulk(msg)
		s.replyLater(sub)
		n++
	}
	for pattern, subs := range s.pubsub.patterns {
		if !glob.Match([]byte(pattern), channel) {
			continue
		}
		for _, sub := range subs {
			pushHeader(sub, 4)
			sub.Reply.BulkString("pmessage")
			sub.Reply.BulkString(pattern)
			sub.Reply.Bulk(channel)
			sub.Reply.Bulk(msg)
			s.replyLater(sub)
			n++
		}
	}
	return n
}

// PUBSUB CHANNELS [pattern]: the channels with at least one subscriber.
func (s *Server) pubsubChannels(c *command.Ctx, args [][]byte) {
	if len(args) > 3 {
		c.Reply.Error("ERR unknown subcommand or wrong number of arguments for '" + string(args[1]) + "'. Try PUBSUB HELP.")
		return
	}
	var out []string
	for ch := range s.pubsub.channels {
		if len(args) == 2 || glob.Match(args[2], []byte(ch)) {
			out = append(out, ch)
		}
	}
	slices.Sort(out)
	c.Reply.ArrayHeader(len(out))
	for _, ch := range out {
		c.Reply.BulkString(ch)
	}
}

// PUBSUB NUMSUB [channel ...]: channel, subscriber count, for each one.
// A flat array even in RESP3, as in Redis 7.4.
func (s *Server) pubsubNumsub(c *command.Ctx, args [][]byte) {
	c.Reply.ArrayHeader(2 * (len(args) - 2))
	for _, ch := range args[2:] {
		c.Reply.Bulk(ch)
		c.Reply.Integer(int64(len(s.pubsub.channels[string(ch)])))
	}
}

// PUBSUB NUMPAT: the number of distinct patterns subscribed to.
func (s *Server) pubsubNumpat(c *command.Ctx, _ [][]byte) {
	c.Reply.Integer(int64(len(s.pubsub.patterns)))
}

func pubsubHelp(c *command.Ctx, _ [][]byte) {
	lines := []string{
		"PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
		"CHANNELS [<pattern>]",
		"    Return the currently active channels matching a <pattern> (default: '*').",
		"NUMPAT",
		"    Return number of subscriptions to patterns.",
		"NUMSUB [<channel> ...]",
		"    Return the number of subscribers for the specified channels, excluding",
		"    pattern subscriptions(default: no channels).",
		"HELP",
		"    Print this help.",
	}
	c.Reply.ArrayHeader(len(lines))
	for _, l := range lines {
		c.Reply.SimpleString(l)
	}
}

// pubsubContextError is the reply to a command a subscribed RESP2 client
// may not send.
func pubsubContextError(cmd *command.Command) string {
	return "ERR Can't execute '" + strings.ToLower(cmd.FullName()) + "': " + errPubSubContext
}
