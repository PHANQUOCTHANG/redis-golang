package compat

// One connection only: messages between two connections are checked by
// the integration tests. Every script must end unsubscribed, since a
// subscribed RESP2 connection refuses the next script's FLUSHALL.
func init() {
	add("subscribe and unsubscribe",
		"~replies=2 SUBSCRIBE a b", "SUBSCRIBE a", "~replies=2 PSUBSCRIBE p* q?",
		"GET k", "SET k v", "PUBSUB NUMPAT", "PING", "PING hi", "PING a b",
		// Without arguments Redis unsubscribes in hash table order: name
		// them when there are several.
		"UNSUBSCRIBE a", "UNSUBSCRIBE nope", "~replies=2 PUNSUBSCRIBE p* q?",
		"UNSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "PING",
	)
	add("publish and pubsub",
		"PUBLISH ch msg", "PUBLISH ch", "PUBSUB CHANNELS", "PUBSUB CHANNELS *",
		"PUBSUB NUMSUB", "PUBSUB NUMSUB a b", "PUBSUB NUMPAT", "PUBSUB NUMPAT x", "PUBSUB nope",
		"SUBSCRIBE", "PSUBSCRIBE", "PUBSUB",
	)
	add("subscribe inside multi",
		"MULTI", "SUBSCRIBE a", "PING", "EXEC", "PING", "UNSUBSCRIBE",
	)
}
