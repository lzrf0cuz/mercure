// Package redistransport implements a [Redis Streams] or [Valkey] transport
// for the [Mercure] hub.
//
// It provides multi-node fan-out, history replay, presence tracking,
// sharded dispatch, rate limiting and Prometheus metrics.
//
// # Architecture
//
// Each hub node owns a per-node consumer group on a shared Redis Stream.
// Dispatch always flows through the stream, including to the publishing
// node's own subscribers, so every node sees events in the same
// server-canonical order. Background goroutines send presence heartbeats and
// health PINGs and, when enabled, trim expired entries. They also remove
// consumer groups left by crashed nodes: once at startup, then either
// periodically or, when periodic GC is disabled, once more a presence TTL
// later.
//
// With [WithDispatchShards] above 1, the per-node subscriber set is
// hash-partitioned across worker goroutines. Each shard matches updates
// through an exact-topic index, so matching costs O(matches) rather than
// O(subscribers) for per-topic updates.
//
// # Quick Start
//
//	// ContextTimeoutEnabled lets publish_timeout and the other caller
//	// deadlines cut a command already sent instead of waiting for ReadTimeout.
//	client := redis.NewClient(&redis.Options{Addr: "localhost:6379", ContextTimeoutEnabled: true})
//
//	t, err := redistransport.NewRedisTransport(
//		client,
//		redistransport.WithStreamName("mercure"),
//	)
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer func() {
//		if err := t.Close(context.Background()); err != nil {
//			log.Printf("redistransport close: %v", err)
//		}
//	}()
//
// The transport implements [mercure.Transport], [mercure.TransportSubscribers],
// [mercure.TransportTopicMatcherStore], [mercure.TransportCodec],
// [mercure.TransportHealthChecker], and [mercure.Admitter].
//
// A log handler or codec that panics is unsupported: the transport does not
// recover the panic. Do not register other mercure_redis_* collectors on the
// registry passed to [RedisTransport.RegisterMetricsWith] or
// [WithPrometheusRegisterer].
//
// # Caddy Integration
//
// A Caddy module is provided in the caddy/ subdirectory. Import it with:
//
//	import _ "github.com/lzrf0cuz/mercure/redistransport/caddy"
//
// See docs/configuration.md for the categorized Caddyfile directive
// reference and the [Architecture] section for diagrams of the dispatch and
// presence subsystems.
//
// # Spec compliance
//
// Subscribers may send a Last-Event-ID (header or `last_event_id` query
// parameter) to replay newer events, or the reserved value "earliest" to
// replay the newest retained entries ([Mercure protocol], §Reconciliation). A
// replay keeps only the newest stream entries: [WithHistoryReplayLimit] of
// them (the `history_replay_limit` directive), or fewer for a subscription
// with URL Patterns or URI Templates. A limit of 0 disables only the
// directive's limit: such a subscription's own limit still applies. Resume
// depth is whichever is shorter: the retained entries or the entries a replay
// keeps.
//
// The listener records the IDs it processes in a ring. Once it has processed
// as many entries as a replay keeps, since the transport started or since the
// ring was last reset, the replay finds its start with no Redis read. It then
// scans forward at most that many entries. A UUIDv7 dated more than
// [WithClockSkewMargin] before the replay's start is then reported as not
// found without a Redis read. One dated before the replay's start by at most
// the margin costs one small XRANGE. Until the ring holds that many IDs, the
// replay reads its start back with XLEN, plus XREVRANGE only when the stream
// holds more entries than the replay keeps. A lost consumer group, or a read
// or acknowledgement error, resets the ring.
//
// The Mercure-Last-Event-ID response field is the requested ID when history
// replay finds it. It is "earliest" when "earliest" was requested, when the ID
// is dated past the hub's clock plus [WithClockSkewMargin] (the
// `clock_skew_margin` directive), or when history replay does not find the ID.
// Replay does not find an ID that was trimmed past retention, older than the
// entries the replay keeps, never published to the stream, or not yet read by
// this hub's listener. It also does not find a UUIDv7 whose stream entry is
// dated more than the margin from the ID. With [WithHubAssignedEventIDs],
// replay does not look up an ID that is not a "urn:uuid:" UUIDv7. A subscriber
// whose ID is future-dated or not found gets no history, as in the Bolt
// transport, and receives live events only.
//
// [Redis Streams]: https://redis.io/docs/latest/develop/data-types/streams/
// [Valkey]: https://valkey.io
// [Mercure]: https://github.com/dunglas/mercure
// [Mercure protocol]: https://datatracker.ietf.org/doc/html/draft-dunglas-mercure
// [Architecture]: https://github.com/lzrf0cuz/mercure/blob/fork/main/redistransport/docs/architecture.md#architecture
package redistransport
