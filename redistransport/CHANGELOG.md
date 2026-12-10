# Changelog

All notable changes to this transport. Format:
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), with
[semantic versioning](https://semver.org/). Wire-format breaks ship with
migration notes in the corresponding release.

## [0.1.0] - 2026-10-02

Runs on the Mercure 1.x hub instead of the 0.x hub (v0.24.2).

### Upgrading

- 0.x and 1.0 hubs cannot share a Redis stream, so there is no rolling
  upgrade: stop every 0.x hub, then start the 1.0 hubs on a new `stream`
  name, or first delete the old stream, its `lastEventID` key and its
  `presence:*` keys. Presence entries and subscription events changed shape.
  See the README section "Upgrading from a Mercure 0.x hub".
- **Breaking:** numeric and boolean directives (`max_length`,
  `dispatch_shards`, the rate limits and bursts, `db`, the pool knobs, `tls`,
  `tls_insecure_skip_verify`, …) no longer accept `{env.VAR}` placeholders;
  such a value now fails at config load. Write `"{$VAR}"` quoted (so an unset
  variable fails startup) or `{$VAR:default}`, or use a literal. String,
  secret and duration directives still accept `{env.VAR}`.
- **Breaking:** the bare `gob` directive is removed; write `encoding gob`.
- A JSON config adapted from a Caddyfile by a 0.x release and carrying a
  `raw_numeric` or `raw_bool` field fails to load: re-adapt it from the
  Caddyfile.
- Several Redis hubs in one Caddy config must use distinct `stream` names;
  hubs on one stream see each other's updates and subscribers.
- History replay now keeps at most 10,000 entries by default
  (`history_replay_limit`), whatever the retention. A client resuming from a
  `Last-Event-ID` older than those entries gets
  `Mercure-Last-Event-ID: earliest` and no history.
  Raise `history_replay_limit` to allow deeper resumes.

### Changed

- `Mercure-Last-Event-ID` on history replay now follows the protocol: the
  requested ID when the stream holds it, otherwise `earliest`. It used to be
  the last stream entry scanned.
- A subscriber whose `Last-Event-ID` the serving hub does not find now gets no
  history, as with the Bolt transport. The ID may be trimmed past retention,
  never published to the stream, older than the entries the replay keeps,
  or not yet read by the hub's listener. It used to replay the whole retained
  stream. `earliest` still replays every retained entry, up to the replay
  limit described below.
- History replay looks for a UUIDv7 `Last-Event-ID` only among the stream
  entries dated within `clock_skew_margin` of the ID's timestamp. A lookup
  reads up to about publish rate × 2 × `clock_skew_margin` entries. Under a
  replay limit, the read-back that finds the replay range's start reads up to
  that limit. A miss used to scan the whole retained stream. An ID whose
  entry is dated more than the margin from it is no longer found and
  replays nothing. A publisher clock ahead of or behind Redis's by more than
  the margin causes this. IDs that are not UUIDv7 are still
  scanned from the start.
- The clock drift between the hub and Redis is measured at startup and then
  every minute, and `mercure_redis_clock_drift_seconds` follows each sample. A
  sample over half of `clock_skew_margin` logs a Warn; the threshold used to
  be a fixed second, checked at startup only.
- The `hub_assigned_event_ids` directive (`WithHubAssignedEventIDs`), off by
  default, declares that every event ID is a `urn:uuid:` UUIDv7, as the hub assigns.
  History replay then answers any other `Last-Event-ID` as not found without
  reading Redis, so a client-chosen ID cannot force a scan of the whole replay range. Enable
  it only when every event ID is a `urn:uuid:` UUIDv7, such as the IDs the hub
  assigns: replay answers any other ID as not found even when the stream holds
  it.
- The admission gate's `429` `Retry-After` is now a whole number of seconds
  drawn uniformly from `ceil(base)` to `ceil(1.5×base)`, inclusive, where base
  is `subscriber_retry_after`. The jitter used to be finer than a second and
  was then rounded up, so a `2s` base almost always sent `3`.
- `mercure_redis_history_replay_fallback_total` keeps its name and still counts
  requests whose ID is not found. The `mercure.history.full_scan` span attribute
  is renamed `mercure.history.not_found`. The Info log for a not-found ID is now
  `redis transport: requested Last-Event-ID not found in the replay range; no history is replayed`,
  and the XRANGE failure log no longer has a `replay_pass` field.
- The error returned on an XRANGE failure no longer names a pass. The transport
  dashboard's "History replay fallback rate" panel is renamed "History replay
  not-found rate".
- Presence entries in Redis no longer carry subscribers' access-token claims,
  private topics or requested `Last-Event-ID`; the subscription API output is
  unchanged.
- An update whose encoded form exceeds 64 MiB is rejected at publish with
  `413` instead of being stored and then dropped by every node. It counts as
  `mercure_updates_failed_total{reason="validation"}`, not as a transport
  publish error.
- Stream entries whose `id` or `type` is not a valid SSE field value under
  1.0's rules (invalid UTF-8, a control character, or a Unicode format
  character) are dropped and counted in
  `mercure_redis_stream_decode_errors_total{kind="forbidden_sse_chars"}`.
  0.x dropped only CR, LF and NUL. Each drop logs
  `redis transport: dropping stream entry: invalid UTF-8, a control character or a Unicode format character in the id or type field`
  at Error.
- `history_replay_concurrency` defaults to half the go-redis pool size, at
  least 1 and at most 20, instead of a fixed 20.
- `subscriber_rate_limit` is enforced only by the admission gate, which sheds
  over-rate HTTP subscribers with `429`; a programmatic `AddSubscriber` call
  is no longer rate limited.
- History replay keeps only the newest stream entries, on any topic. The new
  `history_replay_limit` directive (`WithHistoryReplayLimit`) sets how many:
  10,000 by default, `0` to disable it. The default is fixed: unlike the Bolt
  transport's limit, the larger of its `size` and 10,000, it does not grow
  with `max_length`. Resume depth is whichever is shorter: the retained
  entries or the newest `history_replay_limit` entries. A subscription with
  URL Pattern or URI Template matchers, its own or in the token's `subscribe`
  claim, keeps its own limit instead when that is smaller. That limit is
  100,000 divided by the number of those matchers, and it still applies with
  `history_replay_limit 0`. A `Last-Event-ID` older than the entries the
  replay keeps gets `Mercure-Last-Event-ID: earliest` and no history. A
  subscription with only exact topics or `*` used to read every entry from
  its ID to the end of the replay.
- The listener keeps a ring of recent stream IDs. Once it has processed as
  many entries as a replay keeps, since the transport started or since a
  reset, the ring gives the replay's start with no Redis read. A reset is a
  `NOGROUP` recreate, or an `XREADGROUP` or `XACK` error. A UUIDv7 dated more
  than `clock_skew_margin` before the replay range's start is then reported
  as not found without a Redis read. One dated before the range's start by at
  most `clock_skew_margin` costs one small `XRANGE`. Any other resume scans
  forward at most as many entries as the replay keeps. The ring holds
  `history_replay_limit` IDs, 16 bytes each, allocated at startup (160 KB at
  the default). Deleting entries from the middle of the stream (`XDEL`) is
  not supported. A replay can then keep fewer entries than the limit, until
  the hub has processed as many new entries as the replay keeps, or the ring
  resets. A failover can also lose entries unseen: by default, go-redis
  retries `XREADGROUP` on a dropped connection, so the listener sees no
  error. Such a failover narrows the replay range the same way.
- Until the ring holds as many IDs as a replay keeps, applying the replay
  limit costs an `XLEN`, plus an `XREVRANGE` read-back when the stream holds
  more entries than the limit. A resume from a UUIDv7 near the tail reads
  back only to `clock_skew_margin` before the ID's timestamp. A resume from
  `earliest`, or from an ID that is not a UUIDv7 while `hub_assigned_event_ids`
  is off, reads the replay range back and then forward: up to twice the replay
  limit. A failed `XLEN` or `XREVRANGE` fails the replay, as a failed `XRANGE`
  does, and logs `redis transport: history replay window lookup failed` at
  Error.
- A `HEAD` subscribe request now gets the stream's headers and opens no stream;
  it used to open one. With this transport, an admitted `HEAD` still uses a
  `subscriber_rate_limit` token and holds a `subscriber_max_count` slot until
  it is answered. A shed one gets the same `429` or `503` as a `GET`.

### Removed

- Metrics: `mercure_redis_pre_binding_metric_drops_total`,
  `mercure_redis_history_cursor_rejected_total`,
  `mercure_redis_subscriber_rate_limited_total`,
  `mercure_redis_presence_read_skipped_total`, and the
  `reason="summary_marshal_failed"` series of
  `mercure_redis_presence_fallback_total`. Their panels are gone from the
  bundled transport dashboard.
- `WithSubscriberListCacheSize` (Go API). The hub's
  `subscriber_list_cache_size` directive has no effect with this transport,
  which matches through a per-shard topic index.

### Hub

- **Breaking:** `require_claim_header` answers a missing, empty or repeated
  bound header with `400`, and a claim that does not authorize the header
  with `403` (`insufficient_scope`); an unusable claim stays `401`.
- `require_claim_value <claim> <value...>` requires a token claim to hold
  one of the listed values.
- `count_subscribers` on a `require_claim_header` binding counts connected
  subscribers per header value in `mercure_subscribers_by_binding_value`.

[0.1.0]: https://github.com/lzrf0cuz/mercure/releases/tag/redistransport%2Fv0.1.0
