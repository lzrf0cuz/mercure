// Copyright (c) Kévin Dunglas <kevin@dunglas.dev>, https://mercure.rocks
// Licensed under AGPL-3.0-only with the Mercure Library Exception, see COPYRIGHT.

package mercure

import (
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"uuid"

	"go.opentelemetry.io/otel/attribute"
)

// Update represents an update to send to subscribers.
//
// Pass an Update by pointer, and build a new one instead of copying one: it
// holds the event serialized once for all its subscribers behind an atomic
// pointer, and go vet reports copies of it. Do not change an Update once it
// is published, because its subscribers may still be reading it.
type Update struct {
	// The Server-Sent Event to send.
	Event

	// The topics' Internationalized Resource Identifier (RFC3987) (will most
	// likely be URLs). The first one is the canonical topic; any others are
	// alternate topics. The update is dispatched to subscribers matching
	// either the canonical topic or any alternate; a private update's
	// audience is the union of the audiences of all its topics.
	Topics []string

	// Private updates can only be dispatched to subscribers authorized to receive them.
	Private bool

	// To print debug information
	Debug bool

	// Shared by the subscribers of the update: the same Update may be fanned out from several goroutines.
	eventCache atomic.Pointer[eventCache]
}

// eventCache holds the event serialized once for all the subscribers of an update.
type eventCache struct {
	// event is never changed: a changed copy gets its own cache.
	event Event
	once  sync.Once
	bytes []byte
}

// LogValue returns the slog representation of an Update, with a bounded
// default field set.
//
// The publisher-controlled type and data are logged only when u.Debug is set:
// Update.Validate does not bound the length of type. The hub sets u.Debug in
// debug mode (WithDebug; Caddy sets it at debug log level). topics and id are
// logged as-is; they are length-capped only by Update.Validate on the
// Hub.Publish path.
//
// LogValue is nil-safe: Bolt logs a possibly nil *Update when it cannot
// unmarshal a history entry, and slog would otherwise log "LogValue panicked".
func (u *Update) LogValue() slog.Value {
	if u == nil {
		return slog.GroupValue()
	}

	attrs := []slog.Attr{
		slog.String("id", u.ID),
		slog.Uint64("retry", u.Retry),
		slog.Any("topics", u.Topics),
		slog.Bool("private", u.Private),
		slog.Int("data_bytes", len(u.Data)),
	}

	if u.Debug {
		attrs = append(attrs, slog.String("type", u.Type), slog.String("data", u.Data))
	}

	return slog.GroupValue(attrs...)
}

// AssignUUID generates a new UUID an assign it to the given update if no ID is already set.
func (u *Update) AssignUUID() {
	if u.ID == "" {
		u.ID = "urn:uuid:" + uuid.NewV7().String()
	}
}

// SpanAttributes returns the OpenTelemetry attributes describing this update.
func (u *Update) SpanAttributes() []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 3)
	if u.ID != "" {
		attrs = append(attrs, attribute.String("mercure.update.id", u.ID))
	}

	return append(attrs,
		attribute.StringSlice("mercure.topics", u.Topics),
		attribute.Bool("mercure.private", u.Private),
	)
}

// cacheEvent lets the subscribers of u share its serialized event. [SubscriberList.MatchAny]
// calls it before fan-out. serializedEvent calls it when no cache matches the current event,
// as on first use by a transport that fans out without MatchAny.
func (u *Update) cacheEvent() {
	if c := u.eventCache.Load(); c == nil || c.event != u.Event {
		u.eventCache.CompareAndSwap(c, &eventCache{event: u.Event})
	}
}

// serializedEvent returns the update in the text/event-stream format.
//
// When [SubscriberList.MatchAny] has not cached the event, as with the Redis
// transport, which matches its subscribers through its own index, the first call
// caches it. The returned bytes are shared, and their capacity is clipped so
// that an append copies them instead of writing into the shared array.
func (u *Update) serializedEvent() []byte {
	c := u.eventCache.Load()
	if c == nil || c.event != u.Event {
		u.cacheEvent()
		c = u.eventCache.Load()
	}

	c.once.Do(func() { c.bytes = slices.Clip([]byte(c.event.String())) })

	return c.bytes
}
