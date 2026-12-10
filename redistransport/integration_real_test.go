//go:build real_redis

package redistransport

// This file contains tests that run against a real Redis/Valkey server. They
// exercise behaviors that miniredis cannot emulate faithfully:
//
//   - INFO server parsing (miniredis returns "section (server) is not supported")
//   - XTRIM MINID with millisecond-precision stream IDs
//   - Real consumer-group error surfaces (NOGROUP, "no such key")
//   - Production version-check flow without withSkipVersionCheck bypass
//
// To run:
//
//	task rt:redis:up      # or task rt:valkey:up
//	go test -tags=real_redis -race ./redistransport/...
//	task rt:redis:down
//
// REDIS_ADDR overrides the default localhost:6379.

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/dunglas/mercure"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// realRedisAddr returns the address from REDIS_ADDR, defaulting to localhost:6379.
// Callers should skip the test if the server is unreachable. That keeps the
// suite from failing when no Redis is available, for example on a laptop
// without the compose stack up.
func realRedisAddr() string {
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		return addr
	}

	return "localhost:6379"
}

// newRealTransport creates a transport connected to the real single-node
// server, skipping the test when the server is unreachable.
func newRealTransport(t *testing.T, opts ...Option) (*RedisTransport, *redis.Client) {
	t.Helper()

	addr := probeRealRedis(t)

	client := redis.NewClient(&redis.Options{
		Addr:        addr,
		DialTimeout: 2 * time.Second,
		ReadTimeout: 2 * time.Second,
	})

	transport, streamName := buildRealTransport(t, client, opts...)

	t.Cleanup(func() {
		_ = transport.Close(context.Background())

		cleanupStreamKeys(addr, streamName)

		_ = client.Close()
	})

	return transport, client
}

// TestReal_VersionValidationAcceptsModernServer verifies the production version
// check accepts a supported Redis/Valkey server via the real INFO command.
// If this test fails, either the server is below the minimum floor, or our
// parser broke.
func TestReal_VersionValidationAcceptsModernServer(t *testing.T) {
	transport, _ := newRealTransport(t)
	assert.NotNil(t, transport, "transport should initialize without withSkipVersionCheck")
}

// TestReal_EndToEndDispatchReceive verifies a full delivery path from publish
// through XREADGROUP to the local subscriber against a real server.
func TestReal_EndToEndDispatchReceive(t *testing.T) {
	transport, _ := newRealTransport(t)

	tss := testTopicMatcherStore()
	sub := mercure.NewLocalSubscriber("", testLogger(), tss)
	sub.SetMatchers(topicMatchers([]string{"https://example.com/real"}), nil)

	require.NoError(t, transport.AddSubscriber(context.Background(), sub))

	err := transport.Dispatch(context.Background(), &mercure.Update{
		Topics: []string{"https://example.com/real"},
		Data:   "hello real redis",
	})
	require.NoError(t, err)

	select {
	case msg := <-sub.Receive():
		assert.Equal(t, "hello real redis", msg.Data)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for message from real server")
	}
}

// TestReal_XTRIMMinIDTrimsExpired verifies that trimByTTL's XTRIM MINID drops
// entries older than event_ttl on a real server.
func TestReal_XTRIMMinIDTrimsExpired(t *testing.T) {
	transport, client := newRealTransport(t, WithEventTTL(10*time.Millisecond))

	for i := range 5 {
		err := transport.Dispatch(context.Background(), &mercure.Update{
			Topics: []string{"https://example.com/trim"},
			Data:   fmt.Sprintf("msg-%d", i),
		})
		require.NoError(t, err)
	}

	// Wait past the TTL, then call the trim directly. WithCleanupInterval
	// defaults to 5m, and a direct call avoids racing with the background
	// goroutine.
	time.Sleep(50 * time.Millisecond)
	transport.trimByTTL(context.Background())

	length, err := client.XLen(context.Background(), "{"+transport.opts.streamName+"}").Result()
	require.NoError(t, err)
	assert.Zero(t, length, "XTRIM MINID should drop all entries older than eventTTL")
}

// TestReal_ZombieGCDestroysOrphanGroup verifies that a consumer group whose
// owning node's presence key is missing gets cleaned up by the GC pass.
func TestReal_ZombieGCDestroysOrphanGroup(t *testing.T) {
	transport, client := newRealTransport(t, WithZombieGCInterval(24*time.Hour))

	streamKey := "{" + transport.opts.streamName + "}"

	// Dispatch to ensure the stream exists so XGroupCreate can succeed.
	require.NoError(t, transport.Dispatch(context.Background(), &mercure.Update{
		Topics: []string{"https://example.com/zombie"},
		Data:   "bootstrap",
	}))

	// Create a synthetic zombie group that no live node owns.
	require.NoError(t, client.XGroupCreate(context.Background(), streamKey,
		"mercure:node:zombie-test-node", "0").Err())

	reclaimZombieGroup(t, transport, streamKey, "mercure:node:zombie-test-node")

	// The owning node's group should no longer be listed.
	groups, err := client.XInfoGroups(context.Background(), streamKey).Result()
	require.NoError(t, err)

	for _, g := range groups {
		assert.NotEqual(t, "mercure:node:zombie-test-node", g.Name,
			"zombie group should have been destroyed")
	}
}

// reclaimZombieGroup runs the two GC passes that destroy group. The first
// only records it as a suspect. The suspect is then seeded presenceTTL old, so
// the second pass destroys it.
func reclaimZombieGroup(t *testing.T, transport *RedisTransport, streamKey, group string) {
	t.Helper()

	transport.gcZombieGroups(context.Background(), streamKey)
	require.Contains(t, zombieSuspectsForTests(transport), group, "the first pass only records the zombie")

	seedZombieSuspectForTests(transport, group, expiredSuspect(transport))
	transport.gcZombieGroups(context.Background(), streamKey)
}

// TestRealStress_ConcurrentAddDispatchRemoveClose runs concurrent
// AddSubscriber/Dispatch/RemoveSubscriber, then checks that Close returns
// promptly and later calls fail with ErrClosedTransport. It needs a real
// server: under -race, miniredis's per-connection goroutines cannot keep up
// with this churn and teardown hangs.
func TestRealStress_ConcurrentAddDispatchRemoveClose(t *testing.T) {
	transport, _ := newRealTransport(t, WithDispatchShards(4))
	runConcurrentStressLoop(t, transport)
}

// TestReal_HistoryReplayResponseLastEventID runs the replay-header cases of
// TestHistoryReplayResponseLastEventID against a real server.
func TestReal_HistoryReplayResponseLastEventID(t *testing.T) {
	t.Parallel()

	runReplayResponseHeaderCases(t, func(t *testing.T) *RedisTransport {
		t.Helper()

		transport, _ := newRealTransport(t)

		return transport
	})
}

func TestReal_HistoryReplayWindow(t *testing.T) {
	t.Parallel()

	runReplayWindowCases(t, func(t *testing.T, opts ...Option) *RedisTransport {
		t.Helper()

		transport, _ := newRealTransport(t, opts...)

		return transport
	})
}

// TestReal_HistoryReplayV7SeekClampedToStreamStart checks, on a real Redis or
// Valkey, that the lookup window's start is clamped to the stream's start
// ("0-0") for a requested UUIDv7 dated within the clock-skew margin of the
// Unix epoch. The window ends clock_skew_margin after the ID's timestamp. The
// stream's entries are dated far later, so the ID is not found and nothing is
// replayed, whether or not the stream holds it.
func TestReal_HistoryReplayV7SeekClampedToStreamStart(t *testing.T) {
	t.Parallel()

	epoch := time.UnixMilli(1000)

	// Both cases replay nothing: the stream holds the ID in one and not in the other.
	cases := []struct {
		name      string
		published bool
	}{
		{"ID in the stream", true},
		{"unknown ID", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			transport, _ := newRealTransport(t)
			x := uuidV7At(t, epoch)

			ids := []string{"", "", ""}
			if tc.published {
				ids[1] = x
			}

			publishReplaySeekEvents(t, transport, "abc", ids)

			sub := mercure.NewLocalSubscriber(x, testLogger(), testTopicMatcherStore())
			require.Equal(t, streamIDEarliest, transport.newReplayStateForTest(sub, "+").seekStreamID)

			assert.Nil(t, replayAfter(t, transport, x))
		})
	}
}

// TestReal_GetSubscribersIsolatedPerStream verifies on a real server that
// glob characters or "}:presence:" in a stream name do not let GetSubscribers
// list another stream's subscribers.
func TestReal_GetSubscribersIsolatedPerStream(t *testing.T) {
	addr := probeRealRedis(t)
	prefix := fmt.Sprintf("mercure-it-glob-%d-", time.Now().UnixNano())

	admin := newProbeClient(t, addr)
	t.Cleanup(func() { deleteIsolatedStreams(admin, prefix) })

	assertPresenceIsolatedPerStream(t, prefix, func(stream string) *RedisTransport {
		return newStreamTransport(t, redis.NewClient(&redis.Options{
			Addr:        addr,
			DialTimeout: 2 * time.Second,
			ReadTimeout: 2 * time.Second,
		}), stream)
	})
}
