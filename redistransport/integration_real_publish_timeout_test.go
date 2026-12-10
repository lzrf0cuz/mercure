//go:build real_redis

package redistransport

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/dunglas/mercure"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	realPublishTimeout = 100 * time.Millisecond
	realReadTimeout    = 2 * time.Second
	realPause          = 1500 * time.Millisecond
	realCutBound       = (realPublishTimeout + realPause) / 2
)

// runPausedPublishTimeout stalls the publish script with CLIENT PAUSE WRITE
// (EVAL and EVALSHA are paused as writes). The pause lasts realPause, which is
// shorter than realReadTimeout. It checks that a client with
// ContextTimeoutEnabled gives up at publish_timeout rather than when the pause
// ends, and that it reports the deadline. It also checks that the hub answers
// 504. Not parallel: the pause stalls every client of the shared server.
func runPausedPublishTimeout(t *testing.T, transport *RedisTransport, pause, unpause func(context.Context) error) {
	t.Helper()

	t.Cleanup(func() { _ = unpause(context.Background()) })

	// Warm up: loads the script and opens a pooled connection.
	require.NoError(t, transport.Dispatch(t.Context(), &mercure.Update{
		Topics: []string{"https://example.com/publish-timeout"},
		Data:   "warm-up",
	}))

	hub := newStalledHub(t, transport, realPublishTimeout)

	require.NoError(t, pause(t.Context()))

	elapsed, err := stalledDispatch(t, transport, realPublishTimeout)

	require.NoError(t, unpause(t.Context()))
	require.ErrorIs(t, err, context.DeadlineExceeded, "a publish cut at publish_timeout must report the deadline: %v", err)
	assert.Less(t, elapsed, realCutBound,
		"Dispatch must return at publish_timeout, not when the pause ends (%v)", realPause)

	require.NoError(t, pause(t.Context()))

	code, elapsed := hubPublish(t, hub)

	require.NoError(t, unpause(t.Context()))
	assert.Equal(t, http.StatusGatewayTimeout, code)
	assert.Less(t, elapsed, realCutBound,
		"the 504 must arrive at publish_timeout, not when the pause ends (%v)", realPause)
}

// TestReal_PublishTimeoutCutsPausedCommand runs runPausedPublishTimeout
// against a single-node server, with go-redis's default retries and with
// retries disabled.
func TestReal_PublishTimeoutCutsPausedCommand(t *testing.T) {
	for _, tc := range []struct {
		name       string
		maxRetries int
	}{
		{"default retries", 0},
		{"retries disabled", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := probeRealRedis(t)

			client := redis.NewClient(&redis.Options{
				Addr:                  addr,
				DialTimeout:           2 * time.Second,
				ReadTimeout:           realReadTimeout,
				MaxRetries:            tc.maxRetries,
				ContextTimeoutEnabled: true,
			})

			transport, streamName := buildRealTransport(t, client)

			t.Cleanup(func() {
				_ = transport.Close(context.Background())

				cleanupStreamKeys(addr, streamName)

				_ = client.Close()
			})

			probe := newProbeClient(t, addr)

			runPausedPublishTimeout(
				t, transport,
				func(ctx context.Context) error {
					return probe.Do(ctx, "CLIENT", "PAUSE", realPause.Milliseconds(), "WRITE").Err()
				},
				func(ctx context.Context) error { return probe.Do(ctx, "CLIENT", "UNPAUSE").Err() },
			)
		})
	}
}

// TestReal_Cluster_PublishTimeoutCutsPausedCommand runs runPausedPublishTimeout
// against a cluster, pausing every primary, with go-redis's default retries
// and with retries disabled.
func TestReal_Cluster_PublishTimeoutCutsPausedCommand(t *testing.T) {
	for _, tc := range []struct {
		name       string
		maxRetries int
	}{
		{"default retries", 0},
		{"retries disabled", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addrs := probeRealRedisCluster(t)

			client := redis.NewClusterClient(&redis.ClusterOptions{
				Addrs:                 addrs,
				DialTimeout:           2 * time.Second,
				ReadTimeout:           realReadTimeout,
				MaxRetries:            tc.maxRetries,
				ContextTimeoutEnabled: true,
			})

			transport, streamName := buildRealTransport(t, client)

			t.Cleanup(func() {
				_ = transport.Close(context.Background())

				cleanupClusterStreamKeys(client, streamName)

				_ = client.Close()
			})

			probe := redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs, DialTimeout: 2 * time.Second})

			t.Cleanup(func() { _ = probe.Close() })

			eachMaster := func(args ...any) func(context.Context) error {
				return func(ctx context.Context) error {
					return probe.ForEachMaster(ctx, func(ctx context.Context, c *redis.Client) error {
						return c.Do(ctx, args...).Err()
					})
				}
			}

			runPausedPublishTimeout(
				t, transport,
				eachMaster("CLIENT", "PAUSE", realPause.Milliseconds(), "WRITE"),
				eachMaster("CLIENT", "UNPAUSE"),
			)
		})
	}
}
