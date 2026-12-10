package redistransport

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errTimeDisabled = errors.New("ERR TIME disabled")

// failTimeHook fails the TIME command, as a server that disallows it does.
type failTimeHook struct{}

func (failTimeHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (failTimeHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "time" {
			cmd.SetErr(errTimeDisabled)

			return errTimeDisabled
		}

		return next(ctx, cmd)
	}
}

func (failTimeHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// newUnboundTransport builds a transport on mr with hooks on its client. Unless
// opts add a registerer, it has none, as in the Caddy module: its metrics are
// bound only by a later RegisterMetricsWith.
func newUnboundTransport(t *testing.T, mr *miniredis.Miniredis, hooks []redis.Hook, opts ...Option) *RedisTransport {
	t.Helper()

	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	for _, h := range hooks {
		client.AddHook(h)
	}

	transport, err := NewRedisTransport(client, slices.Concat([]Option{
		WithLogger(testLogger()),
		WithXReadBlock(50 * time.Millisecond),
		WithHealthInterval(24 * time.Hour),
		WithPresenceInterval(noHeartbeatInterval),
		withSkipPresenceIntervalCheck(),
		withSkipVersionCheck(),
	}, opts)...)
	require.NoError(t, err)
	t.Cleanup(func() { transport.Close(context.Background()) })

	return transport
}

// registeredValue returns the value of the single series of the named counter
// or gauge on reg, failing when reg does not carry it.
func registeredValue(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()

	families, err := reg.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != name {
			continue
		}

		require.Len(t, f.GetMetric(), 1)

		m := f.GetMetric()[0]
		if m.GetCounter() != nil {
			return m.GetCounter().GetValue()
		}

		return m.GetGauge().GetValue()
	}

	require.FailNow(t, "metric not registered", name)

	return 0
}

// A transport started first and bound to a registry afterwards, as the Caddy
// module does, must still report the startup clock-drift sample. The sample is
// recorded at the bind.
func TestStartupThenBindRecordsClockDrift(t *testing.T) {
	t.Parallel()

	const serverBehind = 10 * time.Second

	t.Run("drift measured", func(t *testing.T) {
		t.Parallel()

		// miniredis's clock stays at the time SetTime gave it, so the sample
		// is the offset plus the time from SetTime to the TIME query, which
		// ends before NewRedisTransport returns. TIME reports whole
		// microseconds, rounded down, hence the 1µs.
		mr := miniredis.RunT(t)
		set := time.Now()
		mr.SetTime(set.Add(-serverBehind))

		transport := newUnboundTransport(t, mr, nil)
		elapsed := time.Since(set)

		reg := prometheus.NewRegistry()
		require.NoError(t, transport.RegisterMetricsWith(reg))

		got := registeredValue(t, reg, metricClockDriftSeconds)
		assert.GreaterOrEqual(t, got, serverBehind.Seconds(), "the bind must record the startup clock-drift sample")
		assert.LessOrEqual(t, got, (serverBehind + elapsed + time.Microsecond).Seconds(),
			"the bind must record the startup clock-drift sample (%v after SetTime)", elapsed)
	})

	t.Run("drift unknown", func(t *testing.T) {
		t.Parallel()

		transport := newUnboundTransport(t, miniredis.RunT(t), []redis.Hook{failTimeHook{}})

		reg := prometheus.NewRegistry()
		require.NoError(t, transport.RegisterMetricsWith(reg))

		assert.True(t, math.IsNaN(registeredValue(t, reg, metricClockDriftSeconds)),
			"a failed TIME query must leave the gauge NaN, not a healthy-looking 0")
	})
}
