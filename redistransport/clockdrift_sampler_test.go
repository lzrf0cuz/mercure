package redistransport

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// driftHook shifts the server TIME reply by offset nanoseconds, or fails it
// while fail is set, and counts the TIME calls.
type driftHook struct {
	offset atomic.Int64
	fail   atomic.Bool
	calls  atomic.Int64
}

func (*driftHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *driftHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		tc, ok := cmd.(*redis.TimeCmd)
		if !ok {
			return next(ctx, cmd)
		}

		h.calls.Add(1)

		if h.fail.Load() {
			cmd.SetErr(errTimeDisabled)

			return errTimeDisabled
		}

		err := next(ctx, cmd)
		if err == nil {
			tc.SetVal(tc.Val().Add(time.Duration(h.offset.Load())))
		}

		return err
	}
}

func (*driftHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// After the startup sample, the sampler re-measures the drift on each tick:
// the gauge follows a later drift, and turns NaN when a later TIME query
// fails. Neither changes Live or Ready.
func TestClockDriftSamplerUpdatesGauge(t *testing.T) {
	t.Parallel()

	hook := &driftHook{}
	reg := prometheus.NewRegistry()
	tr := newHookedTestTransport(t, []redis.Hook{hook},
		WithPrometheusRegisterer(reg), withClockDriftInterval(20*time.Millisecond))

	assert.InDelta(t, 0, registeredValue(t, reg, metricClockDriftSeconds), 0.5, "the startup sample")

	hook.offset.Store(int64(10 * time.Second))
	require.Eventually(t, func() bool {
		return math.Abs(registeredValue(t, reg, metricClockDriftSeconds)-10) < 0.5
	}, 5*time.Second, 10*time.Millisecond, "a later tick must record the new drift")

	hook.fail.Store(true)
	require.Eventually(t, func() bool {
		return math.IsNaN(registeredValue(t, reg, metricClockDriftSeconds))
	}, 5*time.Second, 10*time.Millisecond, "a failed TIME query on a later tick must set the gauge to NaN")

	require.NoError(t, tr.Live(context.Background()))
	require.NoError(t, tr.Ready(context.Background()))
}

// Close stops the sampler: Close returns, and no TIME query follows it.
func TestClockDriftSamplerStopsOnClose(t *testing.T) {
	t.Parallel()

	hook := &driftHook{}
	tr := newHookedTestTransport(t, []redis.Hook{hook}, withClockDriftInterval(10*time.Millisecond))

	require.Eventually(t, func() bool { return hook.calls.Load() >= 3 },
		5*time.Second, 5*time.Millisecond, "the sampler must tick before Close")

	closed := make(chan struct{})

	go func() {
		defer close(closed)

		_ = tr.Close(context.Background())
	}()

	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Close did not return: the clock-drift sampler did not exit")
	}

	calls := hook.calls.Load()

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, calls, hook.calls.Load(), "no TIME query after Close")
}

// A cancelled context is a shutdown, not a failed TIME query: detectClockDrift
// logs no Warn and leaves the latest sample alone instead of marking the drift
// unknown. The sample is the gauge, or the pending sample while no metrics are
// bound.
func TestDetectClockDriftShutdownCancelKeepsSample(t *testing.T) {
	t.Parallel()

	const (
		failedMsg = "redis transport: failed to get server TIME for clock drift detection"
		driftMsg  = "redis transport: clock drift between app server and stream server"
	)

	t.Run("bound metrics", func(t *testing.T) {
		t.Parallel()

		buf := &safeBuffer{}
		reg := prometheus.NewRegistry()
		tr := newHookedTestTransport(t, nil, WithLogger(jsonTestLogger(buf)), WithPrometheusRegisterer(reg))

		require.False(t, math.IsNaN(registeredValue(t, reg, metricClockDriftSeconds)), "the startup sample is known")

		tr.detectClockDrift(cancelledContext())

		assert.False(t, math.IsNaN(registeredValue(t, reg, metricClockDriftSeconds)), "the gauge must not turn NaN")
		assert.Empty(t, logRecords(t, buf, failedMsg))
		assert.Empty(t, logRecords(t, buf, driftMsg))
	})

	t.Run("pending sample", func(t *testing.T) {
		t.Parallel()

		buf := &safeBuffer{}
		tr := newUnboundTransport(t, miniredis.RunT(t), nil, WithLogger(jsonTestLogger(buf)))

		tr.metricsMu.Lock()
		before := *tr.pendingClockDrift
		tr.metricsMu.Unlock()

		require.True(t, before.known, "the startup sample is known")

		tr.detectClockDrift(cancelledContext())

		tr.metricsMu.Lock()
		defer tr.metricsMu.Unlock()

		require.NotNil(t, tr.pendingClockDrift)
		assert.Equal(t, before, *tr.pendingClockDrift, "the pending sample must not change")
		assert.Empty(t, logRecords(t, buf, failedMsg))
		assert.Empty(t, logRecords(t, buf, driftMsg))
	})
}

// cancelledContext returns a context that is already cancelled.
func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	return ctx
}
