package redistransport

import (
	"context"
	"strings"
	"testing"

	"github.com/dunglas/mercure"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// With WithHubAssignedEventIDs, a Last-Event-ID that is not a "urn:uuid:"
// UUIDv7 URN is not found and costs no Redis read, even when the stream holds
// it. A hub-assigned ID and `earliest` replay as before. Without the option,
// every ID is looked up as before.
func TestHistoryReplayHubAssignedEventIDs(t *testing.T) {
	t.Parallel()

	const custom = "custom-event"

	v4 := "urn:uuid:9b2e1c4a-3f1d-4a8e-9c3b-2d7f6e5a4b3c"

	for _, tc := range []struct {
		name string
		// requested returns the Last-Event-ID, given the UUIDv7 URN of entry 37.
		requested func(v7 string) string
		// stored is true when entry 37 carries the requested ID.
		stored bool
		// on is the replay with the option, off the one without it.
		on, off []string
	}{
		{"custom ID", func(string) string { return custom }, true, nil, numberedData(38, 40)},
		{"UUIDv4 URN", func(string) string { return v4 }, true, nil, numberedData(38, 40)},
		{"UUIDv7 without the urn:uuid: prefix", func(v7 string) string { return strings.TrimPrefix(v7, "urn:uuid:") }, true, nil, numberedData(38, 40)},
		{"hub-assigned UUIDv7 URN", func(v7 string) string { return v7 }, false, numberedData(38, 40), numberedData(38, 40)},
		{"earliest", func(string) string { return mercure.EarliestLastEventID }, false, numberedData(31, 40), numberedData(31, 40)},
	} {
		for _, enabled := range []bool{true, false} {
			name := tc.name + "/off"
			want := tc.off

			if enabled {
				name = tc.name + "/on"
				want = tc.on
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				hook := &replayCommandHook{}
				tr := newHookedTestTransport(t, []redis.Hook{hook},
					WithHubAssignedEventIDs(enabled), WithPrometheusRegisterer(prometheus.NewRegistry()))

				// 10,000 URL Patterns keep entries 31 to 40 of 40, one second
				// apart, so a lookup would also read back the replay window
				// with XREVRANGE.
				ids, streamIDs := onePerSecond(t, 40)
				requested := tc.requested(ids[36])

				if tc.stored {
					ids[36] = requested
				}

				end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))

				ctx := context.WithValue(context.Background(), replayHookKey{}, true)
				header, replay := replayWindowCtx(ctx, t, tr, replayWindowKeep10(), nil, requested, end)
				assert.Equal(t, want, replay)

				notFound := counterValueForTest(t, tr.metrics.Load().historyReplayFallback)

				if want != nil {
					assert.Equal(t, requested, header)
					assert.InDelta(t, 0.0, notFound, 0, "not-found counter")

					return
				}

				assert.Equal(t, mercure.EarliestLastEventID, header)
				assert.InDelta(t, 1.0, notFound, 0, "not-found counter")

				hook.mu.Lock()
				defer hook.mu.Unlock()

				require.Empty(t, hook.calls, "a non-hub-assigned ID must cost no Redis read")
			})
		}
	}
}
