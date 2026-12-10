package redistransport

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dunglas/mercure"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests pin the lookup window of a UUIDv7 Last-Event-ID: the stream IDs
// within clock_skew_margin of the ID's timestamp. The ID is found only there.

// streamIDTime returns the time of a stream ID's millisecond part.
func streamIDTime(t *testing.T, streamID string) time.Time {
	t.Helper()

	ms, err := strconv.ParseInt(strings.TrimSuffix(streamID, "-0"), 10, 64)
	require.NoError(t, err)

	return time.UnixMilli(ms)
}

// exactReplayWindowTopic returns one exact matcher for replayWindowTopic, so a
// subscriber with it has no Subscriber.ReplayLimit.
func exactReplayWindowTopic() []mercure.TopicMatcher {
	return replayWindowMatchers(mercure.MatcherTypeExact, 1)
}

// A UUIDv7 older than the stream's first retained entry by more than the
// margin has a lookup window wholly before the stream. The lookup is one
// XRANGE that reads nothing, and the miss counts as not found.
func TestHistoryReplayStaleV7UUIDReadsOneEmptyRange(t *testing.T) {
	t.Parallel()

	hook := &replayCommandHook{}
	tr := newHookedTestTransport(t, []redis.Hook{hook}, WithPrometheusRegisterer(prometheus.NewRegistry()))
	require.Equal(t, 5*time.Second, tr.opts.clockSkewMargin, "the entry spacing below assumes the default margin")

	// Trim entries 1 to 10 of 20, one second apart. Entry 3 is dated 8 seconds
	// before entry 11, the first retained one.
	ids, streamIDs := onePerSecond(t, 20)
	end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))
	require.NoError(t, tr.client.XTrimMinID(context.Background(), tr.key(""), streamIDs[10]).Err())

	ctx := context.WithValue(context.Background(), replayHookKey{}, true)
	header, replay := replayWindowCtx(ctx, t, tr, exactReplayWindowTopic(), nil, ids[2], end)
	assert.Equal(t, mercure.EarliestLastEventID, header)
	assert.Empty(t, replay)

	hook.mu.Lock()
	defer hook.mu.Unlock()

	assert.Equal(t, map[string]int{"xlen": 1, "xrange": 1}, hook.calls, "commands")
	assert.Equal(t, map[string]int{"xrange": 0}, hook.entries, "entries read")
	assert.InDelta(t, 1.0, counterValueForTest(t, tr.metrics.Load().historyReplayFallback), 0, "not-found counter")
}

// A recent UUIDv7 that is not in the stream reads only the entries in its
// lookup window, not the other entries of the stream, and replays nothing.
func TestHistoryReplayAbsentV7UUIDReadsOnlyItsLookupWindow(t *testing.T) {
	t.Parallel()

	hook := &replayCommandHook{}
	tr := newHookedTestTransport(t, []redis.Hook{hook})

	// 3,000 entries one second apart fill three XRANGE pages. The requested ID
	// is dated at entry 1,500 but carries other random bits.
	ids, streamIDs := onePerSecond(t, 3000)
	end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))
	absent := uuidV7At(t, streamIDTime(t, streamIDs[1499]))
	require.NotContains(t, ids, absent)

	ctx := context.WithValue(context.Background(), replayHookKey{}, true)
	header, replay := replayWindowCtx(ctx, t, tr, exactReplayWindowTopic(), nil, absent, end)
	assert.Equal(t, mercure.EarliestLastEventID, header)
	assert.Empty(t, replay)

	// The entries one margin either side of entry 1,500, and entry 1,500.
	inWindow := 2*int(tr.opts.clockSkewMargin/time.Second) + 1

	hook.mu.Lock()
	defer hook.mu.Unlock()

	assert.Equal(t, map[string]int{"xlen": 1, "xrange": 1}, hook.calls, "commands")
	assert.Equal(t, map[string]int{"xrange": inWindow}, hook.entries, "entries read")
}

// The lookup window includes both of its edges. An entry dated up to the
// margin before the ID (a publisher clock ahead of Redis) or after it (a
// publisher clock behind Redis, or publish latency) is found. Every entry
// after that entry replays, past the window's end too. An entry one
// millisecond beyond either edge is not found.
func TestHistoryReplayV7UUIDLookupWindowEdges(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		// ahead is how far the ID's timestamp is after its entry's stream ID.
		ahead func(margin time.Duration) time.Duration
		found bool
	}{
		{"publisher ahead within the margin", func(m time.Duration) time.Duration { return m / 2 }, true},
		{"publisher ahead by the margin", func(m time.Duration) time.Duration { return m }, true},
		{"publisher ahead by more than the margin", func(m time.Duration) time.Duration { return m + time.Millisecond }, false},
		{"publisher behind by the margin", func(m time.Duration) time.Duration { return -m }, true},
		{"publisher behind by more than the margin", func(m time.Duration) time.Duration { return -m - time.Millisecond }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tr, _ := newTestTransport(t)

			// Entry 10 of 20, one second apart, carries the requested ID.
			ids, streamIDs := onePerSecond(t, 20)
			ids[9] = uuidV7At(t, streamIDTime(t, streamIDs[9]).Add(tc.ahead(tr.opts.clockSkewMargin)))
			end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))

			header, replay := replayWindow(t, tr, exactReplayWindowTopic(), nil, ids[9], end)

			if tc.found {
				assert.Equal(t, ids[9], header)
				assert.Equal(t, numberedData(11, 20), replay)

				return
			}

			assert.Equal(t, mercure.EarliestLastEventID, header)
			assert.Empty(t, replay)
		})
	}
}

// Under a replay window, the lookup window starts no earlier than the replay
// window's start and ends no later than the replay's end (toStreamID).
func TestHistoryReplayWindowClipsLookupWindow(t *testing.T) {
	t.Parallel()

	// 10,000 URL Patterns keep entries 31 to 40 of 43, one second apart. The
	// replay ends at entry 40; entries 41 to 43 are after it.
	for _, tc := range []struct {
		name       string
		at         int // the entry whose ID is requested, from 1
		wantReplay []string
	}{
		// The lookup window, entries 24 to 34, starts before the replay window.
		{"ID before the replay window, in its lookup window", 29, nil},
		// The lookup window, entries 28 to 38, straddles the replay window's start.
		{"ID in the replay window near its start", 33, numberedData(34, 40)},
		// The lookup window, entries 33 to 43, reaches past the replay's end.
		{"ID near the replay's end", 38, numberedData(39, 40)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tr, _ := newTestTransport(t)
			ids, streamIDs := onePerSecond(t, 43)
			end := seedReplayWindowAt(t, tr, ids[:40], streamIDs[:40], 40)
			seedReplayWindowAt(t, tr, ids[40:], streamIDs[40:], 3)

			wantHeader := mercure.EarliestLastEventID
			if tc.wantReplay != nil {
				wantHeader = ids[tc.at-1]
			}

			header, replay := replayWindow(t, tr, replayWindowKeep10(), nil, ids[tc.at-1], end)
			assert.Equal(t, wantHeader, header)
			assert.Equal(t, tc.wantReplay, replay)
		})
	}
}

// xrevrangeRecorder records the "<start> <stop> count <n>" arguments of each
// XREVRANGE a replay runs.
type xrevrangeRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (*xrevrangeRecorder) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *xrevrangeRecorder) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "xrevrange" && ctx.Value(replayHookKey{}) != nil {
			h.mu.Lock()
			args := cmd.Args()
			h.calls = append(h.calls, fmt.Sprintf("%v %v count %v", args[2], args[3], args[5]))
			h.mu.Unlock()
		}

		return next(ctx, cmd)
	}
}

func (*xrevrangeRecorder) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// Under a replay window, the read-back for a UUIDv7 stops at the seek, the
// start of the lookup window. When the entries from the seek to toStreamID are
// fewer than the replay limit and none carries the ID, the ID is not found.
// The read-back does not continue below the seek to fill the limit.
func TestHistoryReplayWindowReadBackStopsAtSeek(t *testing.T) {
	t.Parallel()

	hook := &replayCommandHook{}
	rec := &xrevrangeRecorder{}
	tr := newHookedTestTransport(t, []redis.Hook{hook, rec})
	require.Equal(t, 5*time.Second, tr.opts.clockSkewMargin, "the entry spacing below assumes the default margin")

	// 10,000 URL Patterns keep 10 of the 40 entries, one second apart. The
	// requested ID is dated at entry 38 but is not in the stream, so its seek
	// is entry 33 and the 8 entries from there to entry 40 are fewer than the
	// 10 kept.
	ids, streamIDs := onePerSecond(t, 40)
	end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))
	absent := uuidV7At(t, streamIDTime(t, streamIDs[37]))
	require.NotContains(t, ids, absent)

	ctx := context.WithValue(context.Background(), replayHookKey{}, true)
	header, replay := replayWindowCtx(ctx, t, tr, replayWindowKeep10(), nil, absent, end)
	assert.Equal(t, mercure.EarliestLastEventID, header)
	assert.Empty(t, replay)

	rec.mu.Lock()
	defer rec.mu.Unlock()

	hook.mu.Lock()
	defer hook.mu.Unlock()

	assert.Equal(t, []string{fmt.Sprintf("%s %s count 10", end, streamIDs[32])}, rec.calls, "one XREVRANGE, from toStreamID down to the seek")
	assert.Equal(t, 1, hook.calls["xrevrange"], "commands")
	assert.Equal(t, 8, hook.entries["xrevrange"], "entries read: none below the seek")
}

// An entry stored at a sequence of 1 or more in the last millisecond of the
// lookup window is in the window: the upper bound is that millisecond's
// highest sequence. The ID is found, and the entries after it replay once, in
// order: one later in the same millisecond, and one in the next.
func TestHistoryReplayV7UUIDFoundAtSequenceInWindowLastMillisecond(t *testing.T) {
	t.Parallel()

	tr, _ := newTestTransport(t)

	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	lastMs := base.Add(tr.opts.clockSkewMargin).UnixMilli()
	x := uuidV7At(t, base)

	// Entry 2 carries x, dated the margin before its entry.
	ids := []string{uuidV7At(t, base.Add(-2*time.Second)), x, uuidV7At(t, base.Add(tr.opts.clockSkewMargin)), uuidV7At(t, base.Add(tr.opts.clockSkewMargin+time.Millisecond))}
	streamIDs := []string{
		strconv.FormatInt(base.Add(-2*time.Second).UnixMilli(), 10) + "-0",
		strconv.FormatInt(lastMs, 10) + "-3",
		strconv.FormatInt(lastMs, 10) + "-4",
		strconv.FormatInt(lastMs+1, 10) + "-0",
	}
	end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))

	header, replay := replayWindow(t, tr, exactReplayWindowTopic(), nil, x, end)
	assert.Equal(t, x, header)
	assert.Equal(t, numberedData(3, 4), replay)
}
