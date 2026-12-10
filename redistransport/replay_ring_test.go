package redistransport

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dunglas/mercure"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// In these tests, C is the number of entries a replay keeps.

// waitForCursor waits until the listener has processed the stream up to end.
func waitForCursor(t *testing.T, tr *RedisTransport, end string) {
	t.Helper()

	require.Eventually(t, func() bool { return *tr.lastDispatchedStreamID.Load() == end },
		5*time.Second, 5*time.Millisecond, "the listener must process the stream up to %s", end)
}

// replayFromRing replays history as AddSubscriber does: up to the listener's
// cursor, from the window start the ring gives (replayBounds). It returns the
// Mercure-Last-Event-ID answer, the data of the replayed updates, and the
// window start, which is "" when the ring did not know it and the replay read
// its window back from the stream.
func replayFromRing(ctx context.Context, t *testing.T, tr *RedisTransport, subscribed []mercure.TopicMatcher, lastEventID string) (string, []string, string) {
	t.Helper()

	header, replay, _, windowStart := replayFromRingTo(ctx, t, tr, subscribed, nil, lastEventID)

	return header, replay, windowStart
}

// replayFromRingTo is replayFromRing that also returns the end of the replay,
// the cursor replayBounds read.
func replayFromRingTo(ctx context.Context, t *testing.T, tr *RedisTransport, subscribed, private []mercure.TopicMatcher, lastEventID string) (header string, replay []string, toStreamID, windowStart string) {
	t.Helper()

	sub := mercure.NewLocalSubscriber(lastEventID, testLogger(), testTopicMatcherStore())
	sub.SetMatchers(subscribed, private)

	toStreamID, windowStart, keep := tr.replayBounds(sub)
	rs := tr.newHistoryReplayState(sub, toStreamID, windowStart, keep)
	require.NoError(t, rs.run(ctx))

	return rs.responseLastEventID(), drainData(sub), toStreamID, windowStart
}

// xaddNumbered appends an entry on replayWindowTopic whose event ID and data
// are both id, and returns its stream ID.
func xaddNumbered(tr *RedisTransport, id string) (string, error) {
	data, err := (*tr.codec.Load()).Marshal(&mercure.Update{ID: id, Topics: []string{replayWindowTopic}, Data: id})
	if err != nil {
		return "", err
	}

	return tr.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: tr.key(""),
		Values: map[string]any{"eventID": id, "data": string(data)},
	}).Result()
}

// ringCountForTest returns how many IDs the replay ring holds.
func ringCountForTest(tr *RedisTransport) int {
	tr.ringMu.Lock()
	defer tr.ringMu.Unlock()

	return tr.ringCount
}

// The ring path answers every resume as the window lookup does, on the same
// stream, also after trims of the oldest entries that the ring does not see,
// and runs no XLEN or XREVRANGE.
func TestHistoryReplayRingMatchesLookup(t *testing.T) {
	t.Parallel()

	// history_replay_limit keeps 150 of the 200 entries, and 1,000 URL
	// Patterns keep 100. Entries are one second apart, so a UUIDv7's lookup
	// window spans clock_skew_margin (5s) worth of entries on each side.
	const n, limit = 200, 150

	for _, kind := range []string{"UUIDv7", "numeric"} {
		for _, trim := range []struct {
			name string
			trim func(tr *RedisTransport, streamIDs []string) error
		}{
			{"untrimmed", nil},
			// Keeps entries 126 to 200: inside both windows.
			{"MAXLEN 75", func(tr *RedisTransport, _ []string) error {
				return tr.client.XTrimMaxLen(context.Background(), tr.key(""), 75).Err()
			}},
			// Keeps entries 60 to 200: inside the exact window, before the
			// URL Patterns' window.
			{"MINID entry 60", func(tr *RedisTransport, streamIDs []string) error {
				return tr.client.XTrimMinID(context.Background(), tr.key(""), streamIDs[59]).Err()
			}},
			// Keeps entries 176 to 200: inside both windows.
			{"MAXLEN 25", func(tr *RedisTransport, _ []string) error {
				return tr.client.XTrimMaxLen(context.Background(), tr.key(""), 25).Err()
			}},
		} {
			t.Run(kind+", "+trim.name, func(t *testing.T) {
				t.Parallel()

				hook := &replayCommandHook{}
				tr := newHookedTestTransport(t, []redis.Hook{hook}, WithHistoryReplayLimit(limit))

				ids, streamIDs := onePerSecond(t, n)
				if kind == "numeric" {
					ids = numberedIDs(n)
				}

				end := seedReplayWindowAt(t, tr, ids, streamIDs, n)
				waitForCursor(t, tr, end)

				if trim.trim != nil {
					require.NoError(t, trim.trim(tr, streamIDs))
				}

				ringCtx := context.WithValue(context.Background(), replayHookKey{}, true)

				for _, sub := range []struct {
					name     string
					matchers []mercure.TopicMatcher
					keep     int
				}{
					{"exact", replayWindowMatchers(mercure.MatcherTypeExact, 1), limit},
					{"URL Patterns", replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000), 100},
				} {
					// Entry numbers start at 1. The resume points are an
					// entry far before both windows, one every trim removes,
					// the entry before the window, the window's start, one in
					// the window, and the newest.
					for _, at := range []int{3, 55, n - sub.keep, n - sub.keep + 1, n - sub.keep/2, n} {
						name := sub.name + ", entry " + strconv.Itoa(at)
						header, replay := replayWindow(t, tr, sub.matchers, nil, ids[at-1], end)
						ringHeader, ringReplay, windowStart := replayFromRing(ringCtx, t, tr, sub.matchers, ids[at-1])
						require.NotEmpty(t, windowStart, name)
						assert.Equal(t, header, ringHeader, name)
						assert.Equal(t, replay, ringReplay, name)
					}

					header, replay := replayWindow(t, tr, sub.matchers, nil, mercure.EarliestLastEventID, end)
					ringHeader, ringReplay, _ := replayFromRing(ringCtx, t, tr, sub.matchers, mercure.EarliestLastEventID)
					assert.Equal(t, header, ringHeader, sub.name+", earliest")
					assert.Equal(t, replay, ringReplay, sub.name+", earliest")
				}

				hook.mu.Lock()
				defer hook.mu.Unlock()

				assert.Zero(t, hook.calls["xlen"], "XLEN on the ring path")
				assert.Zero(t, hook.calls["xrevrange"], "XREVRANGE on the ring path")
			})
		}
	}
}

// On the ring path, a UUIDv7 older than the window is not found without a
// read, and other resumes read forward from the window's start, or from the
// lookup window's start when that is later.
func TestHistoryReplayRingReads(t *testing.T) {
	t.Parallel()

	const entries, limit = 2000, 100

	margin := int(defaultOptions().clockSkewMargin / time.Second)

	for _, tc := range []struct {
		name       string
		requested  func(ids []string) string
		wantHeader func(ids []string) string
		wantReplay []string
		wantRead   map[string]int
	}{
		{
			"UUIDv7 older than the window",
			func(ids []string) string { return ids[999] },
			func([]string) string { return mercure.EarliestLastEventID },
			nil,
			map[string]int{},
		},
		{
			"UUIDv7 in the window",
			func(ids []string) string { return ids[entries-limit/2-1] },
			func(ids []string) string { return ids[entries-limit/2-1] },
			numberedData(entries-limit/2+1, entries),
			// From the seek, clock_skew_margin before the ID, to the end.
			map[string]int{"xrange": margin + limit/2 + 1},
		},
		{
			"earliest",
			func([]string) string { return mercure.EarliestLastEventID },
			func([]string) string { return mercure.EarliestLastEventID },
			numberedData(entries-limit+1, entries),
			map[string]int{"xrange": limit},
		},
		{
			"ID that is not a UUIDv7",
			func([]string) string { return "unknown" },
			func([]string) string { return mercure.EarliestLastEventID },
			nil,
			map[string]int{"xrange": limit},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			hook := &replayCommandHook{}
			tr := newHookedTestTransport(t, []redis.Hook{hook}, WithHistoryReplayLimit(limit))
			ids, end := seedOnePerSecond(t, tr, entries)
			waitForCursor(t, tr, end)

			ctx := context.WithValue(context.Background(), replayHookKey{}, true)
			header, replay, windowStart := replayFromRing(ctx, t, tr, replayWindowMatchers(mercure.MatcherTypeExact, 1), tc.requested(ids))
			require.NotEmpty(t, windowStart)
			assert.Equal(t, tc.wantHeader(ids), header)
			assert.Equal(t, tc.wantReplay, replay)

			hook.mu.Lock()
			defer hook.mu.Unlock()

			assert.Zero(t, hook.calls["xlen"], "XLEN")
			assert.Zero(t, hook.calls["xrevrange"], "XREVRANGE")

			if len(tc.wantRead) == 0 {
				assert.Zero(t, hook.calls["xrange"], "XRANGE")

				return
			}

			assert.Equal(t, tc.wantRead, hook.entries, "entries read")
		})
	}
}

// failNextCommand fails the next call of the command name once armed, on
// every context, so it reaches the listener's commands.
type failNextCommand struct {
	name  string
	armed atomic.Bool
}

var errCommandHook = errors.New("command hook failure")

func (*failNextCommand) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *failNextCommand) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == h.name && h.armed.CompareAndSwap(true, false) {
			cmd.SetErr(errCommandHook)

			return errCommandHook
		}

		return next(ctx, cmd)
	}
}

func (*failNextCommand) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// Until the listener has processed C entries since the transport started, or
// since a NOGROUP recreate or an XREADGROUP error emptied the ring, a resume
// reads its window back from the stream with XLEN.
func TestHistoryReplayRingFallsBackUntilFilled(t *testing.T) {
	t.Parallel()

	const limit = 100

	hook := &replayCommandHook{}
	fail := &failNextCommand{name: "xreadgroup"}
	tr := newHookedTestTransport(t, []redis.Hook{hook, fail}, WithHistoryReplayLimit(limit))
	ctx := context.WithValue(context.Background(), replayHookKey{}, true)
	matchers := replayWindowMatchers(mercure.MatcherTypeExact, 1)

	next := 0
	publish := func(n int) {
		t.Helper()

		var end string

		for range n {
			next++

			var err error

			end, err = xaddNumbered(tr, strconv.Itoa(next))
			require.NoError(t, err)
		}

		waitForCursor(t, tr, end)
	}

	// resume replays earliest and returns whether the ring knew the window.
	resume := func(step string) bool {
		t.Helper()

		header, replay, windowStart := replayFromRing(ctx, t, tr, matchers, mercure.EarliestLastEventID)
		assert.Equal(t, mercure.EarliestLastEventID, header, step)
		assert.Equal(t, numberedData(max(1, next-limit+1), next), replay, step)

		return windowStart != ""
	}

	xlens := func() int {
		hook.mu.Lock()
		defer hook.mu.Unlock()

		return hook.calls["xlen"]
	}

	publish(limit - 1)
	assert.False(t, resume("C-1 entries since start"), "the ring must not know the window")
	assert.Equal(t, 1, xlens(), "XLEN after C-1 entries")

	publish(1)
	assert.True(t, resume("C entries since start"), "the ring must know the window")
	assert.Equal(t, 1, xlens(), "no XLEN after C entries")

	// NOGROUP: the listener recreates the group and empties the ring.
	require.NoError(t, tr.client.XGroupDestroy(context.Background(), tr.key(""), tr.nodeGroup).Err())
	require.Eventually(t, func() bool { return ringCountForTest(tr) == 0 }, 5*time.Second, 5*time.Millisecond,
		"NOGROUP must empty the ring")
	assert.False(t, resume("after NOGROUP"))
	assert.Equal(t, 2, xlens(), "XLEN after NOGROUP")

	publish(limit)
	assert.True(t, resume("refilled after NOGROUP"))
	assert.Equal(t, 2, xlens(), "no XLEN once refilled")

	// Any other XREADGROUP error empties the ring too.
	fail.armed.Store(true)
	require.Eventually(t, func() bool { return ringCountForTest(tr) == 0 }, 5*time.Second, 5*time.Millisecond,
		"an XREADGROUP error must empty the ring")
	assert.False(t, resume("after an XREADGROUP error"))
	assert.Equal(t, 3, xlens(), "XLEN after an XREADGROUP error")

	publish(limit)
	assert.True(t, resume("refilled after an XREADGROUP error"))
	assert.Equal(t, 3, xlens(), "no XLEN once refilled")
}

// Joins that read the ring while the listener advances it get a window that
// matches their replay's end: the C newest entries up to it, no more and none
// missing, as the stream holds them. Run under -race.
func TestHistoryReplayRingConcurrentJoins(t *testing.T) {
	t.Parallel()

	const limit, published, joiners = 50, 600, 8

	tr, _ := newTestTransport(t, WithHistoryReplayLimit(limit))

	// Entry i carries the ID and the data i. The first C entries fill the ring
	// before the joiners start, so every join reads the window from it.
	var last atomic.Pointer[string]

	publish := func(i int) error {
		end, err := xaddNumbered(tr, strconv.Itoa(i))
		if err != nil {
			return err
		}

		last.Store(&end)

		return nil
	}

	for i := 1; i <= limit; i++ {
		require.NoError(t, publish(i))
	}

	waitForCursor(t, tr, *last.Load())
	require.GreaterOrEqual(t, ringCountForTest(tr), limit, "the ring must hold C entries")

	var (
		wg      sync.WaitGroup
		done    atomic.Bool
		checked atomic.Int64
	)

	wg.Go(func() {
		defer done.Store(true)

		for i := limit + 1; i <= published; i++ {
			if err := publish(i); err != nil {
				t.Errorf("XADD: %v", err)

				return
			}
		}
	})

	for j := range joiners {
		matchers := replayWindowMatchers(mercure.MatcherTypeExact, 1)
		if j%2 == 1 {
			matchers = replayWindowKeep10()
		}

		wg.Go(func() {
			// At least one join, even when the publisher finishes first.
			for first := true; first || !done.Load(); first = false {
				// AddSubscriber takes t.mu, then ringMu.
				sub := mercure.NewLocalSubscriber(mercure.EarliestLastEventID, testLogger(), testTopicMatcherStore())
				sub.SetMatchers(matchers, nil)
				assert.NoError(t, tr.AddSubscriber(context.Background(), sub))
				assert.NoError(t, tr.RemoveSubscriber(context.Background(), sub))

				sub = mercure.NewLocalSubscriber(mercure.EarliestLastEventID, testLogger(), testTopicMatcherStore())
				sub.SetMatchers(matchers, nil)

				if checkRingWindow(t, tr, sub) {
					checked.Add(1)
				}
			}
		})
	}

	wg.Wait()

	waitForCursor(t, tr, *last.Load())
	assert.GreaterOrEqual(t, checked.Load(), int64(joiners), "the joins must check at least as many ring windows as there are joiners")
}

// Deleting entries from the middle of the stream (XDEL) leaves the ring
// holding their IDs, so the ring's window holds fewer than C live entries
// until C more entries are processed or the ring resets. It never holds more.
// The window lookup counts only live entries and keeps C.
func TestHistoryReplayRingAfterXDel(t *testing.T) {
	t.Parallel()

	const limit = 20

	tr, _ := newTestTransport(t, WithHistoryReplayLimit(limit))
	_, streamIDs := onePerSecond(t, 40)
	end := seedReplayWindowAt(t, tr, numberedIDs(40), streamIDs, 40)
	waitForCursor(t, tr, end)

	// Entries 25 and 30 are in the window, 21 to 40; entry 5 is before it.
	require.NoError(t, tr.client.XDel(context.Background(), tr.key(""), streamIDs[4], streamIDs[24], streamIDs[29]).Err())

	matchers := replayWindowMatchers(mercure.MatcherTypeExact, 1)
	_, ringReplay, windowStart := replayFromRing(context.Background(), t, tr, matchers, mercure.EarliestLastEventID)
	require.Equal(t, streamIDs[20], windowStart, "the window starts at entry 21")

	wantRing := slices.DeleteFunc(numberedData(21, 40), func(d string) bool { return d == "25" || d == "30" })
	assert.Equal(t, wantRing, ringReplay, "the ring's window holds 18 live entries")
	assert.LessOrEqual(t, len(ringReplay), limit)

	_, lookupReplay := replayWindow(t, tr, matchers, nil, mercure.EarliestLastEventID, end)
	wantLookup := slices.DeleteFunc(numberedData(19, 40), func(d string) bool { return d == "25" || d == "30" })
	assert.Equal(t, wantLookup, lookupReplay, "the window lookup keeps 20 live entries")
}

// The window lookup keeps the whole stream when it holds exactly C entries,
// with no XREVRANGE, and reads back C entries when it holds C+1.
func TestHistoryReplayWindowLookupAtLimit(t *testing.T) {
	t.Parallel()

	const limit = 10

	for _, tc := range []struct {
		name       string
		entries    int
		wantReplay []string
		wantCalls  map[string]int
	}{
		{"C entries", limit, numberedData(1, limit), map[string]int{"xlen": 1, "xrange": 1}},
		{"C+1 entries", limit + 1, numberedData(2, limit+1), map[string]int{"xlen": 1, "xrevrange": 1, "xrange": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			hook := &replayCommandHook{}
			tr := newHookedTestTransport(t, []redis.Hook{hook}, WithHistoryReplayLimit(limit))
			end := seedReplayWindow(t, tr, numberedIDs(tc.entries), tc.entries)

			ctx := context.WithValue(context.Background(), replayHookKey{}, true)
			header, replay := replayWindowCtx(ctx, t, tr, replayWindowMatchers(mercure.MatcherTypeExact, 1), nil, mercure.EarliestLastEventID, end)
			assert.Equal(t, mercure.EarliestLastEventID, header)
			assert.Equal(t, tc.wantReplay, replay)

			hook.mu.Lock()
			defer hook.mu.Unlock()

			assert.Equal(t, tc.wantCalls, hook.calls, "commands")
		})
	}
}

// The ring records entries the listener fails to decode, as the window
// lookup's XREVRANGE counts them, so both keep the same window.
func TestHistoryReplayRingCountsUndecodableEntries(t *testing.T) {
	t.Parallel()

	const limit = 20

	tr, _ := newTestTransport(t, WithHistoryReplayLimit(limit))

	var end string

	for i := 1; i <= 30; i++ {
		var err error

		if i >= 25 && i <= 27 {
			end, err = tr.client.XAdd(context.Background(), &redis.XAddArgs{
				Stream: tr.key(""),
				Values: map[string]any{"eventID": strconv.Itoa(i), "data": "not a codec payload"},
			}).Result()
		} else {
			end, err = xaddNumbered(tr, strconv.Itoa(i))
		}

		require.NoError(t, err)
	}

	waitForCursor(t, tr, end)

	matchers := replayWindowMatchers(mercure.MatcherTypeExact, 1)
	_, ringReplay, windowStart := replayFromRing(context.Background(), t, tr, matchers, mercure.EarliestLastEventID)
	require.NotEmpty(t, windowStart)

	_, lookupReplay := replayWindow(t, tr, matchers, nil, mercure.EarliestLastEventID, end)
	want := slices.DeleteFunc(numberedData(11, 30), func(d string) bool { return d == "25" || d == "26" || d == "27" })
	assert.Equal(t, want, lookupReplay, "window lookup")
	assert.Equal(t, want, ringReplay, "ring")
}

// checkRingWindow reads s's replay bounds as AddSubscriber does and, when the
// ring knows the window's start, checks it against the stream. It checks that
// the window holds exactly the newest entries the replay keeps, up to the
// replay's end, and that the replay delivers them. It reports whether the
// ring knew the start. It is safe to call from a goroutine other than the
// test's.
func checkRingWindow(t *testing.T, tr *RedisTransport, sub *mercure.LocalSubscriber) bool {
	t.Helper()

	toStreamID, windowStart, keep := tr.replayBounds(sub)
	if windowStart == "" {
		return false
	}

	want, err := tr.client.XRevRangeN(context.Background(), tr.key(""), toStreamID, "-", keep).Result()
	if err != nil {
		t.Errorf("XREVRANGE: %v", err)

		return false
	}

	if !assert.Len(t, want, int(keep), "entries up to %s", toStreamID) {
		return false
	}

	assert.Equal(t, want[len(want)-1].ID, windowStart, "window start for the replay ending at %s", toStreamID)

	rs := tr.newHistoryReplayState(sub, toStreamID, windowStart, keep)

	if err := rs.run(context.Background()); err != nil {
		t.Errorf("replay: %v", err)

		return false
	}

	wantData := make([]string, 0, len(want))
	for _, e := range slices.Backward(want) {
		id, _ := e.Values["eventID"].(string)
		wantData = append(wantData, id)
	}

	assert.Equal(t, wantData, drainData(sub), "replay ending at %s", toStreamID)

	return true
}

// Once the listener has processed C entries, AddSubscriber takes the replay
// window's start from the ring. With that start, a UUIDv7 older than the
// window by more than clock_skew_margin replays nothing with no Redis
// command, and `earliest` reads only the window with XRANGE, with no XLEN
// or XREVRANGE.
func TestAddSubscriberReadsWindowFromRing(t *testing.T) {
	t.Parallel()

	const n, limit = 60, 20

	hook := &replayCommandHook{}
	tr := newHookedTestTransport(t, []redis.Hook{hook}, WithHistoryReplayLimit(limit), WithPrometheusRegisterer(prometheus.NewRegistry()))
	require.Equal(t, 5*time.Second, tr.opts.clockSkewMargin, "the entry spacing below assumes the default margin")

	// Entries are one second apart: the window is entries 41 to 60, and entry
	// 31 is 10 seconds before its start.
	ids, end := seedOnePerSecond(t, tr, n)
	waitForCursor(t, tr, end)
	require.GreaterOrEqual(t, ringCountForTest(tr), limit, "the ring must hold C entries")

	ctx := context.WithValue(context.Background(), replayHookKey{}, true)
	matchers := replayWindowMatchers(mercure.MatcherTypeExact, 1)

	resume := func(lastEventID string) ([]string, map[string]int) {
		t.Helper()

		hook.mu.Lock()
		hook.calls, hook.entries = nil, nil
		hook.mu.Unlock()

		sub := mercure.NewLocalSubscriber(lastEventID, testLogger(), testTopicMatcherStore())
		sub.SetMatchers(matchers, nil)
		require.NoError(t, tr.AddSubscriber(ctx, sub))

		hook.mu.Lock()
		defer hook.mu.Unlock()

		return drainData(sub), maps.Clone(hook.calls)
	}

	replay, calls := resume(ids[30])
	assert.Empty(t, replay, "UUIDv7 before the window")
	assert.Empty(t, calls, "commands for a UUIDv7 before the window")
	assert.InDelta(t, 1.0, counterValueForTest(t, tr.metrics.Load().historyReplayFallback), 0, "not-found counter")

	replay, calls = resume(mercure.EarliestLastEventID)
	assert.Equal(t, numberedData(n-limit+1, n), replay, "earliest")
	assert.Equal(t, map[string]int{"xrange": 1}, calls, "commands for earliest")
}

// An XACK failure empties the ring, as an XREADGROUP error does: a failover or
// restart may have lost entries the ring holds. A resume reads its window back
// from the stream until C more entries are processed.
func TestHistoryReplayRingResetByXAckFailure(t *testing.T) {
	t.Parallel()

	const limit = 5

	hook := &replayCommandHook{}
	fail := &failNextCommand{name: "xack"}
	tr := newHookedTestTransport(t, []redis.Hook{hook, fail}, WithHistoryReplayLimit(limit))
	ctx := context.WithValue(context.Background(), replayHookKey{}, true)
	matchers := replayWindowMatchers(mercure.MatcherTypeExact, 1)

	next := 0
	publish := func(n int) {
		t.Helper()

		var end string

		for range n {
			next++

			var err error

			end, err = xaddNumbered(tr, strconv.Itoa(next))
			require.NoError(t, err)
		}

		waitForCursor(t, tr, end)
	}

	publish(limit)

	_, _, windowStart := replayFromRing(ctx, t, tr, matchers, mercure.EarliestLastEventID)
	assert.NotEmpty(t, windowStart, "the ring must know the window")

	fail.armed.Store(true)
	publish(1)
	require.Eventually(t, func() bool { return ringCountForTest(tr) == 0 }, 5*time.Second, 5*time.Millisecond,
		"an XACK failure must empty the ring")

	header, replay, windowStart := replayFromRing(ctx, t, tr, matchers, mercure.EarliestLastEventID)
	assert.Empty(t, windowStart, "the ring must not know the window")
	assert.Equal(t, mercure.EarliestLastEventID, header)
	assert.Equal(t, numberedData(next-limit+1, next), replay, "the window read back from the stream")

	hook.mu.Lock()
	xlens := hook.calls["xlen"]
	hook.mu.Unlock()

	assert.Equal(t, 1, xlens, "XLEN after the XACK failure")

	publish(limit)

	_, _, windowStart = replayFromRing(ctx, t, tr, matchers, mercure.EarliestLastEventID)
	assert.NotEmpty(t, windowStart, "the ring must know the window once refilled")
}

// joinEndKey carries a join's sequence number in the context of its
// AddSubscriber.
type joinEndKey struct{}

// joinEndHook records, for each join, the end bound of the first XRANGE or
// XREVRANGE of its replay: the cursor AddSubscriber read.
type joinEndHook struct {
	mu   sync.Mutex
	ends map[int64]string
}

func (*joinEndHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *joinEndHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if n, ok := ctx.Value(joinEndKey{}).(int64); ok {
			var end string

			switch args := cmd.Args(); cmd.Name() {
			case "xrange":
				end = fmt.Sprint(args[3])
			case "xrevrange":
				end = fmt.Sprint(args[2])
			}

			if end != "" {
				h.mu.Lock()
				if _, seen := h.ends[n]; !seen {
					h.ends[n] = end
				}
				h.mu.Unlock()
			}
		}

		return next(ctx, cmd)
	}
}

func (*joinEndHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// joinResult is what one join sent and received.
type joinResult struct {
	earliest bool
	resumeAt int // the entry number the join resumed from
	end      int // the entry number of the replay's end
	keep     int
	received []int
}

// joinOnce joins a subscriber through AddSubscriber during the publish burst.
// pick selects the resume point and the live receive time. n is the number of
// the newest entry published so far.
func joinOnce(t *testing.T, tr *RedisTransport, hook *joinEndHook, seq int64, j, n int, numByID *sync.Map) joinResult {
	t.Helper()

	// Even joiners keep joinLimit entries; odd ones keep 25, the ReplayLimit of
	// 4,000 URL Patterns (100,000 / 4,000).
	matchers, keep := replayWindowMatchers(mercure.MatcherTypeExact, 1), joinLimit
	if j%2 == 1 {
		matchers, keep = replayWindowMatchers(mercure.MatcherTypeURLPattern, 4000), 25
	}

	// Resume from the window's edge, the tail, or earliest.
	pick := int(seq*7919+int64(j)*31) % 1000
	res := joinResult{keep: keep, earliest: true}
	lastEventID := mercure.EarliestLastEventID

	switch pick % 4 {
	case 1, 2:
		res.earliest, res.resumeAt = false, max(1, n-keep+pick/4%5-2)
	case 3:
		res.earliest, res.resumeAt = false, max(1, n-pick/4%4)
	}

	if !res.earliest {
		lastEventID = strconv.Itoa(res.resumeAt)
	}

	ctx := context.WithValue(context.Background(), joinEndKey{}, seq)
	sub := mercure.NewLocalSubscriber(lastEventID, testLogger(), testTopicMatcherStore())
	sub.SetMatchers(matchers, nil)

	if err := tr.AddSubscriber(ctx, sub); err != nil {
		t.Errorf("AddSubscriber: %v", err)

		return res
	}

	// Receive live updates for a few milliseconds.
	deadline := time.After(time.Duration(pick/4%15) * time.Millisecond)

receive:
	for {
		select {
		case u := <-sub.Receive():
			v, _ := strconv.Atoi(u.Data)
			res.received = append(res.received, v)
		case <-deadline:
			break receive
		}
	}

	if err := tr.RemoveSubscriber(context.Background(), sub); err != nil {
		t.Errorf("RemoveSubscriber: %v", err)
	}

	for _, d := range drainData(sub) {
		v, _ := strconv.Atoi(d)
		res.received = append(res.received, v)
	}

	hook.mu.Lock()
	endID := hook.ends[seq]
	hook.mu.Unlock()

	if v, ok := numByID.Load(endID); ok {
		res.end = v.(int)
	}

	return res
}

// checkJoinResult checks one join: its updates have no gap, and its replay
// starts at the window's start or right after the entry it resumed from. It
// reports whether it checked the join.
func checkJoinResult(t *testing.T, res joinResult) bool {
	t.Helper()

	got := res.received
	if res.end == 0 || len(got) == 0 {
		return false // no read named the replay's end, or nothing was received
	}

	start := max(1, res.end-res.keep+1)

	// No gap: each value follows the highest so far, or repeats one.
	maxV := got[0]
	for _, v := range got[1:] {
		if v > maxV+1 {
			t.Errorf("gap: %d after %d (resume at %d, end %d, keep %d): %v", v, maxV, res.resumeAt, res.end, res.keep, got[:min(len(got), 8)])

			break
		}

		maxV = max(maxV, v)
	}

	// The replay starts at the window's start, or after the requested entry.
	switch found := res.resumeAt >= start && res.resumeAt <= res.end; {
	case res.earliest:
		assert.Equal(t, start, got[0], "earliest, end %d, keep %d", res.end, res.keep)
	case found && res.resumeAt < res.end:
		assert.Equal(t, res.resumeAt+1, got[0], "resume at %d, end %d, keep %d", res.resumeAt, res.end, res.keep)
	case !found && res.resumeAt < start && got[0] == res.resumeAt+1 && got[0] <= res.end:
		t.Errorf("resume at %d is before the window (end %d, keep %d) but replayed from %d", res.resumeAt, res.end, res.keep, got[0])
	}

	return true
}

// joinLimit is history_replay_limit in TestHistoryReplayJoinsDuringPublishAreGapFree.
const joinLimit = 40

// Joins through AddSubscriber during a publish burst receive the entries from
// their replay's start on, from the replay or live, with no gap. AddSubscriber
// lists the subscriber before it reads the cursor, and the listener moves the
// cursor and the ring together. The boundary entry can arrive twice.
//
// An `earliest` replay starts at the window's start, so it holds the newest
// entries up to the replay's end, no more and none missing. A resume from an
// ID in the window starts right after that ID. A resume from an ID before the
// window is not found, so the replay does not start right after it.
func TestHistoryReplayJoinsDuringPublishAreGapFree(t *testing.T) {
	t.Parallel()

	const published, joiners = 1500, 16

	hook := &joinEndHook{ends: map[int64]string{}}
	tr := newHookedTestTransport(t, []redis.Hook{hook}, WithHistoryReplayLimit(joinLimit))

	var (
		numByID sync.Map // stream ID to entry number
		lastPub atomic.Int64
		done    atomic.Bool
		joinSeq atomic.Int64
		resMu   sync.Mutex
		results []joinResult
		wg      sync.WaitGroup
	)

	wg.Go(func() {
		defer done.Store(true)

		for i := 1; i <= published; i++ {
			id, err := xaddNumbered(tr, strconv.Itoa(i))
			if err != nil {
				t.Errorf("XADD: %v", err)

				return
			}

			numByID.Store(id, i)
			lastPub.Store(int64(i))

			if i%50 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	})

	for j := range joiners {
		wg.Go(func() {
			// At least one join, even when the publisher finishes first.
			for first := true; first || !done.Load(); first = false {
				res := joinOnce(t, tr, hook, joinSeq.Add(1), j, int(lastPub.Load()), &numByID)

				resMu.Lock()

				results = append(results, res)

				resMu.Unlock()
			}
		})
	}

	wg.Wait()

	checked := 0

	for _, res := range results {
		if checkJoinResult(t, res) {
			checked++
		}
	}

	assert.Positive(t, checked, "no join was checked")
}

// A UUIDv7 whose lookup window ends exactly at the replay window's start is
// looked up: the lookup window includes its last stream ID, so the entry at
// the window's start can be the requested one.
func TestHistoryReplayRingLookupEndAtWindowStart(t *testing.T) {
	t.Parallel()

	const limit = 5

	tr := newHookedTestTransport(t, nil, WithHistoryReplayLimit(limit))
	require.Equal(t, 5*time.Second, tr.opts.clockSkewMargin, "the stream IDs below assume the default margin")

	// The UUIDv7 is dated at ms. The lookup window ends at the last stream ID
	// of ms+5000, the ID of entry 4, the window's start, and entry 4 carries
	// the UUIDv7.
	ms := time.Now().Add(-time.Hour).UnixMilli()
	at := strconv.FormatInt(ms+5000, 10) + "-" + strconv.FormatUint(math.MaxUint64, 10)
	uuid := uuidV7At(t, time.UnixMilli(ms))

	ids := []string{"a", "b", "c", uuid, "e", "f", "g", "h"}
	streamIDs := []string{
		strconv.FormatInt(ms-2000, 10) + "-0",
		strconv.FormatInt(ms-1000, 10) + "-0",
		strconv.FormatInt(ms-500, 10) + "-0",
		at,
		strconv.FormatInt(ms+6000, 10) + "-0",
		strconv.FormatInt(ms+7000, 10) + "-0",
		strconv.FormatInt(ms+8000, 10) + "-0",
		strconv.FormatInt(ms+9000, 10) + "-0",
	}

	end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))
	waitForCursor(t, tr, end)

	header, replay, _, windowStart := replayFromRingTo(context.Background(), t, tr, replayWindowMatchers(mercure.MatcherTypeExact, 1), nil, uuid)
	require.Equal(t, at, windowStart, "the window must start at the end of the lookup window")
	assert.Equal(t, uuid, header)
	assert.Equal(t, numberedData(5, 8), replay)
}

// With history_replay_limit 0 there is no ring, but a subscription's own limit
// still applies: the window is read back from the stream.
func TestHistoryReplayLimitZeroKeepsSubscriptionLimit(t *testing.T) {
	t.Parallel()

	hook := &replayCommandHook{}
	tr := newHookedTestTransport(t, []redis.Hook{hook}, WithHistoryReplayLimit(0))
	end := seedReplayWindow(t, tr, numberedIDs(110), 110)
	waitForCursor(t, tr, end)

	ctx := context.WithValue(context.Background(), replayHookKey{}, true)
	matchers := replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000) // keeps 100

	header, replay := replayWindowCtx(ctx, t, tr, matchers, nil, mercure.EarliestLastEventID, end)
	assert.Equal(t, mercure.EarliestLastEventID, header, "earliest")
	assert.Equal(t, numberedData(11, 110), replay, "earliest")

	header, replay = replayWindowCtx(ctx, t, tr, matchers, nil, "10", end)
	assert.Equal(t, mercure.EarliestLastEventID, header, "ID before the window")
	assert.Empty(t, replay, "ID before the window")

	header, replay = replayWindowCtx(ctx, t, tr, matchers, nil, "11", end)
	assert.Equal(t, "11", header, "ID at the window's start")
	assert.Equal(t, numberedData(12, 110), replay, "ID at the window's start")

	hook.mu.Lock()
	defer hook.mu.Unlock()

	assert.Equal(t, 3, hook.calls["xlen"], "XLEN: the window is read back for each resume")
	assert.Equal(t, 3, hook.calls["xrevrange"], "XREVRANGE: the window is read back for each resume")
}
