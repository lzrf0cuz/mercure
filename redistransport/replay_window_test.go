package redistransport

import (
	"context"
	"errors"
	"net/url"
	"slices"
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

const (
	replayWindowTopic      = "https://example.com/replay-window"
	replayWindowOtherTopic = "https://example.com/replay-window-other"
)

// replayWindowMatchers returns n matchers of type typ. Only the first matches
// replayWindowTopic.
func replayWindowMatchers(typ mercure.MatcherType, n int) []mercure.TopicMatcher {
	matchers := make([]mercure.TopicMatcher, n)
	matchers[0] = mercure.TopicMatcher{Type: typ, Pattern: replayWindowTopic}

	for i := 1; i < n; i++ {
		matchers[i] = mercure.TopicMatcher{Type: typ, Pattern: "https://example.com/unmatched/" + strconv.Itoa(i)}
	}

	return matchers
}

// seedReplayWindow appends one entry per ID to the stream, numbered from 1:
// entry i carries ids[i-1] and the data i. The first onTopic entries are on
// replayWindowTopic, the others on replayWindowOtherTopic. It returns the
// last entry's stream ID, the replay's end.
func seedReplayWindow(t *testing.T, tr *RedisTransport, ids []string, onTopic int) string {
	t.Helper()

	return seedReplayWindowAt(t, tr, ids, nil, onTopic)
}

// seedReplayWindowAt is seedReplayWindow with entry i stored at streamIDs[i-1].
// A nil streamIDs lets Redis assign them.
func seedReplayWindowAt(t *testing.T, tr *RedisTransport, ids, streamIDs []string, onTopic int) string {
	t.Helper()

	ctx := context.Background()
	pipe := tr.client.Pipeline()
	cmds := make([]*redis.StringCmd, len(ids))

	for i, id := range ids {
		topic := replayWindowOtherTopic
		if i < onTopic {
			topic = replayWindowTopic
		}

		data, err := (*tr.codec.Load()).Marshal(&mercure.Update{ID: id, Topics: []string{topic}, Data: strconv.Itoa(i + 1)})
		require.NoError(t, err)

		args := &redis.XAddArgs{Stream: tr.key(""), Values: map[string]any{"eventID": id, "data": string(data)}}
		if streamIDs != nil {
			args.ID = streamIDs[i]
		}

		cmds[i] = pipe.XAdd(ctx, args)
	}

	_, err := pipe.Exec(ctx)
	require.NoError(t, err)

	return cmds[len(cmds)-1].Val()
}

// numberedIDs returns the IDs "1" to strconv.Itoa(n).
func numberedIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = strconv.Itoa(i + 1)
	}

	return ids
}

// numberedData returns the data of entries `from` through `to`, inclusive.
func numberedData(from, to int) []string {
	return numberedIDs(to)[from-1:]
}

// replayWindow replays the history up to toStreamID for a subscriber that
// sent lastEventID and has the subscribed and allowed-private matchers. It
// returns the Mercure-Last-Event-ID answer and the data of the replayed
// updates.
func replayWindow(t *testing.T, tr *RedisTransport, subscribed, private []mercure.TopicMatcher, lastEventID, toStreamID string) (string, []string) {
	t.Helper()

	return replayWindowCtx(context.Background(), t, tr, subscribed, private, lastEventID, toStreamID)
}

// replayWindowCtx is replayWindow with the replay running under ctx.
func replayWindowCtx(ctx context.Context, t *testing.T, tr *RedisTransport, subscribed, private []mercure.TopicMatcher, lastEventID, toStreamID string) (string, []string) {
	t.Helper()

	sub := mercure.NewLocalSubscriber(lastEventID, testLogger(), testTopicMatcherStore())
	sub.SetMatchers(subscribed, private)

	rs := tr.newReplayStateForTest(sub, toStreamID)
	require.NoError(t, rs.run(ctx))

	return rs.responseLastEventID(), drainData(sub)
}

// newReplayStateForTest is newHistoryReplayState for a replay whose window the
// ring does not give: the window is read back from the stream.
func (t *RedisTransport) newReplayStateForTest(s *mercure.LocalSubscriber, toStreamID string) *historyReplayState {
	return t.newHistoryReplayState(s, toStreamID, "", replayKeep(s, t.opts.historyReplayLimit))
}

type replayWindowCase struct {
	name        string
	lastEventID string
	wantHeader  string
	wantReplay  []string
}

// runReplayWindowTable runs each case with the window read back from the
// stream. When the cursor that replayBounds returns equals toStreamID and the
// ring knows the window's start, it runs the case again from the start the ring
// gives AddSubscriber.
func runReplayWindowTable(t *testing.T, tr *RedisTransport, subscribed, private []mercure.TopicMatcher, toStreamID string, cases []replayWindowCase) {
	t.Helper()

	require.Eventually(t, func() bool { return !compareStreamIDs(toStreamID, *tr.lastDispatchedStreamID.Load()) },
		5*time.Second, 5*time.Millisecond, "the listener must process the stream up to %s", toStreamID)

	for _, tc := range cases {
		header, replay := replayWindow(t, tr, subscribed, private, tc.lastEventID, toStreamID)
		assert.Equal(t, tc.wantHeader, header, tc.name)
		assert.Equal(t, tc.wantReplay, replay, tc.name)

		// The ring leg replays up to the cursor replayBounds reads, which may
		// have moved past toStreamID by now, so the ring leg is checked only
		// when they match.
		if header, replay, end, windowStart := replayFromRingTo(context.Background(), t, tr, subscribed, private, tc.lastEventID); end == toStreamID && windowStart != "" {
			assert.Equal(t, tc.wantHeader, header, tc.name+", ring")
			assert.Equal(t, tc.wantReplay, replay, tc.name+", ring")
		}
	}
}

// runReplayWindowCases pins the replay window that Subscriber.ReplayLimit and
// history_replay_limit set, with the Bolt transport's semantics: a replay
// keeps the newest entries up to its end, an `earliest` request replays only
// those, and a Last-Event-ID older than them is answered as unknown, with
// `earliest`, and replays nothing.
// newTransport returns a transport on a fresh stream, built with opts.
func runReplayWindowCases(t *testing.T, newTransport func(t *testing.T, opts ...Option) *RedisTransport) {
	t.Helper()

	// 1,000 URL Patterns keep the newest 100 of 110 entries: 11 to 110.
	t.Run("URL Patterns", func(t *testing.T) {
		t.Parallel()

		tr := newTransport(t)
		end := seedReplayWindow(t, tr, numberedIDs(110), 110)

		runReplayWindowTable(t, tr, replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000), nil, end, []replayWindowCase{
			{"earliest", mercure.EarliestLastEventID, mercure.EarliestLastEventID, numberedData(11, 110)},
			{"ID before the window", "10", mercure.EarliestLastEventID, nil},
			{"ID at the window's start", "11", "11", numberedData(12, 110)},
		})
	})

	// Exact matchers do not count, and the stream is shorter than the default
	// history_replay_limit: the whole stream is replayed.
	t.Run("exact matchers", func(t *testing.T) {
		t.Parallel()

		tr := newTransport(t)
		end := seedReplayWindow(t, tr, numberedIDs(110), 110)

		runReplayWindowTable(t, tr, replayWindowMatchers(mercure.MatcherTypeExact, 1000), nil, end, []replayWindowCase{
			{"earliest", mercure.EarliestLastEventID, mercure.EarliestLastEventID, numberedData(1, 110)},
			{"oldest ID", "1", "1", numberedData(2, 110)},
		})
	})

	// history_replay_limit applies to every subscriber. With URL Patterns, the
	// smaller of it and Subscriber.ReplayLimit applies: 1,000 URL Patterns keep
	// 100 entries.
	t.Run("history_replay_limit", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name     string
			limit    int
			matchers []mercure.TopicMatcher
			cases    []replayWindowCase
		}{
			{"100, exact matchers", 100, replayWindowMatchers(mercure.MatcherTypeExact, 1), []replayWindowCase{
				{"earliest", mercure.EarliestLastEventID, mercure.EarliestLastEventID, numberedData(11, 110)},
				{"ID before the window", "10", mercure.EarliestLastEventID, nil},
				{"ID at the window's start", "11", "11", numberedData(12, 110)},
			}},
			{"0, exact matchers", 0, replayWindowMatchers(mercure.MatcherTypeExact, 1), []replayWindowCase{
				{"earliest", mercure.EarliestLastEventID, mercure.EarliestLastEventID, numberedData(1, 110)},
				{"oldest ID", "1", "1", numberedData(2, 110)},
			}},
			{"105, URL Patterns", 105, replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000), []replayWindowCase{
				{"earliest", mercure.EarliestLastEventID, mercure.EarliestLastEventID, numberedData(11, 110)},
				{"ID before the window", "10", mercure.EarliestLastEventID, nil},
			}},
			{"50, URL Patterns", 50, replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000), []replayWindowCase{
				{"earliest", mercure.EarliestLastEventID, mercure.EarliestLastEventID, numberedData(61, 110)},
				{"ID before the window", "60", mercure.EarliestLastEventID, nil},
				{"ID at the window's start", "61", "61", numberedData(62, 110)},
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				tr := newTransport(t, WithHistoryReplayLimit(tc.limit))
				end := seedReplayWindow(t, tr, numberedIDs(110), 110)

				runReplayWindowTable(t, tr, tc.matchers, nil, end, tc.cases)
			})
		}
	})

	// 90 URL Patterns keep 1,111 entries, more than one XREVRANGE page, so the
	// window lookup pages back. Only entries 1 to 20 match, which keeps the
	// replay within the subscriber's buffer.
	t.Run("window over several pages", func(t *testing.T) {
		t.Parallel()

		tr := newTransport(t)
		end := seedReplayWindow(t, tr, numberedIDs(1121), 20)

		runReplayWindowTable(t, tr, replayWindowMatchers(mercure.MatcherTypeURLPattern, 90), nil, end, []replayWindowCase{
			{"earliest", mercure.EarliestLastEventID, mercure.EarliestLastEventID, numberedData(11, 20)},
			{"ID before the window", "10", mercure.EarliestLastEventID, nil},
			{"ID at the window's start", "11", "11", numberedData(12, 20)},
		})
	})

	// A hub-assigned UUIDv7 seeks before every entry. The seek moves to the
	// window's start, so an ID before the window is not found.
	t.Run("UUIDv7", func(t *testing.T) {
		t.Parallel()

		tr := newTransport(t)

		ids := make([]string, 110)
		for i := range ids {
			ids[i] = uuidV7At(t, time.Now())
		}

		end := seedReplayWindow(t, tr, ids, 110)

		runReplayWindowTable(t, tr, replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000), nil, end, []replayWindowCase{
			{"ID before the window", ids[9], mercure.EarliestLastEventID, nil},
			{"ID at the window's start", ids[10], ids[10], numberedData(12, 110)},
		})
	})

	// The cases of a window that keeps the newest 100 of 110 entries.
	newest100Of110 := []replayWindowCase{
		{"earliest", mercure.EarliestLastEventID, mercure.EarliestLastEventID, numberedData(11, 110)},
		{"ID before the window", "10", mercure.EarliestLastEventID, nil},
		{"ID at the window's start", "11", "11", numberedData(12, 110)},
	}

	// URI Templates count like URL Patterns: 1 URL Pattern and 999 URI Templates
	// keep 100 entries. The hub tags URI Templates with the deprecated matcher
	// type; they count without the deprecated_topic build tag, though only
	// that build matches them.
	t.Run("URI Templates", func(t *testing.T) {
		t.Parallel()

		tr := newTransport(t)
		end := seedReplayWindow(t, tr, numberedIDs(110), 110)

		matchers := replayWindowMatchers(mercure.MatcherTypeURLPattern, 1)
		for i := 1; i < 1000; i++ {
			matchers = append(matchers, mercure.TopicMatcher{
				Type:    mercure.MatcherType("_deprecated_topic"),
				Pattern: "https://example.com/unmatched/" + strconv.Itoa(i) + "/{id}",
			})
		}

		runReplayWindowTable(t, tr, matchers, nil, end, newest100Of110)
	})

	// Only the URL Patterns of a mixed subscription count: 1,000 URL Patterns
	// and 1,000 exact matchers keep 100 entries, not 50.
	t.Run("exact and URL Pattern matchers", func(t *testing.T) {
		t.Parallel()

		tr := newTransport(t)
		end := seedReplayWindow(t, tr, numberedIDs(110), 110)

		matchers := slices.Concat(
			replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000),
			replayWindowMatchers(mercure.MatcherTypeExact, 1000),
		)

		runReplayWindowTable(t, tr, matchers, nil, end, newest100Of110)
	})

	// The URL Patterns of the token's subscribe claim count: 1 subscribed and
	// 999 allowed-private URL Patterns keep 100 entries.
	t.Run("private URL Patterns", func(t *testing.T) {
		t.Parallel()

		tr := newTransport(t)
		end := seedReplayWindow(t, tr, numberedIDs(110), 110)

		private := replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000)[1:]

		runReplayWindowTable(t, tr, replayWindowMatchers(mercure.MatcherTypeURLPattern, 1), private, end, newest100Of110)
	})

	// Entries appended after the replay's end are outside the replay and do not
	// shift the window. They carry the data 1 to 50, on the subscribed topic.
	t.Run("entries after the replay's end", func(t *testing.T) {
		t.Parallel()

		tr := newTransport(t)
		end := seedReplayWindow(t, tr, numberedIDs(110), 110)

		suffix := numberedIDs(50)
		for i := range suffix {
			suffix[i] = "suffix-" + suffix[i]
		}

		seedReplayWindow(t, tr, suffix, len(suffix))

		runReplayWindowTable(t, tr, replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000), nil, end, newest100Of110)
	})

	// Through the hub and AddSubscriber: 100 URL Patterns, the most a request
	// carries, keep the newest 1,000 of 1,010 entries. Only entries 1 to 20
	// are on the subscribed topic.
	t.Run("AddSubscriber", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name       string
			at         int // the entry whose ID is requested, from 1
			wantHeader bool
			wantReplay []string
		}{
			{"ID before the window", 10, false, nil},
			{"ID at the window's start", 11, true, numberedData(12, 20)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				tr := newTransport(t)

				ids := make([]string, 1010)
				for i := range ids {
					ids[i] = uuidV7At(t, time.Now())
				}

				end := seedReplayWindow(t, tr, ids, 20)
				require.Eventually(t, func() bool { return *tr.lastDispatchedStreamID.Load() == end },
					5*time.Second, 10*time.Millisecond, "the listener must consume the history")

				query := url.Values{}
				query.Add("match_urlpattern", replayHeaderTopic)

				for _, m := range replayWindowMatchers(mercure.MatcherTypeURLPattern, 99) {
					query.Add("match_urlpattern", m.Pattern)
				}

				query.Set("last_event_id", ids[tc.at-1])

				wantHeader := mercure.EarliestLastEventID
				if tc.wantHeader {
					wantHeader = ids[tc.at-1]
				}

				header, replay := subscribeQueryAndReadReplay(t, tr, query)
				assert.Equal(t, wantHeader, header, "Mercure-Last-Event-ID")
				assert.Equal(t, tc.wantReplay, replay, "replayed updates")
			})
		}
	})
}

// TestHistoryReplayWindow runs the replay-window cases on miniredis;
// TestReal_HistoryReplayWindow runs them on a real server.
func TestHistoryReplayWindow(t *testing.T) {
	t.Parallel()

	runReplayWindowCases(t, func(t *testing.T, opts ...Option) *RedisTransport {
		t.Helper()

		transport, _ := newTestTransport(t, opts...)

		return transport
	})
}

// A UUIDv7 dated past its entry by more than the clock-skew margin seeks past
// the replay's end. Its entry lies outside the lookup window, so the ID is not
// found and nothing is replayed, whether the entry is before the replay window
// or at its start.
func TestHistoryReplayWindowV7UUIDAheadSeekPastReplayEnd(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		at         int // the entry carrying X, from 1
		wantReplay []string
	}{
		{"ID before the window", 10, nil},
		{"ID at the window's start", 11, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tr, mr := newTestTransport(t)
			redisNow := time.Now().Add(-time.Hour)
			mr.SetTime(redisNow)

			x := uuidV7At(t, redisNow.Add(2*tr.opts.clockSkewMargin))
			ids := numberedIDs(110)
			ids[tc.at-1] = x
			end := seedReplayWindow(t, tr, ids, 110)

			sub := mercure.NewLocalSubscriber(x, testLogger(), testTopicMatcherStore())
			require.True(t, compareStreamIDs(tr.newReplayStateForTest(sub, end).seekStreamID, end), "the seek must be past the replay's end")

			wantHeader := mercure.EarliestLastEventID
			if tc.wantReplay != nil {
				wantHeader = x
			}

			header, replay := replayWindow(t, tr, replayWindowMatchers(mercure.MatcherTypeURLPattern, 1000), nil, x, end)
			assert.Equal(t, wantHeader, header)
			assert.Equal(t, tc.wantReplay, replay)
		})
	}
}

// replayHookKey marks the context of the replay a replayCommandHook watches.
type replayHookKey struct{}

// replayCommandHook counts the calls of each command, and the stream entries
// each returns, but only for commands whose context carries replayHookKey, so
// the listener's and the health check's commands are not counted. It ignores
// HELLO. It fails the failOn-th call of failName. After each call that does
// not fail, it calls onDone, when set, with the command's name and ordinal.
type replayCommandHook struct {
	failName string
	failOn   int
	onDone   func(name string, call int)

	mu      sync.Mutex
	calls   map[string]int
	entries map[string]int
}

var errReplayCommandHook = errors.New("replay command hook failure")

func (*replayCommandHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *replayCommandHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		// go-redis sends HELLO whenever the pool dials a connection, under
		// the context of the command that needed it.
		if ctx.Value(replayHookKey{}) == nil || cmd.Name() == "hello" {
			return next(ctx, cmd)
		}

		h.mu.Lock()
		if h.calls == nil {
			h.calls, h.entries = map[string]int{}, map[string]int{}
		}

		h.calls[cmd.Name()]++
		call := h.calls[cmd.Name()]
		fail := cmd.Name() == h.failName && call == h.failOn
		h.mu.Unlock()

		if fail {
			cmd.SetErr(errReplayCommandHook)

			return errReplayCommandHook
		}

		err := next(ctx, cmd)

		if c, ok := cmd.(*redis.XMessageSliceCmd); ok {
			h.mu.Lock()
			h.entries[cmd.Name()] += len(c.Val())
			h.mu.Unlock()
		}

		if h.onDone != nil {
			h.onDone(cmd.Name(), call)
		}

		return err
	}
}

func (*replayCommandHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// onePerSecond returns n timestamps one second apart, starting an hour ago, as
// the UUIDv7 and the stream ID of each. The seek of a UUIDv7 among them is then
// clock_skew_margin worth of entries before it.
func onePerSecond(t *testing.T, n int) (ids, streamIDs []string) {
	t.Helper()

	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	ids = make([]string, n)
	streamIDs = make([]string, n)

	for i := range ids {
		at := base.Add(time.Duration(i) * time.Second)
		ids[i] = uuidV7At(t, at)
		streamIDs[i] = strconv.FormatInt(at.UnixMilli(), 10) + "-0"
	}

	return ids, streamIDs
}

// seedOnePerSecond appends the n entries of onePerSecond, every one on
// replayWindowTopic. It returns the IDs and the replay's end.
func seedOnePerSecond(t *testing.T, tr *RedisTransport, n int) ([]string, string) {
	t.Helper()

	ids, streamIDs := onePerSecond(t, n)

	return ids, seedReplayWindowAt(t, tr, ids, streamIDs, n)
}

// A capped resume from a UUIDv7 d entries before the replay's end reads the
// entries from its seek on, not the window: one XREVRANGE back to the seek and
// one XRANGE from the ID.
func TestHistoryReplayWindowV7ResumeReadsFromTheSeek(t *testing.T) {
	t.Parallel()

	hook := &replayCommandHook{}
	tr := newHookedTestTransport(t, []redis.Hook{hook})

	// 100 URL Patterns keep 1,000 of the 2,000 entries.
	const entries, d = 2000, 5

	ids, end := seedOnePerSecond(t, tr, entries)
	requested := entries - d // the entry whose ID is requested, from 1
	ctx := context.WithValue(context.Background(), replayHookKey{}, true)

	header, replay := replayWindowCtx(ctx, t, tr, replayWindowMatchers(mercure.MatcherTypeURLPattern, 100), nil, ids[requested-1], end)
	assert.Equal(t, ids[requested-1], header)
	assert.Equal(t, numberedData(requested+1, entries), replay)

	// From the seek: the entries in the clock-skew margin before the ID, the ID,
	// and the d entries after it.
	fromSeek := int(tr.opts.clockSkewMargin/time.Second) + 1 + d

	hook.mu.Lock()
	defer hook.mu.Unlock()

	assert.Equal(t, map[string]int{"xlen": 1, "xrevrange": 1, "xrange": 1}, hook.calls, "commands")
	assert.Equal(t, map[string]int{"xrevrange": fromSeek, "xrange": d + 1}, hook.entries, "entries read")
}

// history_replay_limit bounds the reads of an exact-topic subscriber's
// resume: an XREVRANGE of at most the limit's entries finds the window's start. A
// UUIDv7 older than the window is then not found, and its scan reads nothing.
func TestHistoryReplayLimitBoundsReads(t *testing.T) {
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
			"ID older than the window",
			func(ids []string) string { return ids[999] },
			func([]string) string { return mercure.EarliestLastEventID },
			nil,
			map[string]int{"xrevrange": limit, "xrange": 0},
		},
		{
			"ID in the window",
			func(ids []string) string { return ids[entries-limit/2-1] },
			func(ids []string) string { return ids[entries-limit/2-1] },
			numberedData(entries-limit/2+1, entries),
			// From the seek, clock_skew_margin before the ID, to the end.
			map[string]int{"xrevrange": margin + limit/2 + 1, "xrange": limit/2 + 1},
		},
		{
			"earliest",
			func([]string) string { return mercure.EarliestLastEventID },
			func([]string) string { return mercure.EarliestLastEventID },
			numberedData(entries-limit+1, entries),
			map[string]int{"xrevrange": limit, "xrange": limit},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			hook := &replayCommandHook{}
			tr := newHookedTestTransport(t, []redis.Hook{hook}, WithHistoryReplayLimit(limit))
			ids, end := seedOnePerSecond(t, tr, entries)
			ctx := context.WithValue(context.Background(), replayHookKey{}, true)

			header, replay := replayWindowCtx(ctx, t, tr, replayWindowMatchers(mercure.MatcherTypeExact, 1), nil, tc.requested(ids), end)
			assert.Equal(t, tc.wantHeader(ids), header)
			assert.Equal(t, tc.wantReplay, replay)

			hook.mu.Lock()
			defer hook.mu.Unlock()

			assert.Equal(t, tc.wantRead, hook.entries, "entries read")
		})
	}
}

// A failed window lookup fails the replay: AddSubscriber returns the error,
// counts the subscriber in subscribers_lost{reason="history_replay_failed"},
// and replays nothing, rather than running an uncapped replay.
func TestHistoryReplayWindowLookupErrorFailsReplay(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		failName string
		failOn   int
		// request returns the Last-Event-ID from the seeded IDs.
		request func(ids []string) string
	}{
		{"XLEN", "xlen", 1, func(ids []string) string { return ids[len(ids)-5] }},
		{"XREVRANGE to the seek", "xrevrange", 1, func(ids []string) string { return ids[len(ids)-5] }},
		{"XREVRANGE for earliest", "xrevrange", 1, func([]string) string { return mercure.EarliestLastEventID }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			hook := &replayCommandHook{failName: tc.failName, failOn: tc.failOn}
			tr := newHookedTestTransport(t, []redis.Hook{hook}, WithPrometheusRegisterer(prometheus.NewRegistry()))

			// 100 URL Patterns keep 1,000 of the 1,200 entries.
			ids, end := seedOnePerSecond(t, tr, 1200)
			require.Eventually(t, func() bool { return *tr.lastDispatchedStreamID.Load() == end },
				5*time.Second, 10*time.Millisecond, "the listener must consume the history")

			// An empty ring sends the replay to the window lookup.
			tr.resetReplayRing()

			sub := mercure.NewLocalSubscriber(tc.request(ids), testLogger(), testTopicMatcherStore())
			sub.SetMatchers(replayWindowMatchers(mercure.MatcherTypeURLPattern, 100), nil)

			ctx := context.WithValue(context.Background(), replayHookKey{}, true)
			err := tr.AddSubscriber(ctx, sub)
			require.ErrorIs(t, err, errReplayCommandHook)
			require.ErrorContains(t, err, strings.ToUpper(tc.failName))

			assert.InDelta(t, 1.0, counterValueForTest(t, tr.metrics.Load().lostCounter(lossReasonHistoryReplayFailed)), 0,
				"subscribers_lost{reason=history_replay_failed}")
			assert.Empty(t, drainData(sub), "replayed updates")
		})
	}
}

// replayWindowKeep10 returns 10,000 URL Patterns, which keep 10 entries. Only
// the first matches replayWindowTopic.
func replayWindowKeep10() []mercure.TopicMatcher {
	return replayWindowMatchers(mercure.MatcherTypeURLPattern, 10000)
}

// A requested UUIDv7 that the window lookup finds and that is deleted (XDEL)
// before the scan reads it is not found, and nothing is replayed. The scan
// does not fall back to the entries before the seek, where an older entry
// carries the same ID.
func TestHistoryReplayWindowMatchDeletedBeforeScan(t *testing.T) {
	t.Parallel()

	// 10,000 URL Patterns keep 10 of the 40 entries. Entry 5, before the
	// window, carries the ID of entry 37.
	ids, streamIDs := onePerSecond(t, 40)
	ids[4] = ids[36]

	var tr *RedisTransport

	// Delete entry 37 once the window lookup has found it.
	hook := &replayCommandHook{onDone: func(name string, call int) {
		if name == "xrevrange" && call == 1 {
			assert.NoError(t, tr.client.XDel(context.Background(), tr.key(""), streamIDs[36]).Err())
		}
	}}
	tr = newHookedTestTransport(t, []redis.Hook{hook})
	end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))

	ctx := context.WithValue(context.Background(), replayHookKey{}, true)
	header, replay := replayWindowCtx(ctx, t, tr, replayWindowKeep10(), nil, ids[36], end)
	assert.Equal(t, mercure.EarliestLastEventID, header)
	assert.Empty(t, replay)
}

// When the requested ID is reused, the replay resumes after its oldest
// occurrence from the seek on, as the scan without a window does. An
// occurrence before the seek is skipped.
func TestHistoryReplayWindowReusedID(t *testing.T) {
	t.Parallel()

	// 10,000 URL Patterns keep entries 31 to 40. The ID of entry 37 seeks to
	// entry 32, clock_skew_margin earlier.
	for _, tc := range []struct {
		name       string
		reuse      int // the entry that also carries the ID of entry 37, from 1
		wantReplay []string
	}{
		{"both occurrences from the seek on", 35, numberedData(36, 40)},
		{"one occurrence before the seek", 31, numberedData(38, 40)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tr, _ := newTestTransport(t)
			ids, streamIDs := onePerSecond(t, 40)
			ids[tc.reuse-1] = ids[36]
			end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))

			header, replay := replayWindow(t, tr, replayWindowKeep10(), nil, ids[36], end)
			assert.Equal(t, ids[36], header)
			assert.Equal(t, tc.wantReplay, replay)
		})
	}
}

// A publisher whose clock runs ahead of Redis by more than clock_skew_margin
// dates its UUIDv7 past its entry by more than the margin. The entry, the
// oldest the replay window keeps, then lies outside the ID's lookup window, so
// the ID is not found and nothing is replayed.
func TestHistoryReplayWindowPublisherClockAhead(t *testing.T) {
	t.Parallel()

	tr, _ := newTestTransport(t)

	// 10,000 URL Patterns keep entries 31 to 40. Entry 31 carries an ID dated
	// twice clock_skew_margin after it, which seeks to entry 36.
	ids, streamIDs := onePerSecond(t, 40)
	ms, err := strconv.ParseInt(strings.TrimSuffix(streamIDs[30], "-0"), 10, 64)
	require.NoError(t, err)

	ids[30] = uuidV7At(t, time.UnixMilli(ms).Add(2*tr.opts.clockSkewMargin))
	end := seedReplayWindowAt(t, tr, ids, streamIDs, len(ids))

	sub := mercure.NewLocalSubscriber(ids[30], testLogger(), testTopicMatcherStore())
	require.Equal(t, streamIDs[35], tr.newReplayStateForTest(sub, end).seekStreamID, "the seek must be entry 36")

	header, replay := replayWindow(t, tr, replayWindowKeep10(), nil, ids[30], end)
	assert.Equal(t, mercure.EarliestLastEventID, header)
	assert.Empty(t, replay)
}

// A replay that ends at 0-0 keeps no entry, so an ID that is not a UUIDv7 is
// not found, and nothing is replayed. A replay ends there when the stream was
// empty when the transport started, and the listener has not yet dispatched
// the entries added since.
func TestHistoryReplayWindowEndsAtZero(t *testing.T) {
	t.Parallel()

	tr, _ := newTestTransport(t)
	seedReplayWindow(t, tr, numberedIDs(40), 40)

	header, replay := replayWindow(t, tr, replayWindowKeep10(), nil, "5", streamIDEarliest)
	assert.Equal(t, mercure.EarliestLastEventID, header)
	assert.Empty(t, replay)
}
