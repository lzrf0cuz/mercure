// Copyright (c) Kévin Dunglas <kevin@dunglas.dev>, https://mercure.rocks
// Licensed under AGPL-3.0-only with the Mercure Library Exception, see COPYRIGHT.

package mercure

import (
	"bytes"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDispatch(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	topic := "https://example.com"
	s := NewLocalSubscriber("1", slog.Default(), &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers([]string{topic}), nil)

	defer s.Disconnect()

	// Dispatch must be non-blocking
	// Messages coming from the history can be sent after live messages, but must be received first
	s.Dispatch(ctx, &Update{Topics: []string{topic}, ID: "3"}, false)
	s.Dispatch(ctx, &Update{Topics: []string{topic}, ID: "1"}, true)
	s.Dispatch(ctx, &Update{Topics: []string{topic}, ID: "4"}, false)
	s.Dispatch(ctx, &Update{Topics: []string{topic}, ID: "2"}, true)
	s.HistoryDispatched("")

	s.Ready(ctx)

	for i := 1; i <= 4; i++ {
		if u, ok := <-s.Receive(); ok && u != nil {
			assert.Equal(t, strconv.Itoa(i), u.ID)
		}
	}
}

func TestDisconnect(t *testing.T) {
	t.Parallel()

	s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{})
	s.Disconnect()
	// can be called two times without crashing
	s.Disconnect()

	assert.False(t, s.Dispatch(t.Context(), &Update{}, false))
}

func TestLogSubscriber(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&buf, nil))

	s := NewLocalSubscriber("123", logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers([]string{"https://example.com/bar"}), stringsToExactMatchers([]string{"https://example.com/foo"}))

	logger.Info("test", slog.Any("subscriber", s))

	log := buf.String()
	assert.Contains(t, log, `"last_event_id":"123"`)
	assert.Contains(t, log, `"allowed_private_matchers":["exact:https://example.com/foo"]`)
	assert.Contains(t, log, `"subscribed_matchers":["exact:https://example.com/bar"]`)
}

func TestMatchTopic(t *testing.T) {
	t.Parallel()

	tms, err := NewTopicMatcherStore(0)
	require.NoError(t, err)

	s := NewLocalSubscriber("", slog.Default(), tms)
	s.setMatchers([]TopicMatcher{
		{Type: MatcherTypeExact, Pattern: "https://example.com/no-match"},
		{Type: MatcherTypeURLPattern, Pattern: "https://example.com/books/:id"},
	}, []TopicMatcher{
		{Type: MatcherTypeURLPattern, Pattern: "https://example.com/users/foo/*"},
	})

	assert.False(t, s.Match(&Update{Topics: []string{"https://example.com/not-subscribed"}}))
	assert.False(t, s.Match(&Update{Topics: []string{"https://example.com/not-subscribed"}, Private: true}))
	assert.False(t, s.Match(&Update{Topics: []string{"https://example.com/no-match"}, Private: true}))
	assert.False(t, s.Match(&Update{Topics: []string{"https://example.com/books/1"}, Private: true}))

	assert.True(t, s.Match(&Update{Topics: []string{"https://example.com/books/1"}}))
	assert.True(t, s.Match(&Update{Topics: []string{"https://example.com/no-match"}}))
}

func TestMatchTopicDoesNotRecompileEvictedPatterns(t *testing.T) {
	t.Parallel()

	tms, err := NewTopicMatcherStore(DefaultTopicMatcherStoreCacheSize)
	require.NoError(t, err)

	subscribed := urlPatternMatcher("https://example.com/books/:id")
	private := urlPatternMatcher("https://example.com/books/1")

	s := NewLocalSubscriber("", slog.Default(), tms)
	s.setMatchers([]TopicMatcher{subscribed, exactMatcher("https://example.com/foo")}, []TopicMatcher{private})

	// Other subscribers' patterns evicted these ones.
	tms.urlPatterns.InvalidateAll()

	assert.True(t, s.Match(&Update{Topics: []string{"https://example.com/books/1"}, Private: true}))
	assert.False(t, s.Match(&Update{Topics: []string{"https://example.com/books/2"}, Private: true}))
	assert.True(t, s.Match(&Update{Topics: []string{"https://example.com/books/2"}}))
	assert.True(t, s.Match(&Update{Topics: []string{"https://example.com/foo"}}))

	for _, m := range []TopicMatcher{subscribed, private} {
		_, compiled := tms.urlPatterns.GetIfPresent(tms.base() + topicsKeySeparator + m.Pattern)
		assert.False(t, compiled, m.Pattern)
	}
}

func TestSubscriberPinsAtMostTheRequestWeight(t *testing.T) {
	t.Parallel()

	tms, err := NewTopicMatcherStore(DefaultTopicMatcherStoreCacheSize)
	require.NoError(t, err)

	fits := int(maxRequestPatternWeight / (uint64(len(tms.base())) + urlPatternWeight(maximalURLPatterns(1)[0])))
	patterns := maximalURLPatterns(fits + 1)

	grants := make([]TopicMatcher, len(patterns))
	for i, p := range patterns {
		grants[i] = urlPatternMatcher(p)
	}

	s := NewLocalSubscriber("", slog.Default(), tms)
	s.setMatchers([]TopicMatcher{urlPatternMatcher("https://example.com/*")}, grants)

	require.Len(t, s.allowedPrivatePrograms, len(grants))

	for i := range fits {
		assert.Equal(t, grants[i], s.allowedPrivatePrograms[i].matcher)
	}

	assert.Zero(t, s.allowedPrivatePrograms[fits], "over the budget")

	lastTopic := "https://example.com/" + strconv.Itoa(fits) + "/" + strings.Repeat("a", maxPatternLength-len("https://example.com/"+strconv.Itoa(fits)+"/"))
	assert.True(t, s.Match(&Update{Topics: []string{lastTopic}, Private: true}))
}

func TestSubscriberDoesNotBlockWhenChanIsFull(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{})
	s.Ready(ctx)

	for i := 0; i <= outBufferLength; i++ {
		s.Dispatch(ctx, &Update{}, false)
	}

	for range s.Receive() { //nolint:revive
	}
}

func TestLiveQueueBoundedBeforeReady(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{})
	require.True(t, s.Dispatch(ctx, &Update{ID: "history"}, true))

	for i := 1; i < outBufferLength; i++ {
		require.True(t, s.Dispatch(ctx, &Update{}, false))
	}

	assert.False(t, s.Dispatch(ctx, &Update{}, false))
	assert.True(t, s.disconnected.Load())
	assert.Len(t, s.liveQueue, outBufferLength-1)
	assert.Zero(t, s.Ready(ctx))
}

func TestClaimBackpressureLoss(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	t.Run("out channel full", func(t *testing.T) {
		t.Parallel()

		s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{}, withOutBuffer(MinSubscriberOutBuffer))
		s.Ready(ctx)

		for range MinSubscriberOutBuffer {
			require.True(t, s.Dispatch(ctx, &Update{}, false))
		}

		assert.False(t, s.ClaimBackpressureLoss(), "the subscriber has not fallen behind yet")
		assert.False(t, s.Dispatch(ctx, &Update{}, false))

		s.Disconnect()
		assert.True(t, s.ClaimBackpressureLoss(), "a later Disconnect does not clear the unclaimed loss")
		assert.False(t, s.ClaimBackpressureLoss(), "the claim succeeds once")
	})

	t.Run("live queue overflows in Dispatch before Ready", func(t *testing.T) {
		t.Parallel()

		s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{}, withOutBuffer(MinSubscriberOutBuffer))

		for range MinSubscriberOutBuffer {
			require.True(t, s.Dispatch(ctx, &Update{}, false), "queued: the subscriber is not ready")
		}

		assert.False(t, s.Dispatch(ctx, &Update{}, false))
		assert.False(t, s.ready.Load())
		assert.True(t, s.ClaimBackpressureLoss())
		assert.False(t, s.ClaimBackpressureLoss(), "the claim succeeds once")
	})

	t.Run("live queue overflows in Ready", func(t *testing.T) {
		t.Parallel()

		s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{}, withOutBuffer(MinSubscriberOutBuffer))
		require.True(t, s.Dispatch(ctx, &Update{}, false), "queued: the subscriber is not ready")

		for range MinSubscriberOutBuffer {
			require.True(t, s.Dispatch(ctx, &Update{}, true))
		}

		assert.Zero(t, s.Ready(ctx))
		assert.True(t, s.disconnected.Load())
		assert.True(t, s.ClaimBackpressureLoss())
		assert.False(t, s.ClaimBackpressureLoss(), "the claim succeeds once")
	})

	t.Run("Disconnect", func(t *testing.T) {
		t.Parallel()

		s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{})
		s.Ready(ctx)
		s.Disconnect()

		assert.False(t, s.ClaimBackpressureLoss())
	})

	t.Run("concurrent claims", func(t *testing.T) {
		t.Parallel()

		const (
			rounds    = 500
			claimants = 64
		)

		for range rounds {
			s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{}, withOutBuffer(MinSubscriberOutBuffer))
			s.Ready(ctx)

			for range MinSubscriberOutBuffer {
				require.True(t, s.Dispatch(ctx, &Update{}, false))
			}

			require.False(t, s.Dispatch(ctx, &Update{}, false))

			var (
				wg     sync.WaitGroup
				claims atomic.Int32
			)

			start := make(chan struct{})

			for range claimants {
				wg.Go(func() {
					<-start

					if s.ClaimBackpressureLoss() {
						claims.Add(1)
					}
				})
			}

			close(start)
			wg.Wait()

			require.Equal(t, int32(1), claims.Load(), "exactly one of %d concurrent claims succeeds", claimants)
		}
	})

	t.Run("Dispatch after Disconnect", func(t *testing.T) {
		t.Parallel()

		s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{}, withOutBuffer(MinSubscriberOutBuffer))
		s.Ready(ctx)

		for range MinSubscriberOutBuffer {
			require.True(t, s.Dispatch(ctx, &Update{}, false))
		}

		s.Disconnect()

		assert.False(t, s.Dispatch(ctx, &Update{}, false))
		assert.False(t, s.ClaimBackpressureLoss())
	})
}

// Subscription events are private updates whose topics the client sizes: a
// stream whose grants exclude them must not run its own URL Patterns on them.
func TestMatchTopicsChecksGrantsFirst(t *testing.T) {
	t.Parallel()

	tms, err := NewTopicMatcherStore(100)
	require.NoError(t, err)

	const pattern = "/.well-known/mercure/subscriptions/*"

	topics := []string{"/.well-known/mercure/subscriptions/exact/foo/urn%3Auuid%3Abar"}
	key := matchCacheKey{Base: tms.base(), Type: MatcherTypeURLPattern, Pattern: pattern, Topics: topics[0]}

	for _, grants := range [][]TopicMatcher{nil, stringsToExactMatchers([]string{"https://example.com/unrelated"})} {
		s := NewLocalSubscriber("", slog.Default(), tms)
		s.setMatchers([]TopicMatcher{{Type: MatcherTypeURLPattern, Pattern: pattern}}, grants)

		assert.False(t, s.MatchTopics(topics, true))

		_, evaluated := tms.matchCache.GetIfPresent(key)
		assert.False(t, evaluated)
	}

	s := NewLocalSubscriber("", slog.Default(), tms)
	s.setMatchers([]TopicMatcher{{Type: MatcherTypeURLPattern, Pattern: pattern}}, []TopicMatcher{{Type: MatcherTypeURLPattern, Pattern: pattern}})

	assert.True(t, s.MatchTopics(topics, true))
	assert.True(t, s.MatchTopics(topics, false))
}

func TestNewLocalSubscriberOutBuffer(t *testing.T) {
	t.Parallel()

	tms := &TopicMatcherStore{}

	t.Run("default when unconfigured", func(t *testing.T) {
		t.Parallel()

		s := NewLocalSubscriber("", slog.Default(), tms)
		assert.Equal(t, outBufferLength, cap(s.out))
	})

	t.Run("custom value sizes the out channel", func(t *testing.T) {
		t.Parallel()

		s := NewLocalSubscriber("", slog.Default(), tms, withOutBuffer(32))
		assert.Equal(t, 32, cap(s.out))
	})

	t.Run("zero from an unconfigured hub falls back to default", func(t *testing.T) {
		t.Parallel()

		s := NewLocalSubscriber("", slog.Default(), tms, withOutBuffer(0))
		assert.Equal(t, outBufferLength, cap(s.out))
	})
}

// TestLocalSubscriberLiveQueueHonorsConfiguredBuffer: a smaller configured buffer
// sheds the pre-ready liveQueue earlier. The subscriber is not Ready, so dispatches
// take the liveQueue path, bounded by the out channel's free capacity.
func TestLocalSubscriberLiveQueueHonorsConfiguredBuffer(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{}, withOutBuffer(MinSubscriberOutBuffer))

	for range MinSubscriberOutBuffer {
		assert.True(t, s.Dispatch(ctx, &Update{}, false), "updates up to the configured bound are queued")
	}

	assert.False(t, s.Dispatch(ctx, &Update{}, false), "exceeding the configured (small) bound sheds, well below the default 1000")
}

// A subscription with no URL Pattern or URI Template has no replay limit. A
// limit for it would cap its replay on a Bolt history or a Redis stream longer
// than 100,000 updates.
func TestSubscriberReplayLimitWithoutCountedMatchers(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name                string
		subscribed, private []TopicMatcher
	}{
		{"no matchers", nil, nil},
		{"exact matchers", stringsToExactMatchers([]string{"https://example.com/a"}), stringsToExactMatchers([]string{"https://example.com/b"})},
		{"*", []TopicMatcher{urlPatternMatcher("*")}, stringsToExactMatchers([]string{"*"})},
		{"deprecated topics without a template", []TopicMatcher{{Type: deprecatedMatcherTypeName, Pattern: "https://example.com/a"}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := NewLocalSubscriber(EarliestLastEventID, slog.Default(), &TopicMatcherStore{})
			s.setMatchers(tc.subscribed, tc.private)

			limit, ok := s.ReplayLimit()
			assert.False(t, ok)
			assert.Zero(t, limit)
		})
	}
}
