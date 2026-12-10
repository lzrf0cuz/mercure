package redistransport

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dunglas/mercure"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setAfterMatchHookForTests installs the post-match dispatch hook. It lives in
// a _test.go so no production code installs one: the field stays nil there.
// The hook runs in each dispatch path right after the topic-index candidate
// match (shard.match) and before delivery.
func (t *RedisTransport) setAfterMatchHookForTests(h func(shardID int, u *mercure.Update)) {
	t.afterMatchHookForTests.Store(&h)
}

// TestDispatchAdvanceBeforeFanoutNoGap pins that the dispatch cursor advances
// to event E before fan-out. With the listener held after its (empty)
// candidate match for E, a subscriber that joins then must receive E exactly
// once, through history replay.
func TestDispatchAdvanceBeforeFanoutNoGap(t *testing.T) {
	t.Parallel()

	transport, mr := newTestTransport(t)
	tss := testTopicMatcherStore()
	ctx := context.Background()

	const (
		topic  = "https://example.com/dispatch-nogap"
		target = "event-E"
	)

	atBarrier := make(chan struct{})
	release := make(chan struct{})

	var barrierOnce, releaseOnce sync.Once

	// Always release the blocked listener, even if the test fails mid-way — else
	// the hook stays blocked and Close (t.Cleanup) hangs on <-listenerDone.
	releaseHook := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHook()

	transport.setAfterMatchHookForTests(func(_ int, u *mercure.Update) {
		if u.Data != target {
			return
		}

		barrierOnce.Do(func() { close(atBarrier) })
		<-release
	})

	// Publish E. The listener advances the cursor to E, runs the index match
	// (empty, because there are no subscribers yet), then blocks in the hook
	// before delivery.
	require.NoError(t, transport.Dispatch(ctx, &mercure.Update{
		Topics: []string{topic},
		Data:   target,
	}))

	// Nudge miniredis's blocking XREADGROUP until the listener reaches the barrier.
	deadline := time.After(5 * time.Second)

	for reached := false; !reached; {
		select {
		case <-atBarrier:
			reached = true
		case <-deadline:
			t.Fatal("listener never reached the post-match barrier for E")
		default:
			mr.FastForward(60 * time.Millisecond)
			time.Sleep(10 * time.Millisecond)
		}
	}

	// The listener is blocked AFTER advancing the cursor to E and AFTER the empty
	// snapshot. Join now: the subscriber loads cursor=E and must replay E via
	// history (dispatchHistory reads the stream directly, independent of the
	// blocked listener).
	sub := mercure.NewLocalSubscriber(mercure.EarliestLastEventID, testLogger(), tss)
	sub.SetMatchers(topicMatchers([]string{topic}), nil)

	// Run AddSubscriber with a timeout so a lock held across fan-out fails the
	// test instead of hanging it. The deferred releaseHook then unblocks the
	// listener for Close.
	added := make(chan error, 1)
	go func() { added <- transport.AddSubscriber(ctx, sub) }()

	select {
	case err := <-added:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("AddSubscriber blocked — dispatch may be holding t.mu across fan-out")
	}

	select {
	case received := <-sub.Receive():
		assert.Equal(t, target, received.Data,
			"subscriber that joined after the snapshot must replay E (gap-free)")
	case <-time.After(5 * time.Second):
		t.Fatal("GAP: subscriber joined after the cursor advanced to E but never received E")
	}

	// Release the worker. The live fan-out delivers to the empty snapshot, which
	// did not contain this subscriber, so there is no duplicate live delivery.
	releaseHook()

	select {
	case dup := <-sub.Receive():
		t.Fatalf("unexpected second delivery (%q): the joiner was not in E's snapshot, so live must not re-deliver it", dup.Data)
	case <-time.After(300 * time.Millisecond):
		// Exactly once here (replay only): no boundary duplicate in this ordering.
	}
}

// TestCodecConcurrentSetDuringDispatchIsRaceFree pins, under -race, that
// SetCodec may run while the listener (decodeStreamEntry) and Dispatch read the
// codec. The listener starts in NewRedisTransport, before the hub calls
// SetCodec.
func TestCodecConcurrentSetDuringDispatchIsRaceFree(t *testing.T) {
	t.Parallel()

	transport, mr := newTestTransport(t)
	ctx := context.Background()

	const topic = "https://example.com/codec-race"

	// Two distinct codec instances to swap between. Both JSON: the race under
	// test is on the t.codec field (SetCodec Store vs listener Load), which is
	// codec-agnostic. Using gob here would instead trip encoding/gob's own
	// global type-registry race, which is unrelated to this field and would mask
	// the signal. That race is concurrent Encoder first-use against Decoder
	// reads of the registry.
	codecA, err := newCodec("json")
	require.NoError(t, err)

	codecB, err := newCodec("json")
	require.NoError(t, err)

	// Pump miniredis so the listener keeps decoding entries (reading t.codec).
	stop := make(chan struct{})

	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				mr.FastForward(20 * time.Millisecond)
				time.Sleep(time.Millisecond)
			}
		}
	}()

	defer close(stop)

	var wg sync.WaitGroup

	wg.Add(2)

	go func() {
		defer wg.Done()

		for i := range 300 {
			_ = transport.Dispatch(ctx, &mercure.Update{
				Topics: []string{topic},
				Data:   strconv.Itoa(i),
			})
		}
	}()

	go func() {
		defer wg.Done()

		for i := range 300 {
			if i%2 == 0 {
				transport.SetCodec(codecA)
			} else {
				transport.SetCodec(codecB)
			}

			time.Sleep(time.Millisecond)
		}
	}()

	wg.Wait()
}

// TestBackpressureLossCountedWhenRemovedConcurrently pins that a live
// dispatch counts one backpressure loss for a subscriber that fell behind and
// was removed concurrently, after the candidate match. markLost then finds no
// flag. The hook forces that ordering.
func TestBackpressureLossCountedWhenRemovedConcurrently(t *testing.T) {
	t.Parallel()

	transport, mr := newTestTransport(t, WithPrometheusRegisterer(prometheus.NewRegistry()))
	tss := testTopicMatcherStore()
	ctx := context.Background()

	const (
		topic         = "https://example.com/bp"
		sentinelTopic = "https://example.com/bp-sentinel"
		target        = "loss-event"
		sentinel      = "sentinel-event"
	)

	// The lost subscriber falls behind before the dispatch: its out channel
	// overflows outside the transport, so no site has claimed its loss yet. In
	// the hook it is removed (flag deleted). The worker's upcoming Dispatch
	// returns false because the overflow above already disconnected it. The
	// worker then claims the loss and calls markLost without a flag.
	lost := mercure.NewLocalSubscriber("", testLogger(), tss)
	lost.SetMatchers(topicMatchers([]string{topic}), nil)
	require.NoError(t, transport.AddSubscriber(ctx, lost))

	for range cap(lost.Receive()) {
		require.True(t, lost.Dispatch(ctx, &mercure.Update{Topics: []string{topic}}, false))
	}

	require.False(t, lost.Dispatch(ctx, &mercure.Update{Topics: []string{topic}}, false))

	// A second subscriber on a different topic gives an in-order completion
	// signal. The single listener processes entries sequentially, so when this
	// one receives the sentinel, the target's markLost has already run.
	witness := mercure.NewLocalSubscriber("", testLogger(), tss)
	witness.SetMatchers(topicMatchers([]string{sentinelTopic}), nil)
	require.NoError(t, transport.AddSubscriber(ctx, witness))

	var once sync.Once

	transport.setAfterMatchHookForTests(func(_ int, u *mercure.Update) {
		if u.Data != target {
			return
		}

		once.Do(func() {
			_ = transport.RemoveSubscriber(ctx, lost) // deletes the lostFlags entry
		})
	})

	m := transport.metrics.Load()
	require.NotNil(t, m)

	before := counterValueForTest(t, m.lostCounter(lossReasonBackpressure))

	require.NoError(t, transport.Dispatch(ctx, &mercure.Update{
		Topics: []string{topic},
		Data:   target,
	}))
	require.NoError(t, transport.Dispatch(ctx, &mercure.Update{
		Topics: []string{sentinelTopic},
		Data:   sentinel,
	}))

	// Pump until the witness receives the sentinel. The target was processed
	// first, in order, so its fan-out, including markLost, has completed.
	stop := make(chan struct{})

	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				mr.FastForward(20 * time.Millisecond)
				time.Sleep(time.Millisecond)
			}
		}
	}()

	defer close(stop)

	select {
	case u := <-witness.Receive():
		require.Equal(t, sentinel, u.Data)
	case <-time.After(5 * time.Second):
		t.Fatal("witness never received the sentinel — listener did not progress")
	}

	after := counterValueForTest(t, m.lostCounter(lossReasonBackpressure))
	assert.InDelta(t, before+1, after, 0.001,
		"backpressure loss must be counted even though RemoveSubscriber deleted the flag first")
}

// TestBackpressureNotCountedForCloseRacingDispatch pins that an ordinary close
// racing a live dispatch is not a backpressure loss. Hub.shutdown, which ends
// one subscription, disconnects the subscriber and then removes it. A dispatch
// that matched the subscriber before can therefore reach it disconnected,
// before or after the removal. A slow consumer on the same transport is still
// counted, once.
func TestBackpressureNotCountedForCloseRacingDispatch(t *testing.T) {
	t.Parallel()

	for _, shards := range []int{1, 4} {
		for _, removed := range []bool{false, true} {
			t.Run("shards="+strconv.Itoa(shards)+"/removed="+strconv.FormatBool(removed), func(t *testing.T) {
				t.Parallel()

				transport, _ := newTestTransport(t,
					WithPrometheusRegisterer(prometheus.NewRegistry()),
					WithDispatchShards(shards),
				)
				tss := testTopicMatcherStore()
				ctx := context.Background()

				const (
					closeTopic = "https://example.com/close-race"
					slowTopic  = "https://example.com/slow"
				)

				closing := mercure.NewLocalSubscriber("", testLogger(), tss)
				closing.SetMatchers(topicMatchers([]string{closeTopic}), nil)
				require.NoError(t, transport.AddSubscriber(ctx, closing))

				slow := mercure.NewLocalSubscriber("", testLogger(), tss)
				slow.SetMatchers(topicMatchers([]string{slowTopic}), nil)
				require.NoError(t, transport.AddSubscriber(ctx, slow))

				// Each shard's dispatch runs the hook (inline with one shard, in its
				// worker with several). Disconnect closing only in the dispatch for
				// its own shard, after its match. The hook in another shard's
				// dispatch could disconnect closing, or remove it, before its own
				// shard matches it.
				closingShard := &transport.shards[transport.shardFor(closing.ID)]

				var closedAfterMatch atomic.Bool

				transport.setAfterMatchHookForTests(func(shardID int, u *mercure.Update) {
					if u.Data != "close-race" || &transport.shards[shardID] != closingShard {
						return
					}

					closing.Disconnect()
					closedAfterMatch.Store(true)

					if removed {
						assert.NoError(t, transport.RemoveSubscriber(ctx, closing))
					}
				})

				m := transport.metrics.Load()
				require.NotNil(t, m)

				transport.dispatchToSubscribers(ctx, &mercure.Update{Topics: []string{closeTopic}, Data: "close-race"})

				require.True(t, closedAfterMatch.Load(), "the hook disconnected closing after its match")

				assert.Zero(t, counterValueForTest(t, m.lostCounter(lossReasonBackpressure)),
					"a client close racing a dispatch is not a backpressure loss")

				// Fill the slow consumer's out channel, which nothing reads, so the
				// next dispatch overflows it.
				for range cap(slow.Receive()) {
					require.True(t, slow.Dispatch(ctx, &mercure.Update{Topics: []string{slowTopic}}, false))
				}

				transport.dispatchToSubscribers(ctx, &mercure.Update{Topics: []string{slowTopic}, Data: "overflow"})

				assert.InDelta(t, 1, counterValueForTest(t, m.lostCounter(lossReasonBackpressure)), 0,
					"a slow consumer is a backpressure loss")
			})
		}
	}
}
