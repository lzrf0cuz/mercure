// Copyright (c) Kévin Dunglas <kevin@dunglas.dev>, https://mercure.rocks
// Licensed under AGPL-3.0-only with the Mercure Library Exception, see COPYRIGHT.

package mercure

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/errors"
)

func createBoltTransport(t *testing.T, size uint64, cleanupFrequency float64) *BoltTransport {
	t.Helper()

	if cleanupFrequency == 0 {
		cleanupFrequency = BoltDefaultCleanupFrequency
	}

	// t.TempDir, not a name derived from t.Name(): a subtest name contains a "/", which
	// would leave a directory behind in the package directory.
	path := filepath.Join(t.TempDir(), "bolt.db")
	transport, err := NewBoltTransport(NewSubscriberList(0), slog.Default(), path, defaultBoltBucketName, size, cleanupFrequency)
	require.NoError(t, err)

	t.Cleanup(func() {
		require.NoError(t, transport.Close(t.Context()))
	})

	return transport
}

func TestBoltTransportHistory(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	topics := []string{"https://example.com/foo"}
	for i := 1; i <= 10; i++ {
		require.NoError(t, transport.Dispatch(t.Context(), &Update{
			ID:     strconv.Itoa(i),
			Topics: []string{topics[0]},
		}))
	}

	s := NewLocalSubscriber("8", transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers(topics), stringsToExactMatchers(nil))

	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	var count int

	for {
		u := <-s.Receive()
		// the reading loop must read the #9 and #10 messages
		assert.Equal(t, strconv.Itoa(9+count), u.ID)

		count++
		if count == 2 {
			return
		}
	}
}

func TestBoltTransportLogsBogusLastEventID(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	transport := createBoltTransport(t, 0, 0)
	transport.logger = slog.New(mercureHandler{slog.NewJSONHandler(&buf, nil)})

	topics := []string{"https://example.com/foo"}
	s := NewLocalSubscriber("711131", transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers(topics), stringsToExactMatchers(nil))
	ctx := context.WithValue(t.Context(), SubscriberContextKey, &s.Subscriber)

	require.NoError(t, transport.Dispatch(ctx, &Update{Topics: []string{topics[0]}})) // make sure the db is not empty
	require.NoError(t, transport.AddSubscriber(ctx, s))
	assert.Contains(t, buf.String(), `"last_event_id":"711131"`)
}

func TestBoltTopicMatcherHistory(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	ctx := t.Context()

	require.NoError(t, transport.Dispatch(ctx, &Update{Topics: []string{"https://example.com/subscribed"}, ID: "1"}))
	require.NoError(t, transport.Dispatch(ctx, &Update{Topics: []string{"https://example.com/not-subscribed"}, ID: "2"}))
	require.NoError(t, transport.Dispatch(ctx, &Update{Topics: []string{"https://example.com/subscribed-public-only"}, Private: true, ID: "3"}))
	require.NoError(t, transport.Dispatch(ctx, &Update{Topics: []string{"https://example.com/subscribed-public-only"}, ID: "4"}))

	s := NewLocalSubscriber(EarliestLastEventID, transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers([]string{"https://example.com/subscribed", "https://example.com/subscribed-public-only"}), stringsToExactMatchers([]string{"https://example.com/subscribed"}))

	require.NoError(t, transport.AddSubscriber(ctx, s))

	assert.Equal(t, "1", (<-s.Receive()).ID)
	assert.Equal(t, "4", (<-s.Receive()).ID)
}

func TestBoltTransportRetrieveAllHistory(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	ctx := t.Context()

	topics := []string{"https://example.com/foo"}
	for i := 1; i <= 10; i++ {
		require.NoError(t, transport.Dispatch(ctx, &Update{
			ID:     strconv.Itoa(i),
			Topics: []string{topics[0]},
		}))
	}

	s := NewLocalSubscriber(EarliestLastEventID, transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers(topics), stringsToExactMatchers(nil))
	require.NoError(t, transport.AddSubscriber(ctx, s))

	var count int

	for {
		u := <-s.Receive()
		// the reading loop must read all messages
		count++
		assert.Equal(t, strconv.Itoa(count), u.ID)

		if count == 10 {
			break
		}
	}

	assert.Equal(t, 10, count)
}

func TestBoltTransportHistoryAndLive(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := createBoltTransport(t, 0, 0)
		ctx := t.Context()

		topics := []string{"https://example.com/foo"}
		for i := 1; i <= 10; i++ {
			require.NoError(t, transport.Dispatch(ctx, &Update{
				Topics: []string{topics[0]},
				ID:     strconv.Itoa(i),
			}))
		}

		s := NewLocalSubscriber("8", transport.logger, &TopicMatcherStore{})
		s.setMatchers(stringsToExactMatchers(topics), stringsToExactMatchers(nil))
		require.NoError(t, transport.AddSubscriber(ctx, s))

		go func() {
			var count int

			for {
				u := <-s.Receive()

				// the reading loop must read the #9, #10 and #11 messages
				assert.Equal(t, strconv.Itoa(9+count), u.ID)

				count++
				if count == 3 {
					return
				}
			}
		}()

		require.NoError(t, transport.Dispatch(ctx, &Update{
			ID:     "11",
			Topics: []string{topics[0]},
		}))

		synctest.Wait()
	})
}

func TestBoltTransportPurgeHistory(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 5, 1)

	for i := range 12 {
		require.NoError(t, transport.Dispatch(t.Context(), &Update{
			ID:     strconv.Itoa(i),
			Topics: []string{"https://example.com/foo"},
		}))
	}

	require.NoError(t, transport.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("updates"))

		assert.Equal(t, 5, b.Stats().KeyN)

		return nil
	}))
}

func TestBoltTransportPurgeLargeHistory(t *testing.T) {
	t.Parallel()

	const (
		backlog = 50_000
		size    = 100
	)

	transport := createBoltTransport(t, size, 1)

	require.NoError(t, transport.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("updates"))
		if err != nil {
			return err
		}

		b.FillPercent = 1
		value := make([]byte, 400)

		for range backlog {
			seq, err := b.NextSequence()
			if err != nil {
				return err
			}

			key := binary.BigEndian.AppendUint64(nil, seq)
			if err := b.Put(append(key, strconv.FormatUint(seq, 10)...), value); err != nil {
				return err
			}
		}

		return nil
	}))

	require.NoError(t, transport.Dispatch(t.Context(), &Update{
		ID:     "last",
		Topics: []string{"https://example.com/foo"},
	}))

	require.NoError(t, transport.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("updates"))
		assert.Equal(t, size, b.Stats().KeyN)

		k, _ := b.Cursor().First()
		assert.Equal(t, uint64(backlog+1-size+1), binary.BigEndian.Uint64(k[:8]))

		return nil
	}))
}

func TestBoltTransportDoNotDispatchUntilListen(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := createBoltTransport(t, 0, 0)
		assert.Implements(t, (*Transport)(nil), transport)

		s := NewLocalSubscriber("", transport.logger, &TopicMatcherStore{})
		require.NoError(t, transport.AddSubscriber(t.Context(), s))

		go func() {
			for range s.Receive() {
				t.Fail()
			}
		}()

		s.Disconnect()

		synctest.Wait()
	})
}

func TestBoltTransportDispatch(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	assert.Implements(t, (*Transport)(nil), transport)

	ctx := t.Context()

	s := NewLocalSubscriber("", transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers([]string{"https://example.com/foo", "https://example.com/private"}), stringsToExactMatchers([]string{"https://example.com/private"}))

	require.NoError(t, transport.AddSubscriber(ctx, s))

	notSubscribed := &Update{Topics: []string{"not-subscribed"}}
	require.NoError(t, transport.Dispatch(ctx, notSubscribed))

	subscribedNotAuthorized := &Update{Topics: []string{"https://example.com/foo"}, Private: true}
	require.NoError(t, transport.Dispatch(ctx, subscribedNotAuthorized))

	public := &Update{Topics: []string{s.SubscribedMatchers[0].Pattern}}
	require.NoError(t, transport.Dispatch(ctx, public))

	assert.Equal(t, public, <-s.Receive())

	private := &Update{Topics: []string{s.AllowedPrivateMatchers[0].Pattern}, Private: true}
	require.NoError(t, transport.Dispatch(ctx, private))

	assert.Equal(t, private, <-s.Receive())
}

func TestBoltTransportClosed(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	assert.Implements(t, (*Transport)(nil), transport)

	ctx := t.Context()

	s := NewLocalSubscriber("", transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers([]string{"https://example.com/foo"}), stringsToExactMatchers(nil))
	require.NoError(t, transport.AddSubscriber(ctx, s))

	require.NoError(t, transport.Close(ctx))
	require.Error(t, transport.AddSubscriber(ctx, s))

	assert.Equal(t, transport.Dispatch(ctx, &Update{Topics: []string{s.SubscribedMatchers[0].Pattern}}), ErrClosedTransport)

	_, ok := <-s.Receive()
	assert.False(t, ok)
}

func TestBoltCleanDisconnectedSubscribers(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	ctx := t.Context()

	s1 := NewLocalSubscriber("", transport.logger, &TopicMatcherStore{})
	s1.setMatchers(stringsToExactMatchers([]string{"foo"}), stringsToExactMatchers([]string{}))
	require.NoError(t, transport.AddSubscriber(ctx, s1))

	s2 := NewLocalSubscriber("", transport.logger, &TopicMatcherStore{})
	s2.setMatchers(stringsToExactMatchers([]string{"foo"}), stringsToExactMatchers([]string{}))
	require.NoError(t, transport.AddSubscriber(ctx, s2))

	assert.Equal(t, 2, transport.subscribers.Len())

	s1.Disconnect()
	require.NoError(t, transport.RemoveSubscriber(ctx, s1))
	assert.Equal(t, 1, transport.subscribers.Len())

	s2.Disconnect()
	require.NoError(t, transport.RemoveSubscriber(ctx, s2))
	assert.Zero(t, transport.subscribers.Len())
}

func TestBoltGetSubscribers(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	ctx := t.Context()

	s1 := NewLocalSubscriber("", transport.logger, &TopicMatcherStore{})
	require.NoError(t, transport.AddSubscriber(ctx, s1))

	s2 := NewLocalSubscriber("", transport.logger, &TopicMatcherStore{})
	require.NoError(t, transport.AddSubscriber(ctx, s2))

	lastEventID, subscribers, err := transport.GetSubscribers(ctx)
	require.NoError(t, err)

	assert.Equal(t, EarliestLastEventID, lastEventID)
	assert.Len(t, subscribers, 2)
	assert.Contains(t, subscribers, &s1.Subscriber)
	assert.Contains(t, subscribers, &s2.Subscriber)
}

func TestBoltLastEventID(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "bolt.db")
	db, err := bolt.Open(path, 0o600, nil)
	require.NoError(t, err)

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte(defaultBoltBucketName))
		require.NoError(t, err)

		seq, err := bucket.NextSequence()
		require.NoError(t, err)

		prefix := make([]byte, 8)
		binary.BigEndian.PutUint64(prefix, seq)

		// The sequence value is prepended to the update id to create an ordered list
		key := bytes.Join([][]byte{prefix, []byte("foo")}, []byte{})

		// The DB is append-only
		bucket.FillPercent = 1

		return bucket.Put(key, []byte("invalid"))
	}))
	require.NoError(t, db.Close())

	transport, err := NewBoltTransport(NewSubscriberList(0), slog.Default(), path, defaultBoltBucketName, 0, BoltDefaultCleanupFrequency)
	require.NoError(t, err)

	t.Cleanup(func() {
		require.NoError(t, transport.Close(t.Context()))
	})

	lastEventID, _, _ := transport.GetSubscribers(t.Context())
	assert.Equal(t, "foo", lastEventID)
}

// putRawBoltKey writes a key straight into the transport's bucket, bypassing
// the sequence prefix Mercure gives every key it writes.
func putRawBoltKey(t *testing.T, transport *BoltTransport, key string) {
	t.Helper()

	require.NoError(t, transport.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(transport.bucketName)).Put([]byte(key), []byte("{}"))
	}))
}

// A key shorter than the 8-byte sequence prefix comes from a bucket not written
// by Mercure or a corrupted file; the hub must refuse to start, not panic.
func TestBoltTransportShortKeyFailsStartup(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "bolt.db")

	db, err := bolt.Open(path, 0o600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte(defaultBoltBucketName))
		require.NoError(t, err)

		return bucket.Put([]byte("abc"), []byte("{}"))
	}))
	require.NoError(t, db.Close())

	var transport *BoltTransport

	require.NotPanics(t, func() {
		transport, err = NewBoltTransport(NewSubscriberList(0), slog.Default(), path, defaultBoltBucketName, 0, 0)
	})
	require.Error(t, err)
	assert.Nil(t, transport)
	require.ErrorIs(t, err, errForeignBoltKey)
	assert.ErrorContains(t, err, `bucket "`+defaultBoltBucketName+`"`)
}

// A short key sorting before every real one is skipped by the id search.
func TestBoltTransportHistorySkipsShortKey(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	topic := "https://example.com/foo"

	for _, id := range []string{"a", "b", "c"} {
		require.NoError(t, transport.Dispatch(t.Context(), &Update{ID: id, Topics: []string{topic}}))
	}

	putRawBoltKey(t, transport, "\x00")

	s := NewLocalSubscriber("a", transport.logger, &TopicMatcherStore{})
	s.RequestLastEventIDSet = true
	s.SetMatchers([]TopicMatcher{{Type: MatcherTypeExact, Pattern: topic}}, nil)

	require.NotPanics(t, func() {
		require.NoError(t, transport.AddSubscriber(t.Context(), s))
	})
	assert.Equal(t, "a", <-s.responseLastEventID)
	assert.Equal(t, "b", (<-s.Receive()).ID)
	assert.Equal(t, "c", (<-s.Receive()).ID)

	s.Disconnect()
}

// A short key sorting after every real one is met by the replay: it errors.
func TestBoltTransportReplayRejectsShortKey(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	topic := "https://example.com/foo"

	require.NoError(t, transport.Dispatch(t.Context(), &Update{ID: "a", Topics: []string{topic}}))
	putRawBoltKey(t, transport, "\xff")

	s := NewLocalSubscriber(EarliestLastEventID, transport.logger, &TopicMatcherStore{})
	s.RequestLastEventIDSet = true
	s.SetMatchers([]TopicMatcher{{Type: MatcherTypeExact, Pattern: topic}}, nil)

	var err error

	require.NotPanics(t, func() { err = transport.AddSubscriber(t.Context(), s) })
	require.ErrorIs(t, err, errForeignBoltKey)

	s.Disconnect()
}

// The cleanup pass starts from the oldest key, so a short key sorting first is
// met on the next publish past the size limit: it errors.
func TestBoltTransportCleanupRejectsShortKey(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 1, 1)
	topic := "https://example.com/foo"

	require.NoError(t, transport.Dispatch(t.Context(), &Update{ID: "a", Topics: []string{topic}}))
	putRawBoltKey(t, transport, "\x00")

	var err error

	require.NotPanics(t, func() { err = transport.Dispatch(t.Context(), &Update{ID: "b", Topics: []string{topic}}) })
	require.ErrorIs(t, err, errForeignBoltKey)
}

// A short key can also sort between two real ones. The keys of sequences 255
// and 256 differ in their first 7 bytes, so a 7-byte key can sort between
// them. The cleanup pass meets it after collecting an expired key and errors
// before deleting anything, so all three keys remain.
func TestBoltTransportCleanupRejectsShortKeyAfterExpiredKey(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 1, 1)

	want := [][]byte{
		binary.BigEndian.AppendUint64(nil, 255),
		{0, 0, 0, 0, 0, 0, 1}, // short: sorts after sequence 255, before 256
		binary.BigEndian.AppendUint64(nil, 256),
	}

	require.NoError(t, transport.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte(transport.bucketName))
		if err != nil {
			return err
		}

		for _, k := range want {
			if err := bucket.Put(k, []byte("{}")); err != nil {
				return err
			}
		}

		return nil
	}))

	// With size 1, lastID 257 expires every sequence up to 256, so the pass
	// collects 255 and then reaches the short key.
	err := transport.db.Update(func(tx *bolt.Tx) error {
		return transport.cleanup(tx.Bucket([]byte(transport.bucketName)), 257)
	})
	require.ErrorIs(t, err, errForeignBoltKey)

	var got [][]byte

	require.NoError(t, transport.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(transport.bucketName)).ForEach(func(k, _ []byte) error {
			got = append(got, bytes.Clone(k))

			return nil
		})
	}))
	assert.Equal(t, want, got)
}

// cleanup_frequency is documented as the probability of running a cleanup pass
// on each publish, so a higher value must clean more often, not less.
func TestBoltTransportCleanupFrequencyIsAProbability(t *testing.T) {
	t.Parallel()

	const samples = 20000

	for _, tc := range []struct {
		frequency float64
		want      float64
	}{
		{frequency: 0, want: 0},
		{frequency: 0.1, want: 0.1},
		{frequency: 0.3, want: 0.3},
		{frequency: 0.9, want: 0.9},
		{frequency: 1, want: 1},
	} {
		t.Run(strconv.FormatFloat(tc.frequency, 'f', -1, 64), func(t *testing.T) {
			t.Parallel()

			transport := &BoltTransport{size: 5, cleanupFrequency: tc.frequency}

			var runs int

			for range samples {
				// lastID is past the size limit, so only the probability decides.
				if transport.shouldCleanup(100) {
					runs++
				}
			}

			assert.InDelta(t, tc.want, float64(runs)/samples, 0.02)
		})
	}
}

func TestBoltTransportCleanupSkippedWithinSizeLimit(t *testing.T) {
	t.Parallel()

	// Always-on frequency, but the history has not reached the limit yet.
	transport := &BoltTransport{size: 5, cleanupFrequency: 1}
	assert.False(t, transport.shouldCleanup(5))
	assert.True(t, transport.shouldCleanup(6))

	// An unlimited history is never cleaned.
	unlimited := &BoltTransport{size: 0, cleanupFrequency: 1}
	assert.False(t, unlimited.shouldCleanup(1_000_000))
}

// A requested Last-Event-ID that is not in the history means nothing was
// replayed, so there is no "event preceding the first one sent". The response
// cursor must be the reserved "earliest" value rather than the newest id seen
// while searching, which the subscriber never received.
func TestBoltTransportUnknownLastEventIDReportsEarliest(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	for i := range 5 {
		require.NoError(t, transport.Dispatch(t.Context(), &Update{
			ID:     strconv.Itoa(i),
			Topics: []string{"https://example.com/foo"},
		}))
	}

	s := NewLocalSubscriber("does-not-exist", transport.logger, &TopicMatcherStore{})
	s.SetMatchers([]TopicMatcher{{Type: MatcherTypeExact, Pattern: "https://example.com/foo"}}, nil)
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	assert.Equal(t, EarliestLastEventID, <-s.responseLastEventID)

	s.Disconnect()
}

// A known id is echoed back: the subscriber already has it, and it really is
// the event preceding the first one replayed.
func TestBoltTransportKnownLastEventIDIsEchoed(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	for i := range 5 {
		require.NoError(t, transport.Dispatch(t.Context(), &Update{
			ID:     strconv.Itoa(i),
			Topics: []string{"https://example.com/foo"},
		}))
	}

	s := NewLocalSubscriber("2", transport.logger, &TopicMatcherStore{})
	s.SetMatchers([]TopicMatcher{{Type: MatcherTypeExact, Pattern: "https://example.com/foo"}}, nil)
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	assert.Equal(t, "2", <-s.responseLastEventID)

	s.Disconnect()
}

func TestBoltTransportReusedLastEventIDResolvesToEarliest(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	for _, id := range []string{"a", "reused", "b", "reused", "c"} {
		require.NoError(t, transport.Dispatch(t.Context(), &Update{
			ID:     id,
			Topics: []string{"https://example.com/foo"},
		}))
	}

	s := NewLocalSubscriber("reused", transport.logger, &TopicMatcherStore{})
	s.SetMatchers([]TopicMatcher{{Type: MatcherTypeExact, Pattern: "https://example.com/foo"}}, nil)
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	assert.Equal(t, "reused", <-s.responseLastEventID)

	for _, id := range []string{"b", "reused", "c"} {
		assert.Equal(t, id, (<-s.Receive()).ID)
	}

	s.Disconnect()
}

// seedBoltHistory writes n updates in a single transaction: the scan-limit
// bugs need more events than is practical to publish one by one.
func seedBoltHistory(tb testing.TB, transport *BoltTransport, topic string, n int) {
	tb.Helper()

	require.NoError(tb, transport.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte(transport.bucketName))
		if err != nil {
			return err
		}

		for i := 1; i <= n; i++ {
			seq, err := b.NextSequence()
			if err != nil {
				return err
			}

			id := strconv.Itoa(i)

			updateJSON, err := json.Marshal(&Update{ID: id, Topics: []string{topic}})
			if err != nil {
				return err
			}

			key := make([]byte, 8, 8+len(id))
			binary.BigEndian.PutUint64(key, seq)

			if err := b.Put(append(key, id...), updateJSON); err != nil {
				return err
			}

			transport.lastSeq = seq
			transport.lastEventID = id
		}

		return nil
	}))
}

// The search used to walk forwards from the oldest event, so the scan limit cut
// off every id newer than the 10 000th one.
func TestBoltTransportHistoryBeyondScanLimit(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	const n = BoltDefaultSize + 2

	topics := []string{"https://example.com/foo"}
	seedBoltHistory(t, transport, topics[0], n)

	s := NewLocalSubscriber(strconv.Itoa(n-1), transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers(topics), stringsToExactMatchers(nil))
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	// require: nothing is replayed without the cursor, and the read below blocks.
	require.Equal(t, strconv.Itoa(n-1), <-s.responseLastEventID)

	u := <-s.Receive()
	assert.Equal(t, strconv.Itoa(n), u.ID)

	s.Disconnect()
}

// An id older than the scan limit is the denial-of-service case: give up
// instead of walking the whole history.
func TestBoltTransportHistoryGivesUpPastScanLimit(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	const n = BoltDefaultSize + 2

	topics := []string{"https://example.com/foo"}
	seedBoltHistory(t, transport, topics[0], n)

	s := NewLocalSubscriber("1", transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers(topics), stringsToExactMatchers(nil))
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	assert.Equal(t, EarliestLastEventID, <-s.responseLastEventID)

	s.Disconnect()
}

// A configured size is retention the operator pays for: searchable in full.
func TestBoltTransportHistoryScanLimitFollowsSize(t *testing.T) {
	t.Parallel()

	assert.Equal(t, uint64(BoltDefaultSize), (&BoltTransport{size: 0}).historyScanLimit())
	assert.Equal(t, uint64(BoltDefaultSize), (&BoltTransport{size: 10}).historyScanLimit())
	assert.Equal(t, uint64(BoltDefaultSize+1), (&BoltTransport{size: BoltDefaultSize + 1}).historyScanLimit())
}

func TestBoltTransportEarliestBoundedByScanLimit(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	const n = BoltDefaultSize + 2

	topics := []string{"https://example.com/foo"}
	seedBoltHistory(t, transport, topics[0], n)

	s := NewLocalSubscriber(EarliestLastEventID, transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers(topics), stringsToExactMatchers(nil))
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	assert.Equal(t, EarliestLastEventID, <-s.responseLastEventID)
	assert.Equal(t, "3", (<-s.Receive()).ID)

	s.Disconnect()
}

func TestBoltTransportEarliestReportsEarliestWithinScanLimit(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	topics := []string{"https://example.com/foo"}
	seedBoltHistory(t, transport, topics[0], 5)

	s := NewLocalSubscriber(EarliestLastEventID, transport.logger, &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers(topics), stringsToExactMatchers(nil))
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	assert.Equal(t, EarliestLastEventID, <-s.responseLastEventID)
	assert.Equal(t, "1", (<-s.Receive()).ID)

	s.Disconnect()
}

func TestBoltTransportEarliestDoesNotDiscloseOmittedEventID(t *testing.T) {
	t.Parallel()

	for _, private := range []bool{false, true} {
		t.Run(strconv.FormatBool(private), func(t *testing.T) {
			t.Parallel()

			transport := createBoltTransport(t, 0, 0)
			require.NoError(t, transport.Dispatch(t.Context(), &Update{
				ID: "secret-boundary-id", Topics: []string{"https://example.com/secret"}, Private: private,
			}))
			require.NoError(t, transport.db.Update(func(tx *bolt.Tx) error {
				return tx.Bucket([]byte(transport.bucketName)).SetSequence(BoltDefaultSize)
			}))
			require.NoError(t, transport.Dispatch(t.Context(), &Update{
				ID: "visible", Topics: []string{"https://example.com/public"},
			}))

			s := NewLocalSubscriber(EarliestLastEventID, transport.logger, &TopicMatcherStore{})
			s.SetMatchers([]TopicMatcher{{Type: MatcherTypeExact, Pattern: "https://example.com/public"}}, nil)
			require.NoError(t, transport.AddSubscriber(t.Context(), s))

			defer s.Disconnect()

			assert.Equal(t, EarliestLastEventID, <-s.responseLastEventID)
			assert.Equal(t, "visible", (<-s.Receive()).ID)
		})
	}
}

// Updates stored after the subscribe snapshot belong to the live queue.
func TestBoltTransportFindLastEventIDIgnoresUpdatesPastTheBound(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	topics := []string{"https://example.com/foo"}
	seedBoltHistory(t, transport, topics[0], 5)

	require.NoError(t, transport.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(transport.bucketName))

		seq, found := findLastEventID(b, "5", 5, BoltDefaultSize)
		assert.True(t, found)
		assert.Equal(t, uint64(5), seq)

		_, found = findLastEventID(b, "5", 3, BoltDefaultSize)
		assert.False(t, found)

		seq, found = findLastEventID(b, "3", 3, BoltDefaultSize)
		assert.True(t, found)
		assert.Equal(t, uint64(3), seq)

		return nil
	}))
}

func TestBoltTransportFindLastEventIDSnapshotBoundary(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	seedBoltHistory(t, transport, "https://example.com/foo", 5)

	require.NoError(t, transport.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(transport.bucketName))
		key := make([]byte, 0, 9)

		for _, seq := range []uint64{1, 3} {
			key = binary.BigEndian.AppendUint64(key[:0], seq)
			if err := bucket.Delete(append(key, strconv.FormatUint(seq, 10)...)); err != nil {
				return err
			}
		}

		return nil
	}))

	for _, tc := range []struct {
		name      string
		id        string
		toSeq     uint64
		scanLimit uint64
		wantSeq   uint64
	}{
		{name: "zero snapshot", id: "2", toSeq: 0, scanLimit: 1},
		{name: "before oldest", id: "2", toSeq: 1, scanLimit: 1},
		{name: "at snapshot", id: "2", toSeq: 2, scanLimit: 1, wantSeq: 2},
		{name: "deleted snapshot", id: "2", toSeq: 3, scanLimit: 1, wantSeq: 2},
		{name: "after snapshot", id: "4", toSeq: 3, scanLimit: 1},
		{name: "latest", id: "5", toSeq: 5, scanLimit: 1, wantSeq: 5},
		{name: "beyond latest", id: "5", toSeq: 6, scanLimit: 1, wantSeq: 5},
		{name: "maximum snapshot", id: "5", toSeq: ^uint64(0), scanLimit: 1, wantSeq: 5},
		{name: "at scan limit", id: "2", toSeq: 5, scanLimit: 3, wantSeq: 2},
		{name: "past scan limit", id: "2", toSeq: 5, scanLimit: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			require.NoError(t, transport.db.View(func(tx *bolt.Tx) error {
				seq, found := findLastEventID(tx.Bucket([]byte(transport.bucketName)), tc.id, tc.toSeq, tc.scanLimit)
				assert.Equal(t, tc.wantSeq != 0, found)
				assert.Equal(t, tc.wantSeq, seq)

				return nil
			}))
		})
	}
}

func TestBoltTransportFindLastEventIDEmptyBucket(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)
	seedBoltHistory(t, transport, "https://example.com/foo", 0)

	require.NoError(t, transport.db.View(func(tx *bolt.Tx) error {
		_, found := findLastEventID(tx.Bucket([]byte(transport.bucketName)), "missing", 1, 1)
		assert.False(t, found)

		return nil
	}))
}

func BenchmarkBoltTransportFindLastEventIDSnapshot(b *testing.B) {
	for _, n := range []int{10000, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			transport, err := NewBoltTransport(NewSubscriberList(0), slog.Default(), filepath.Join(b.TempDir(), "history.db"), defaultBoltBucketName, 0, 0)
			require.NoError(b, err)

			b.Cleanup(func() {
				require.NoError(b, transport.Close(b.Context()))
			})
			seedBoltHistory(b, transport, "https://example.com/foo", n)

			for _, toSeq := range []uint64{0, 1, uint64(n)} {
				b.Run(strconv.FormatUint(toSeq, 10), func(b *testing.B) {
					require.NoError(b, transport.db.View(func(tx *bolt.Tx) error {
						bucket := tx.Bucket([]byte(transport.bucketName))
						for b.Loop() {
							findLastEventID(bucket, "missing", toSeq, 1)
						}

						return nil
					}))
				})
			}
		})
	}
}

func TestBoltTransportCursorAfterRollback(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 1, 1)
	require.NoError(t, transport.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte(defaultBoltBucketName))
		if err != nil {
			return err
		}

		key := binary.BigEndian.AppendUint64(nil, 1)
		// A nested bucket makes cleanup fail after the new event has been written.
		if _, err := bucket.CreateBucket(key); err != nil {
			return err
		}

		return bucket.SetSequence(1)
	}))
	transport.lastSeq = 1
	transport.lastEventID = "previous"

	require.ErrorIs(t, transport.persist("next", []byte(`{}`)), errors.ErrIncompatibleValue)
	assert.Equal(t, uint64(1), transport.lastSeq)
	assert.Equal(t, "previous", transport.lastEventID)
}

func TestBoltTransportHistoryAfterRestart(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "bolt.db")
	topic := "https://example.com/foo"

	transport, err := NewBoltTransport(NewSubscriberList(0), slog.Default(), path, defaultBoltBucketName, 0, 0)
	require.NoError(t, err)

	for _, id := range []string{"a", "b", "c"} {
		require.NoError(t, transport.Dispatch(t.Context(), &Update{ID: id, Topics: []string{topic}}))
	}

	require.NoError(t, transport.Close(t.Context()))

	transport, err = NewBoltTransport(NewSubscriberList(0), slog.Default(), path, defaultBoltBucketName, 0, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, transport.Close(context.Background())) })

	for lastEventID, want := range map[string][]string{"a": {"b", "c"}, EarliestLastEventID: {"a", "b", "c"}} {
		s := NewLocalSubscriber(lastEventID, transport.logger, &TopicMatcherStore{})
		s.RequestLastEventIDSet = true
		s.SetMatchers([]TopicMatcher{{Type: MatcherTypeExact, Pattern: topic}}, nil)
		require.NoError(t, transport.AddSubscriber(t.Context(), s))
		assert.Equal(t, lastEventID, <-s.responseLastEventID)

		for _, id := range want {
			assert.Equal(t, id, (<-s.Receive()).ID)
		}

		s.Disconnect()
	}
}

func TestBoltTransportCleanupRemovesEveryExpiredEntry(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 5, 1)
	require.NoError(t, transport.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.CreateBucketIfNotExists([]byte(defaultBoltBucketName))
		if err != nil {
			return err
		}

		for seq := uint64(1); seq <= 5000; seq++ {
			if err := bucket.Put(binary.BigEndian.AppendUint64(nil, seq), []byte(`{}`)); err != nil {
				return err
			}
		}

		return transport.cleanup(bucket, 5000)
	}))

	var survivors []uint64

	require.NoError(t, transport.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(defaultBoltBucketName)).ForEach(func(k, _ []byte) error {
			survivors = append(survivors, binary.BigEndian.Uint64(k))

			return nil
		})
	}))
	assert.Equal(t, []uint64{4996, 4997, 4998, 4999, 5000}, survivors)
}

// Each replayed update is tested against every URL Pattern of the subscriber.
func TestBoltTransportReplayBoundedByURLPatterns(t *testing.T) {
	t.Parallel()

	transport := createBoltTransport(t, 0, 0)

	const patterns = 1000

	window := maxReplayURLPatternTests / patterns
	seedBoltHistory(t, transport, "https://example.com/foo", window+10)

	matchers := make([]TopicMatcher, patterns)
	matchers[0] = urlPatternMatcher("https://example.com/foo")

	for i := 1; i < patterns; i++ {
		matchers[i] = urlPatternMatcher("https://example.com/bar/" + strconv.Itoa(i))
	}

	tms, err := NewTopicMatcherStore(DefaultTopicMatcherStoreCacheSize)
	require.NoError(t, err)

	s := NewLocalSubscriber(EarliestLastEventID, transport.logger, tms)
	s.setMatchers(matchers, nil)
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	assert.Equal(t, EarliestLastEventID, <-s.responseLastEventID)
	assert.Equal(t, "11", (<-s.Receive()).ID)

	s.Disconnect()

	// A Last-Event-ID before the window is not searched.
	s = NewLocalSubscriber("5", transport.logger, tms)
	s.setMatchers(matchers, nil)
	require.NoError(t, transport.AddSubscriber(t.Context(), s))

	assert.Equal(t, EarliestLastEventID, <-s.responseLastEventID)

	s.Disconnect()
}

func TestBoltTransportReplayLimitIgnoresExactMatchers(t *testing.T) {
	t.Parallel()

	transport := &BoltTransport{}

	s := NewLocalSubscriber(EarliestLastEventID, slog.Default(), &TopicMatcherStore{})
	s.setMatchers(stringsToExactMatchers([]string{"https://example.com/a", "https://example.com/b"}), []TopicMatcher{urlPatternMatcher("*")})
	assert.Equal(t, uint64(BoltDefaultSize), transport.replayLimit(s))

	s.setMatchers([]TopicMatcher{urlPatternMatcher("https://example.com/:id")}, nil)
	assert.Equal(t, uint64(BoltDefaultSize), transport.replayLimit(s))

	matchers := make([]TopicMatcher, 100)
	for i := range matchers {
		matchers[i] = urlPatternMatcher("https://example.com/" + strconv.Itoa(i) + "/:id")
	}

	s.setMatchers(matchers, nil)
	assert.Equal(t, uint64(maxReplayURLPatternTests/100), transport.replayLimit(s))
}

// Close closes the database under a Dispatch or a history replay that passed
// the closed check: bbolt's database-not-open error must then satisfy
// errors.Is(err, ErrClosedTransport), or the hub logs a shutdown as a failure.
// The database is closed directly, leaving the transport's closed check open,
// to reach the paths after it.
func TestBoltTransportDatabaseClosedUnderCallIsClosedTransport(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		call func(ctx context.Context, transport *BoltTransport) error
	}{
		{"Dispatch", func(ctx context.Context, transport *BoltTransport) error {
			return transport.Dispatch(ctx, &Update{Topics: []string{"https://example.com/foo"}})
		}},
		{"AddSubscriber history replay", func(ctx context.Context, transport *BoltTransport) error {
			s := NewLocalSubscriber(EarliestLastEventID, transport.logger, &TopicMatcherStore{})

			return transport.AddSubscriber(ctx, s)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			transport, err := NewBoltTransport(NewSubscriberList(0), slog.Default(), filepath.Join(t.TempDir(), "bolt.db"), defaultBoltBucketName, 0, 0)
			require.NoError(t, err)

			require.NoError(t, transport.db.Close())

			err = tc.call(t.Context(), transport)
			require.ErrorIs(t, err, ErrClosedTransport)
			require.ErrorIs(t, err, errors.ErrDatabaseNotOpen, "the cause stays reachable")
		})
	}
}

// A subscriber added while Close runs must end up rejected or disconnected,
// never registered on a closed transport. The adders race Close because
// BoltTransport.Close closes t.closed before taking the lock, so the
// interleaving can't be forced through the lock.
func TestTransportAddSubscriberRacingClose(t *testing.T) {
	t.Parallel()

	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("needs GOMAXPROCS >= 2")
	}

	for _, tc := range []struct {
		name         string
		newTransport func(t *testing.T, sl *SubscriberList) Transport
	}{
		{"Local", func(_ *testing.T, sl *SubscriberList) Transport {
			return NewLocalTransport(sl)
		}},
		{"Bolt", func(t *testing.T, sl *SubscriberList) Transport {
			t.Helper()

			transport, err := NewBoltTransport(sl, slog.Default(), filepath.Join(t.TempDir(), "bolt.db"), defaultBoltBucketName, 0, 0)
			require.NoError(t, err)

			return transport
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			testAddSubscriberRacingClose(t, tc.newTransport)
		})
	}
}

func testAddSubscriberRacingClose(t *testing.T, newTransport func(t *testing.T, sl *SubscriberList) Transport) {
	t.Helper()

	const (
		iterations = 100
		adders     = 8
	)

	ctx := t.Context()

	for i := range iterations {
		sl := NewSubscriberList(0)
		transport := newTransport(t, sl)

		var (
			wg       sync.WaitGroup
			mu       sync.Mutex
			accepted []*LocalSubscriber
			added    atomic.Int64
			// Adders only return on error: fail now instead of at the test timeout.
			exited = make(chan error, adders)
		)

		for range adders {
			wg.Go(func() {
				for {
					s := NewLocalSubscriber("", slog.Default(), &TopicMatcherStore{})
					if err := transport.AddSubscriber(ctx, s); err != nil {
						assert.ErrorIs(t, err, ErrClosedTransport)
						assert.False(t, subscriberListed(sl, s), "a rejected subscriber must not stay registered")

						exited <- err

						return
					}

					mu.Lock()

					accepted = append(accepted, s)

					mu.Unlock()
					added.Add(1)

					// Let Close run between adds when adders outnumber Ps.
					runtime.Gosched()
				}
			})
		}

		for added.Load() < adders {
			select {
			case err := <-exited:
				// Stop the remaining adders before failing.
				_ = transport.Close(ctx)

				wg.Wait()
				t.Fatalf("iteration %d: AddSubscriber failed before Close: %v", i, err)
			default:
				runtime.Gosched()
			}
		}

		require.NoError(t, transport.Close(ctx))
		wg.Wait()

		for _, s := range accepted {
			require.NotZero(t, s.disconnected.Load(), "iteration %d: subscriber added after Close must be disconnected", i)
		}
	}
}
