package redis

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Both tests fail on main (b4ca7a0f): a concurrency quota has one TTL for all
// of its slots, and only a granted acquire or a release refreshes it.

// Two requests hold both slots and run on. Nothing refreshes the TTL while
// every other acquire is refused.
func TestQuotaStoreEverySlotBusyForLongerThanTheWindow(t *testing.T) {
	const (
		key    = "quota:userid:user1"
		limit  = 2
		window = 10 * time.Second
	)
	store, s := newQuotaStore(t, window)
	running := 0
	acquire := func(at int) {
		_, ok, err := store.AcquireSlot(context.Background(), key, limit)
		require.NoError(t, err)
		if ok {
			running++ // no request finishes in this test
		}
		counter, err := s.Get(key)
		require.NoError(t, err)
		t.Logf("%2ds  admitted=%-5v  counter=%s  requests running=%d", at, ok, counter, running)
	}
	acquire(0)
	acquire(0)
	for at := 4; at <= 28; at += 4 {
		s.FastForward(4 * time.Second)
		acquire(at)
	}
	require.Equal(t, limit, running, "requests running at once")
}

// One replica dies with a slot. The other one sends a short request every 5 s,
// and each of them refreshes the TTL for the dead replica's slot as well.
func TestQuotaStoreKilledReplicaKeepsItsSlot(t *testing.T) {
	const (
		key    = "quota:userid:user1"
		limit  = 2
		window = 10 * time.Second
	)
	killed, s := newQuotaStore(t, window)
	survivor := NewQuotaStore(killed.rdb, window)
	ctx := context.Background()

	_, ok, err := killed.AcquireSlot(ctx, key, limit)
	require.NoError(t, err)
	require.True(t, ok)
	for range 12 {
		s.FastForward(5 * time.Second)
		release, ok, err := survivor.AcquireSlot(ctx, key, limit)
		require.NoError(t, err)
		require.True(t, ok)
		release()
	}

	usable := 0
	for range limit {
		_, ok, err := survivor.AcquireSlot(ctx, key, limit)
		require.NoError(t, err)
		if ok {
			usable++
		}
	}
	require.Equal(t, limit, usable, "slots the survivor can use a minute after the kill")
}
