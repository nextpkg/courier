package nats

import (
	"context"
	"testing"
	"time"

	sdk "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

func TestValidToken(t *testing.T) {
	require.True(t, validToken("0123456789abcdef"))
	require.True(t, validToken("req-1_a"))

	for _, bad := range []string{"", "a.b", "a*b", "a>b", "a b", "a\tb", "a\nb"} {
		require.False(t, validToken(bad), "token %q should be rejected", bad)
	}
}

func TestSubscriptionCloseWaitsForDoneEvenWhenDrainFails(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &subscription{
		sub:     &sdk.Subscription{}, // nil conn -> Drain() returns ErrBadSubscription
		service: true,
		cancel:  cancel,
		done:    make(chan struct{}),
	}

	released := make(chan struct{})
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(released)
		close(s.done)
	}()

	err := s.Close(context.Background())
	require.ErrorIs(t, err, sdk.ErrBadSubscription)
	select {
	case <-released:
	default:
		t.Fatal("subscription.Close returned before <-s.done completed")
	}
	require.Error(t, ctx.Err())
}

func TestTransportCloseWaitsForAllSubscriptionsWithoutDrainError(t *testing.T) {
	tr := &Transport{
		subs:    map[*subscription]bool{},
		pending: map[string]*request{},
	}

	mkSub := func(delay time.Duration) (*subscription, chan struct{}) {
		_, cancel := context.WithCancel(context.Background())
		s := &subscription{
			t:       tr,
			sub:     &sdk.Subscription{},
			service: true,
			cancel:  cancel,
			done:    make(chan struct{}),
		}
		finished := make(chan struct{})
		go func() {
			time.Sleep(delay)
			close(finished)
			close(s.done)
		}()
		tr.subs[s] = true
		return s, finished
	}

	_, fin1 := mkSub(30 * time.Millisecond)
	_, fin2 := mkSub(60 * time.Millisecond)

	err := tr.Close(context.Background())
	require.NoError(t, err, "Transport.Close must not fail with ErrBadSubscription after stop()")

	select {
	case <-fin1:
	default:
		t.Fatal("sub 1 was not awaited")
	}
	select {
	case <-fin2:
	default:
		t.Fatal("sub 2 was not awaited")
	}
}
