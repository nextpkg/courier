package memory

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nextpkg/courier"
)

func TestCanceledListenerNacksInsteadOfDroppingSharedPipeRequests(t *testing.T) {
	bus, err := New(Options{HandlerWorkers: 1, QueueSize: 64, MaxFrameBytes: 64 * 1024})
	require.NoError(t, err)
	defer func() { _ = bus.Close(context.Background()) }()

	var handled atomic.Int32
	handler := func(ctx context.Context, data []byte) ([]byte, error) {
		handled.Add(1)
		return data, nil
	}

	sub1, err := bus.Listen(context.Background(), "svc", handler)
	require.NoError(t, err)
	sub2, err := bus.Listen(context.Background(), "svc", handler)
	require.NoError(t, err)
	defer func() { _ = sub2.Close(context.Background()) }()

	inbox, err := bus.OpenInbox(context.Background(), "sess", func([]byte) {})
	require.NoError(t, err)
	defer func() { _ = inbox.Close(context.Background()) }()

	const total = 20
	for i := 0; i < total; i++ {
		if i == 5 {
			go func() { _ = sub1.Close(context.Background()) }()
		}
		frame, err := courier.EncodeEnvelope(courier.Envelope{
			Version:  1,
			Kind:     "request",
			ID:       "req-" + string(rune('a'+i)),
			Session:  "sess",
			Service:  "svc",
			Method:   "ping",
			Reply:    inbox.Route(),
			Deadline: time.Now().Add(5 * time.Second).UnixNano(),
		}, 64*1024)
		require.NoError(t, err)
		require.NoError(t, bus.Send(context.Background(), "svc", inbox.Route(), frame))
	}

	require.Eventually(t, func() bool {
		return handled.Load() == total
	}, 3*time.Second, 10*time.Millisecond, "expected all %d requests to be handled by remaining listener", total)
}
