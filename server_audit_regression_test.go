package courier

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"
)

type stubProcessor struct{}

func (stubProcessor) Process(context.Context, thrift.TProtocol, thrift.TProtocol) (bool, thrift.TException) {
	return true, nil
}
func (stubProcessor) ProcessorMap() map[string]thrift.TProcessorFunction {
	return map[string]thrift.TProcessorFunction{"ping": nil}
}
func (stubProcessor) AddToProcessorMap(string, thrift.TProcessorFunction) {}

func TestEnvelopeHandlerDistinguishesServerCancelFromDeadline(t *testing.T) {
	srv, err := NewServer(&failSecondListenTransport{}, ServerOptions{MaxFrameBytes: 64 * 1024})
	require.NoError(t, err)
	h := srv.envelopeHandler("svc", stubProcessor{})

	// 1. Server context canceled while request deadline is in the future -> returns context.Canceled, NOT "deadline" frame.
	canceledParent, cancel := context.WithCancel(context.Background())
	cancel()

	out, err := h(canceledParent, Envelope{
		Version:  1,
		Kind:     "request",
		ID:       "req-1",
		Session:  "sess-1",
		Service:  "svc",
		Method:   "ping",
		Reply:    Route{Topic: "reply", Partition: -1},
		Deadline: time.Now().Add(time.Minute).UnixNano(),
	}, 64)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, out)

	// 2. Request deadline expired while server is alive -> returns "deadline" RPCError frame.
	out, err = h(context.Background(), Envelope{
		Version:  1,
		Kind:     "request",
		ID:       "req-2",
		Session:  "sess-1",
		Service:  "svc",
		Method:   "ping",
		Reply:    Route{Topic: "reply", Partition: -1},
		Deadline: time.Now().Add(-time.Second).UnixNano(),
	}, 64)
	require.NoError(t, err)
	resp, decErr := DecodeEnvelope(out, 64*1024)
	require.NoError(t, decErr)
	require.NotNil(t, resp.Error)
	require.Equal(t, "deadline", resp.Error.Code)
}

type countingSub struct {
	closes atomic.Int32
}

func (c *countingSub) Route() Route                { return Route{} }
func (c *countingSub) Done() <-chan struct{}       { ch := make(chan struct{}); close(ch); return ch }
func (c *countingSub) Close(context.Context) error { c.closes.Add(1); return nil }

type failSecondListenTransport struct {
	calls atomic.Int32
	sub   *countingSub
}

func (f *failSecondListenTransport) OpenInbox(context.Context, string, func([]byte)) (Inbox, error) {
	return nil, errors.New("unused")
}
func (f *failSecondListenTransport) Send(context.Context, string, Route, []byte) error {
	return errors.New("unused")
}
func (f *failSecondListenTransport) Listen(context.Context, string, Handler) (Subscription, error) {
	if f.calls.Add(1) == 1 {
		return f.sub, nil
	}
	return nil, errors.New("second listen failed")
}
func (f *failSecondListenTransport) Close(context.Context) error { return nil }

func TestServerStartRollbackClearsSubsNoDoubleClose(t *testing.T) {
	sub := &countingSub{}
	tr := &failSecondListenTransport{sub: sub}
	srv, err := NewServer(tr, ServerOptions{})
	require.NoError(t, err)
	require.NoError(t, srv.Register("svc1", stubProcessor{}))
	require.NoError(t, srv.Register("svc2", stubProcessor{}))

	err = srv.Start(context.Background())
	require.Error(t, err)
	require.Equal(t, int32(1), sub.closes.Load())

	// Calling Close after failed Start must not double-close already-rolled-back subscriptions.
	require.NoError(t, srv.Close(context.Background()))
	require.Equal(t, int32(1), sub.closes.Load())
}

func TestBinaryProtocolClampsMaxLimitAboveInt32(t *testing.T) {
	b, _ := binaryProtocol(nil, math.MaxInt)
	defer releaseBinaryProtocol(b)
	require.Equal(t, int32(math.MaxInt32), b.config.MaxMessageSize)
	require.Equal(t, int32(math.MaxInt32), b.config.MaxFrameSize)
}
