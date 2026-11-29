package kafka

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nextpkg/courier"
	"github.com/nextpkg/courier/transport/kafka/internal/wire"
)

func TestRPCPeerForwardHonorsOperationTimeout(t *testing.T) {
	// Blackhole TCP listener: accepts connections but never reads or writes.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	accepted := make(chan net.Conn, 1)
	go func() {
		c, e := ln.Accept()
		if e == nil {
			accepted <- c
		}
	}()
	defer func() {
		select {
		case c := <-accepted:
			_ = c.Close()
		default:
		}
	}()

	tr := &Transport{
		opts: Options{
			Workers:          2,
			MaxFrameBytes:    64 * 1024,
			OperationTimeout: 150 * time.Millisecond,
		},
	}
	router := &replyRouter{
		t:    tr,
		opts: ReplyRouterOptions{BatchSize: 1},
	}
	peer := newRPCPeer(router, ln)
	defer peer.close()

	// Parent context has a long deadline (30s) like MaxReplyAge; OperationTimeout (150ms) must fire first.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	routeBytes, err := wire.EncodeRoute(wire.Route{
		Endpoint: ln.Addr().String(),
		Instance: "inst-1",
		Session:  "sess-1",
		ID:       "req-1",
		Topic:    "reply-topic",
		Expires:  time.Now().Add(30 * time.Second).UnixNano(),
	})
	require.NoError(t, err)

	start := time.Now()
	_, err = peer.forward(ctx, ln.Addr().String(), "Forward", routeBytes, []byte("payload"), 64*1024)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Less(t, elapsed, 2*time.Second, "OperationTimeout was wiped by Thrift socket")
}

type failingListener struct {
	err error
}

func (f failingListener) Accept() (net.Conn, error) { return nil, f.err }
func (f failingListener) Close() error              { return nil }
func (f failingListener) Addr() net.Addr            { return &net.TCPAddr{} }

func TestRPCPeerServePropagatesUnexpectedAcceptError(t *testing.T) {
	want := errors.New("too many open files")
	peer := newRPCPeer(&replyRouter{}, failingListener{err: want})

	// When not closed, Accept error must be returned rather than swallowed as nil.
	err := peer.serve(failingListener{err: want})
	require.ErrorIs(t, err, want)

	// When closed, Accept error returns nil cleanly.
	peer.close()
	err = peer.serve(failingListener{err: want})
	require.NoError(t, err)
}

func TestListenTopicExitsPromptlyOnTransportClose(t *testing.T) {
	life, cancel := context.WithCancel(context.Background())
	tr := &Transport{
		opts: Options{
			StartupTimeout:   15 * time.Second,
			OperationTimeout: time.Second,
		},
		ctx:    life,
		cancel: cancel,
		subs:   map[*subscription]bool{},
		topics: map[string]metadata{
			"req-topic": {partitions: []int32{0}, expires: time.Now().Add(time.Minute)},
		},
		done: make(chan struct{}),
	}

	// Cancel transport context shortly after listenTopic begins.
	go func() {
		time.Sleep(50 * time.Millisecond)
		tr.mu.Lock()
		tr.closed = true
		tr.mu.Unlock()
		cancel()
	}()

	start := time.Now()
	_, err := tr.listenTopic(context.Background(), "req-topic", map[string]courier.Handler{})
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Less(t, elapsed, 2*time.Second, "listenTopic stalled for StartupTimeout after Transport close")
}
