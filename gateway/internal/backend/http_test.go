// Package backend — tests for HTTPBackend.
package backend

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chasedputnam/go-kiro-gateway/gateway/internal/streaming"
)

// ---------------------------------------------------------------------------
// Mock KiroClient
// ---------------------------------------------------------------------------

type mockKiroClient struct {
	resp *http.Response
	err  error
}

func (m *mockKiroClient) RequestWithRetry(_ context.Context, _, _ string, _ any, _ bool) (*http.Response, error) {
	return m.resp, m.err
}

// ---------------------------------------------------------------------------
// HTTPBackend tests
// ---------------------------------------------------------------------------

func TestHTTPBackend_Complete_ReturnsErrorOnClientFailure(t *testing.T) {
	b := NewHTTPBackend(&mockKiroClient{err: fmt.Errorf("connection refused")})
	_, err := b.Complete(context.Background(), &Request{KiroURL: "http://x"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestHTTPBackend_Complete_ReturnsErrorOnNon200(t *testing.T) {
	body := io.NopCloser(bytes.NewBufferString(`{"error":"bad"}`))
	b := NewHTTPBackend(&mockKiroClient{
		resp: &http.Response{StatusCode: http.StatusBadGateway, Body: body},
	})
	_, err := b.Complete(context.Background(), &Request{KiroURL: "http://x"})
	if err == nil {
		t.Fatal("expected error for non-200 response, got nil")
	}
}

func TestHTTPBackend_Complete_ChannelClosedOnEmptyStream(t *testing.T) {
	// An empty body will produce no events; channel should close cleanly.
	body := io.NopCloser(bytes.NewBufferString(""))
	b := NewHTTPBackend(&mockKiroClient{
		resp: &http.Response{StatusCode: http.StatusOK, Body: body},
	})

	opts := streaming.StreamOptions{}
	ch, err := b.Complete(context.Background(), &Request{
		KiroURL:    "http://x",
		StreamOpts: opts,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Drain the channel and verify it closes.
	for range ch {
	}
}

func TestHTTPBackend_Close_IsNoOp(t *testing.T) {
	b := NewHTTPBackend(&mockKiroClient{})
	if err := b.Close(); err != nil {
		t.Errorf("Close() returned error: %v", err)
	}
}

type trackingReadCloser struct {
	r      io.Reader
	closed atomic.Bool
	done   chan struct{}
}

func (t *trackingReadCloser) Read(p []byte) (int, error) {
	return t.r.Read(p)
}

func (t *trackingReadCloser) Close() error {
	if t.closed.CompareAndSwap(false, true) {
		close(t.done)
	}
	return nil
}

func TestHTTPBackend_Complete_CancelUnblocksBackpressureAndClosesBody(t *testing.T) {
	// Produce far more than the 64-event buffer in both ParseKiroStream and wrapped.
	var raw bytes.Buffer
	for i := 0; i < 300; i++ {
		raw.WriteString(`{"content":"x"}`)
		raw.WriteString(`{"content":"y"}`)
	}
	body := &trackingReadCloser{
		r:    bytes.NewReader(raw.Bytes()),
		done: make(chan struct{}),
	}
	b := NewHTTPBackend(&mockKiroClient{
		resp: &http.Response{StatusCode: http.StatusOK, Body: body},
	})

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := b.Complete(ctx, &Request{
		KiroURL:    "http://x",
		StreamOpts: streaming.StreamOptions{},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Wait until wrapped buffer fills up, never reading from ch.
	deadline := time.Now().Add(2 * time.Second)
	for len(ch) < cap(ch) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(ch) < cap(ch) {
		t.Fatalf("expected wrapped buffer to fill (cap=%d), got len=%d", cap(ch), len(ch))
	}

	cancel()

	select {
	case <-body.done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for resp.Body.Close() after context cancellation")
	}

	// wrapped channel should also close promptly.
	drainDeadline := time.After(2 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-drainDeadline:
			t.Fatal("timed out waiting for wrapped channel to close after context cancellation")
		}
	}
}
