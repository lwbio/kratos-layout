package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

// NewReader adapts pull-based chunks to a reader without buffering the stream.
// It receives the first chunk before returning, surfacing initial errors.
// It owns cancel and calls it on EOF, receive failure or Close. recv must observe
// ctx so Close can interrupt a blocked Read. Errors from recv are preserved.
func NewReader(ctx context.Context, cancel context.CancelFunc, recv func() ([]byte, error)) (io.ReadCloser, error) {
	reader := &chunkReader{ctx: ctx, cancel: cancel, recv: recv}
	if err := reader.receive(); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return reader, nil
}

// SendChunks reads incrementally and gives send ownership of each chunk.
// It does not close src. A blocking src must implement its own cancellation.
func SendChunks(ctx context.Context, src io.Reader, size int, send func([]byte) error) error {
	if size <= 0 || src == nil || send == nil {
		return fmt.Errorf("invalid chunk sender arguments")
	}
	buffer := make([]byte, size)
	emptyReads := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := src.Read(buffer)
		if n < 0 || n > len(buffer) {
			return fmt.Errorf("reader returned an invalid byte count")
		}
		if n > 0 {
			emptyReads = 0
			// gRPC tracing may retain the message after Send returns.
			chunk := bytes.Clone(buffer[:n])
			if err := send(chunk); err != nil {
				return err
			}
		} else {
			emptyReads++
			if emptyReads >= 100 && readErr == nil {
				return io.ErrNoProgress
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return nil
			}
			return readErr // Preserve local input errors; these are not upstream status text.
		}
	}
}

// Pull-based reads retain at most one chunk; Close can interrupt a blocked Read.
type chunkReader struct {
	ctx      context.Context
	cancel   context.CancelFunc
	recv     func() ([]byte, error)
	mu       sync.Mutex
	closed   atomic.Bool
	chunk    []byte
	terminal error
}

func (r *chunkReader) receive() error {
	chunk, err := r.recv()
	if err != nil {
		r.terminal = err
		r.cancel()
		return err
	}
	r.chunk = chunk
	return nil
}

func (r *chunkReader) Read(dst []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	if len(dst) == 0 {
		return 0, nil
	}
	for len(r.chunk) == 0 {
		if r.terminal != nil {
			return 0, r.terminal
		}
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
		if err := r.receive(); err != nil {
			return 0, err
		}
	}
	if err := r.ctx.Err(); err != nil && r.terminal == nil {
		return 0, err
	}
	n := copy(dst, r.chunk)
	r.chunk = r.chunk[n:]
	return n, nil
}

func (r *chunkReader) Close() error {
	if r.closed.CompareAndSwap(false, true) {
		r.cancel()
	}
	return nil
}
