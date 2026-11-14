package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	DefaultMaxPendingWrites       = 4096
	DefaultMaxPendingBytes  int64 = 64 << 20
)

// ErrWriteOverload is a transient local admission refusal, distinct from disk
// capacity and ownership. A refused call never enters the commit queue.
var ErrWriteOverload = errors.New("durable write admission overloaded")

type WriteAdmissionError struct {
	Pending, MaxPending int
	Bytes, MaxBytes     int64
}

func (e *WriteAdmissionError) Error() string {
	return fmt.Sprintf("%v: pending=%d/%d bytes=%d/%d", ErrWriteOverload, e.Pending, e.MaxPending, e.Bytes, e.MaxBytes)
}
func (e *WriteAdmissionError) Is(target error) bool { return target == ErrWriteOverload }

type diskWrite struct {
	apply func(*bolt.Tx) error
	done  chan error
	bytes int64
}

// diskBatch keeps one group commit in flight per store. While it waits for
// Bolt's writer or fsync, arrivals accumulate for the next commit instead of
// forming many timer-triggered batches that each wait for the same writer.
// Callbacks must reset their outputs on replay, just as with Bolt.Batch.
type diskBatch struct {
	update  func(func(*bolt.Tx) error) error
	size    int
	delay   time.Duration
	mu      sync.Mutex
	pending []diskWrite
	// Admission includes the group already waiting for Bolt/fsync, not just
	// the next batch. BatchSize is a scheduling bound, not a backlog bound.
	admitted      int
	admittedBytes int64
	maxPending    int
	maxBytes      int64
	running       bool
	closed        bool
	idle          chan struct{}
}

func newDiskBatch(update func(func(*bolt.Tx) error) error, size int, delay time.Duration) *diskBatch {
	return newDiskBatchWithLimits(update, size, delay, DefaultMaxPendingWrites, DefaultMaxPendingBytes)
}

func newDiskBatchWithLimits(update func(func(*bolt.Tx) error) error, size int, delay time.Duration, pending int, bytes int64) *diskBatch {
	if pending <= 0 {
		pending = DefaultMaxPendingWrites
	}
	if bytes <= 0 {
		bytes = DefaultMaxPendingBytes
	}
	idle := make(chan struct{})
	close(idle)
	return &diskBatch{update: update, size: max(size, 1), delay: max(delay, 0), idle: idle, maxPending: pending, maxBytes: bytes}
}

func (b *diskBatch) apply(fn func(*bolt.Tx) error) error {
	return b.submit(context.Background(), 1, fn)
}

// Context bounds admission only. Once accepted, cancellation cannot claim that
// a durable commit was rolled back: the caller waits for its actual outcome.
func (b *diskBatch) submit(ctx context.Context, bytes int64, fn func(*bolt.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	call := diskWrite{apply: fn, done: make(chan error, 1), bytes: max(bytes, 1)}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return bolt.ErrDatabaseNotOpen
	}
	if err := ctx.Err(); err != nil {
		b.mu.Unlock()
		return err
	}
	if b.admitted >= b.maxPending || call.bytes > b.maxBytes-b.admittedBytes {
		err := &WriteAdmissionError{Pending: b.admitted, MaxPending: b.maxPending, Bytes: b.admittedBytes, MaxBytes: b.maxBytes}
		b.mu.Unlock()
		return err
	}
	b.admitted++
	b.admittedBytes += call.bytes
	b.pending = append(b.pending, call)
	if !b.running {
		b.running = true
		b.idle = make(chan struct{})
		go b.run()
	}
	b.mu.Unlock()
	return <-call.done
}

func (b *diskBatch) run() {
	for {
		b.mu.Lock()
		if len(b.pending) == 0 {
			b.running = false
			close(b.idle)
			b.mu.Unlock()
			return
		}
		// A full backlog can go straight to disk. A partial group gets one
		// short collection window, including callers waking from the last ACK.
		if len(b.pending) < b.size {
			b.mu.Unlock()
			time.Sleep(b.delay)
			b.mu.Lock()
		}
		n := min(len(b.pending), b.size)
		calls := append([]diskWrite(nil), b.pending[:n]...)
		clear(b.pending[:n])
		b.pending = b.pending[n:]
		b.mu.Unlock()
		b.commit(calls)
	}
}

func (b *diskBatch) commit(calls []diskWrite) {
	var retry []diskWrite
	for len(calls) > 0 {
		failed := -1
		err := b.update(func(tx *bolt.Tx) error {
			for i, call := range calls {
				if err := call.apply(tx); err != nil {
					failed = i
					return err
				}
			}
			return nil
		})
		if failed >= 0 {
			// Rollback is complete. Remove the failing callback, retry its
			// siblings as a group, then run this callback in isolation.
			retry = append(retry, calls[failed])
			calls = append(calls[:failed], calls[failed+1:]...)
			continue
		}
		for _, call := range calls {
			b.complete(call, err)
		}
		break
	}
	for _, call := range retry {
		b.complete(call, b.update(call.apply))
	}
}

func (b *diskBatch) complete(call diskWrite, err error) {
	b.mu.Lock()
	b.admitted--
	b.admittedBytes -= call.bytes
	b.mu.Unlock()
	call.done <- err
}

// close rejects new submissions and drains accepted writes before DB.Close.
func (b *diskBatch) close() {
	b.mu.Lock()
	b.closed = true
	idle := b.idle
	b.mu.Unlock()
	<-idle
}
