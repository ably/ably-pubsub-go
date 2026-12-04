package utstest

import (
	"context"
	"sync"
)

// Stream is an append-only sequence that readers consume through independent
// cursors. Appending never blocks and never drops.
//
// The mocks record traffic in streams rather than buffered channels, because a
// channel is wrong for this in three ways:
//
//   - It drops, or blocks the SDK, once full. Losing a protocol message would
//     fail a test for reasons that have nothing to do with the SDK.
//   - It is unicast, so two readers take items from each other, and a test
//     cannot both drive the mock and assert over the same traffic.
//   - It keeps items that arrive while nobody is reading only up to its buffer
//     size. This is why uts/realtime/unit/helpers/mock_websocket.md warns that
//     the wait for the next connection attempt must be set up before
//     responding to the current one. A cursor holds a position, so an item
//     appended while the test is busy is still there when it next reads.
//
// The cost is that a cursor nobody advances keeps every item after it in
// memory. Tests are short, so that is the right trade.
type Stream[T any] struct {
	head *node[T]

	mtx  sync.Mutex
	tail *node[T]
}

// node is one link in a Stream. notify is closed once next is set, so a reader
// that has seen notify closed can read next without a lock.
type node[T any] struct {
	value  T
	notify chan struct{}
	next   *node[T]
}

// NewStream returns an empty Stream.
func NewStream[T any]() *Stream[T] {
	// The head is a sentinel with no value. The first Append becomes head.next.
	head := &node[T]{notify: make(chan struct{})}
	return &Stream[T]{head: head, tail: head}
}

// Append adds v to the end of the stream. It never blocks.
func (s *Stream[T]) Append(v T) {
	next := &node[T]{value: v, notify: make(chan struct{})}

	s.mtx.Lock()
	defer s.mtx.Unlock()

	prev := s.tail
	s.tail = next
	prev.next = next
	close(prev.notify)
}

// Cursor returns a cursor at the current end of the stream, which yields only
// items appended from now on.
func (s *Stream[T]) Cursor() *Cursor[T] {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return &Cursor[T]{at: s.tail}
}

// Replay returns a cursor at the start of the stream, which yields every item
// ever appended.
func (s *Stream[T]) Replay() *Cursor[T] {
	return &Cursor[T]{at: s.head}
}

// All returns every item appended so far, in order.
func (s *Stream[T]) All() []T {
	var out []T
	cursor := s.Replay()
	for {
		v, ok := cursor.TryNext()
		if !ok {
			return out
		}
		out = append(out, v)
	}
}

// Len reports how many items have been appended so far.
func (s *Stream[T]) Len() int {
	return len(s.All())
}

// Cursor is a read position in a Stream. A Cursor is not safe for concurrent
// use, but any number of cursors may read the same Stream concurrently.
type Cursor[T any] struct {
	at *node[T]
}

// Next returns the next item, blocking until one is appended. what describes
// the item for the error returned if ctx ends first. If ctx carries no
// deadline, DefaultWaitTimeout applies.
func (c *Cursor[T]) Next(ctx context.Context, what string) (T, error) {
	ctx, cancel := WithDefaultTimeout(ctx)
	defer cancel()

	select {
	case <-c.at.notify:
		c.at = c.at.next
		return c.at.value, nil
	case <-ctx.Done():
		var zero T
		return zero, WaitError(ctx, what)
	}
}

// NextMatching returns the next item for which match returns true, skipping
// the others. Skipped items are still visible to other cursors.
func (c *Cursor[T]) NextMatching(ctx context.Context, what string, match func(T) bool) (T, error) {
	ctx, cancel := WithDefaultTimeout(ctx)
	defer cancel()

	for {
		v, err := c.Next(ctx, what)
		if err != nil {
			return v, err
		}
		if match(v) {
			return v, nil
		}
	}
}

// TryNext returns the next item if one has already been appended, without
// blocking.
func (c *Cursor[T]) TryNext() (T, bool) {
	select {
	case <-c.at.notify:
		c.at = c.at.next
		return c.at.value, true
	default:
		var zero T
		return zero, false
	}
}
