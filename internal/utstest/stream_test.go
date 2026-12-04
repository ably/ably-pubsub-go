//go:build !integration
// +build !integration

package utstest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStream_CursorSeesOnlyFutureItems(t *testing.T) {
	s := NewStream[int]()
	s.Append(1)

	cursor := s.Cursor()
	s.Append(2)

	got, err := cursor.Next(context.Background(), "an item")
	require.NoError(t, err)
	assert.Equal(t, 2, got)
}

func TestStream_ReplaySeesEverything(t *testing.T) {
	s := NewStream[int]()
	s.Append(1)
	s.Append(2)

	cursor := s.Replay()
	for _, want := range []int{1, 2} {
		got, err := cursor.Next(context.Background(), "an item")
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}

// The property a buffered channel cannot provide: items appended while the
// reader is busy are still there when it comes back. This is what removes the
// sequential-await race the UTS mock spec warns about.
func TestStream_ItemsArrivingWhileNotReadingAreNotLost(t *testing.T) {
	s := NewStream[int]()
	cursor := s.Cursor()

	for i := 1; i <= 100; i++ {
		s.Append(i)
	}

	for want := 1; want <= 100; want++ {
		got, err := cursor.Next(context.Background(), "an item")
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

// Multicast: every cursor sees the full sequence, unlike a channel where
// readers steal from each other.
func TestStream_CursorsAreIndependent(t *testing.T) {
	s := NewStream[int]()
	first, second := s.Cursor(), s.Cursor()

	s.Append(7)

	a, err := first.Next(context.Background(), "an item")
	require.NoError(t, err)
	b, err := second.Next(context.Background(), "an item")
	require.NoError(t, err)

	assert.Equal(t, 7, a)
	assert.Equal(t, 7, b)
}

func TestStream_NextBlocksUntilAppend(t *testing.T) {
	s := NewStream[string]()
	cursor := s.Cursor()

	done := make(chan string, 1)
	go func() {
		v, err := cursor.Next(context.Background(), "an item")
		if err != nil {
			t.Error(err)
			return
		}
		done <- v
	}()

	select {
	case <-done:
		t.Fatal("Next returned before anything was appended")
	case <-time.After(20 * time.Millisecond):
	}

	s.Append("hello")

	select {
	case got := <-done:
		assert.Equal(t, "hello", got)
	case <-time.After(time.Second):
		t.Fatal("Next did not return after append")
	}
}

func TestStream_NextTimesOut(t *testing.T) {
	s := NewStream[int]()
	cursor := s.Cursor()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := cursor.Next(ctx, "an item")
	assert.ErrorIs(t, err, ErrWaitTimeout)
	assert.Contains(t, err.Error(), "an item")
}

func TestStream_NextMatchingSkipsNonMatches(t *testing.T) {
	s := NewStream[int]()
	cursor := s.Cursor()

	for _, v := range []int{1, 2, 3, 4} {
		s.Append(v)
	}

	got, err := cursor.NextMatching(context.Background(), "an even item", func(v int) bool { return v%2 == 0 })
	require.NoError(t, err)
	assert.Equal(t, 2, got)

	got, err = cursor.NextMatching(context.Background(), "an even item", func(v int) bool { return v%2 == 0 })
	require.NoError(t, err)
	assert.Equal(t, 4, got)
}

func TestStream_AllAndLen(t *testing.T) {
	s := NewStream[int]()
	assert.Empty(t, s.All())
	assert.Equal(t, 0, s.Len())

	s.Append(1)
	s.Append(2)
	s.Append(3)

	assert.Equal(t, []int{1, 2, 3}, s.All())
	assert.Equal(t, 3, s.Len())
}

func TestStream_TryNext(t *testing.T) {
	s := NewStream[int]()
	cursor := s.Cursor()

	_, ok := cursor.TryNext()
	assert.False(t, ok)

	s.Append(42)

	v, ok := cursor.TryNext()
	require.True(t, ok)
	assert.Equal(t, 42, v)

	_, ok = cursor.TryNext()
	assert.False(t, ok)
}

func TestStream_ConcurrentUse(t *testing.T) {
	const (
		writers = 8
		perW    = 50
		total   = writers * perW
	)

	s := NewStream[int]()
	cursors := []*Cursor[int]{s.Cursor(), s.Cursor(), s.Cursor()}

	var readers sync.WaitGroup
	for _, cursor := range cursors {
		readers.Add(1)
		go func(cursor *Cursor[int]) {
			defer readers.Done()
			for i := 0; i < total; i++ {
				if _, err := cursor.Next(context.Background(), "an item"); err != nil {
					t.Error(err)
					return
				}
			}
		}(cursor)
	}

	var writersWG sync.WaitGroup
	for w := 0; w < writers; w++ {
		writersWG.Add(1)
		go func() {
			defer writersWG.Done()
			for i := 0; i < perW; i++ {
				s.Append(i)
			}
		}()
	}

	writersWG.Wait()
	readers.Wait()

	// Every reader saw every item, and the snapshot agrees.
	assert.Len(t, s.All(), total)
}
