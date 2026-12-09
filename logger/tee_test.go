// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build unit
// +build unit

package logger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	types "github.com/docker/docker/api/types/backend"
	dockerlogger "github.com/docker/docker/daemon/logger"
	"github.com/stretchr/testify/require"
)

const teeTestTimeout = 5 * time.Second

// teeRecorder records the messages it gets. As a main stream it can overwrite and pool
// each message after Log, like the Docker drivers do. As a second output it can block
// in Log until released.
type teeRecorder struct {
	mu       sync.Mutex
	msgs     []*dockerlogger.Message
	lines    []string
	closed   bool
	closeErr error

	// reuse overwrites the message and returns it to the pool after Log.
	reuse bool
	// release, if set, blocks Log until it is closed.
	release chan struct{}
	// blockClose, if set, blocks Close until it is closed.
	blockClose chan struct{}
	// logErr is returned by Log.
	logErr error
}

func (r *teeRecorder) Log(msg *dockerlogger.Message) error {
	if r.release != nil {
		<-r.release
	}
	r.mu.Lock()
	r.lines = append(r.lines, string(msg.Line))
	if !r.reuse {
		r.msgs = append(r.msgs, msg)
	}
	r.mu.Unlock()
	if r.reuse {
		for i := range msg.Line {
			msg.Line[i] = 'X'
		}
		msg.Source = "overwritten"
		if msg.PLogMetaData != nil {
			msg.PLogMetaData.ID = "overwritten"
		}
		for i := range msg.Attrs {
			msg.Attrs[i].Value = "overwritten"
		}
		dockerlogger.PutMessage(msg)
	}
	return r.logErr
}

func (r *teeRecorder) Close() error {
	if r.blockClose != nil {
		<-r.blockClose
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	return r.closeErr
}

func (r *teeRecorder) getLines() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.lines)
}

func (r *teeRecorder) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

// newTestTee creates a tee whose second output is output.
func newTestTee(output TeeOutput, maxBufferBytes int, statsFile string) *Tee {
	return NewTee(TeeConfig{
		NewOutput:      func() (TeeOutput, error) { return output, nil },
		MaxBufferBytes: maxBufferBytes,
		StatsFile:      statsFile,
	})
}

func teeTestLines(n int) []string {
	lines := make([]string, n)
	for i := range lines {
		lines[i] = fmt.Sprintf("line %05d", i)
	}
	return lines
}

func logLines(t *testing.T, c Client, lines []string) {
	t.Helper()
	for _, line := range lines {
		msg := newMessage([]byte(line), sourceSTDOUT, dummyTime)
		require.NoError(t, c.Log(msg))
	}
}

// TestTeeSendsEveryLineToBothOutputs tests that both outputs get every line in order.
func TestTeeSendsEveryLineToBothOutputs(t *testing.T) {
	main := &teeRecorder{reuse: true}
	second := &teeRecorder{}
	tee := newTestTee(second, 1024*1024, "")
	lines := teeTestLines(1000)

	logLines(t, tee.wrap(main), lines)
	stats := tee.Close(teeTestTimeout)

	require.Equal(t, lines, main.getLines())
	require.Equal(t, lines, second.getLines())
	require.True(t, second.isClosed())
	require.Equal(t, TeeStats{Received: 1000, Queued: 1000, Delivered: 1000}, stats)
}

// TestTeeKeepsMainResult tests that the main result is returned unchanged and that
// errors of the second output are counted, not returned.
func TestTeeKeepsMainResult(t *testing.T) {
	mainErr := errors.New("main failed")
	main := &teeRecorder{logErr: mainErr}
	second := &teeRecorder{logErr: errors.New("second failed"), closeErr: errors.New("close failed")}
	tee := newTestTee(second, 1024*1024, "")
	c := tee.wrap(main)

	for i := 0; i < 3; i++ {
		require.ErrorIs(t, c.Log(newMessage([]byte("line"), sourceSTDOUT, dummyTime)), mainErr)
	}
	stats := tee.Close(teeTestTimeout)

	require.Equal(t, TeeStats{Received: 3, Queued: 3, SecondaryErrors: 4}, stats)
}

// TestTeeBlockedOutputDoesNotSlowMain tests that a second output blocked in Log does
// not slow down the main output.
func TestTeeBlockedOutputDoesNotSlowMain(t *testing.T) {
	main := &teeRecorder{reuse: true}
	second := &teeRecorder{release: make(chan struct{})}
	t.Cleanup(func() { close(second.release) })
	tee := newTestTee(second, 64*1024, "")
	lines := teeTestLines(20000)

	start := time.Now()
	logLines(t, tee.wrap(main), lines)
	elapsed := time.Since(start)

	require.Less(t, elapsed, 2*time.Second)
	require.Equal(t, lines, main.getLines())
	stats := tee.Close(10 * time.Millisecond)
	require.Equal(t, uint64(20000), stats.Received)
	require.Equal(t, uint64(20000), stats.Queued+stats.Dropped)
	require.NotZero(t, stats.Dropped)
	require.True(t, stats.TimedOut)
}

// TestTeeFullQueueDropsCopies tests that copies are dropped and counted when the queue
// is full, and that the queued copies are delivered in order.
func TestTeeFullQueueDropsCopies(t *testing.T) {
	const capacity = 10
	lines := teeTestLines(25)
	main := &teeRecorder{}
	second := &teeRecorder{release: make(chan struct{})}
	// All test lines have the same length, so the queue holds exactly capacity copies.
	tee := newTestTee(second, capacity*(len(lines[0])+teeMsgOverheadBytes), "")

	logLines(t, tee.wrap(main), lines)
	require.Equal(t, lines, main.getLines())
	require.Equal(t, uint64(capacity), tee.queued.Load())
	require.Equal(t, uint64(len(lines)-capacity), tee.dropped.Load())

	close(second.release)
	stats := tee.Close(teeTestTimeout)
	require.Equal(t, lines[:capacity], second.getLines())
	require.Equal(t, TeeStats{Received: 25, Queued: capacity, Dropped: 15, Delivered: capacity}, stats)
}

// TestTeeCopyIsNotChangedByPoolReuse tests that a main stream which overwrites and pools
// the message after Log does not change the copy.
func TestTeeCopyIsNotChangedByPoolReuse(t *testing.T) {
	main := &teeRecorder{reuse: true}
	second := &teeRecorder{release: make(chan struct{})}
	tee := newTestTee(second, 1024*1024, "")
	c := tee.wrap(main)

	for i := 0; i < 100; i++ {
		msg := newMessage([]byte(fmt.Sprintf("line %d", i)), sourceSTDERR, dummyTime)
		msg.PLogMetaData = &types.PartialLogMetaData{ID: "id", Ordinal: i + 1}
		msg.Attrs = []types.LogAttr{{Key: "k", Value: "v"}}
		require.NoError(t, c.Log(msg))
	}
	// The second output reads the copies only after the main stream reused all messages.
	close(second.release)
	tee.Close(teeTestTimeout)

	require.Len(t, second.msgs, 100)
	for i, msg := range second.msgs {
		require.Equal(t, fmt.Sprintf("line %d", i), string(msg.Line))
		require.Equal(t, sourceSTDERR, msg.Source)
		require.Equal(t, "id", msg.PLogMetaData.ID)
		require.Equal(t, []types.LogAttr{{Key: "k", Value: "v"}}, msg.Attrs)
	}
}

// TestTeeCopiesPartialMetadata tests that every field, partial metadata included, is
// copied into new memory.
func TestTeeCopiesPartialMetadata(t *testing.T) {
	main := &teeRecorder{}
	second := &teeRecorder{}
	tee := newTestTee(second, 1024*1024, "")
	msg := &dockerlogger.Message{
		Line:         []byte("partial line"),
		Source:       sourceSTDOUT,
		Timestamp:    dummyTime,
		Attrs:        []types.LogAttr{{Key: "k", Value: "v"}},
		PLogMetaData: &types.PartialLogMetaData{ID: "partial-id", Ordinal: 3, Last: true},
	}

	require.NoError(t, tee.wrap(main).Log(msg))
	tee.Close(teeTestTimeout)

	require.Len(t, second.msgs, 1)
	cp := second.msgs[0]
	require.Equal(t, msg.Line, cp.Line)
	require.Equal(t, msg.Source, cp.Source)
	require.Equal(t, msg.Timestamp, cp.Timestamp)
	require.Equal(t, msg.Attrs, cp.Attrs)
	require.Equal(t, *msg.PLogMetaData, *cp.PLogMetaData)
	require.NotSame(t, msg.PLogMetaData, cp.PLogMetaData)
	require.NotSame(t, &msg.Line[0], &cp.Line[0])
	require.NotSame(t, &msg.Attrs[0], &cp.Attrs[0])
}

// TestTeeCloseFlushesQueue tests that Close delivers the queued copies, closes the
// second output and writes the stats file.
func TestTeeCloseFlushesQueue(t *testing.T) {
	second := &teeRecorder{release: make(chan struct{})}
	statsFile := filepath.Join(t.TempDir(), "tee-stats.json")
	tee := newTestTee(second, 1024*1024, statsFile)
	lines := teeTestLines(500)
	logLines(t, tee.wrap(&teeRecorder{}), lines)
	require.Empty(t, second.getLines())

	time.AfterFunc(100*time.Millisecond, func() { close(second.release) })
	stats := tee.Close(teeTestTimeout)

	require.Equal(t, lines, second.getLines())
	require.True(t, second.isClosed())
	want := TeeStats{Received: 500, Queued: 500, Delivered: 500}
	require.Equal(t, want, stats)
	data, err := os.ReadFile(statsFile)
	require.NoError(t, err)
	var got TeeStats
	require.NoError(t, json.Unmarshal(data, &got))
	require.Equal(t, want, got)
}

// TestTeeCloseDeadline tests that a second output which never returns is cut off by
// the deadline, in Log and in Close.
func TestTeeCloseDeadline(t *testing.T) {
	t.Run("Log never returns", func(t *testing.T) {
		second := &teeRecorder{release: make(chan struct{})}
		t.Cleanup(func() { close(second.release) })
		tee := newTestTee(second, 1024*1024, "")
		logLines(t, tee.wrap(&teeRecorder{}), teeTestLines(10))

		start := time.Now()
		stats := tee.Close(200 * time.Millisecond)
		require.Less(t, time.Since(start), 2*time.Second)
		require.True(t, stats.TimedOut)
		require.Equal(t, uint64(10), stats.Unflushed)
		require.False(t, second.isClosed())
	})
	t.Run("Close never returns", func(t *testing.T) {
		second := &teeRecorder{blockClose: make(chan struct{})}
		t.Cleanup(func() { close(second.blockClose) })
		tee := newTestTee(second, 1024*1024, "")
		logLines(t, tee.wrap(&teeRecorder{}), teeTestLines(10))

		start := time.Now()
		stats := tee.Close(200 * time.Millisecond)
		require.Less(t, time.Since(start), 2*time.Second)
		require.True(t, stats.TimedOut)
		require.Equal(t, TeeStats{Received: 10, Queued: 10, Delivered: 10, TimedOut: true}, stats)
	})
}

// TestTeeLogAfterClose tests that the main stream still gets lines after the tee is closed.
func TestTeeLogAfterClose(t *testing.T) {
	main := &teeRecorder{}
	second := &teeRecorder{}
	tee := newTestTee(second, 1024*1024, "")
	c := tee.wrap(main)
	tee.Close(teeTestTimeout)

	require.NoError(t, c.Log(newMessage([]byte("late"), sourceSTDOUT, dummyTime)))
	require.Equal(t, []string{"late"}, main.getLines())
	require.Empty(t, second.getLines())
}

// TestTeeFlushAfterStart tests the end of a container in both modes: when Start has
// returned, every line is in the tee, so Close delivers all of them.
func TestTeeFlushAfterStart(t *testing.T) {
	lines := teeTestLines(2000)
	input := strings.Join(lines, "\n") + "\n"
	cleanupTime := time.Duration(0)

	for _, mode := range []string{"blocking", NonBlockingMode} {
		t.Run(mode, func(t *testing.T) {
			main := &teeRecorder{reuse: true}
			second := &teeRecorder{}
			tee := newTestTee(second, 1024*1024, "")
			// WithTee comes first to show that the option order does not matter.
			l, err := NewLogger(
				WithTee(tee),
				WithStdout(strings.NewReader(input)),
				WithStderr(strings.NewReader("")),
				WithInfo(NewInfo(testContainerID, testContainerName)),
				WithStream(main),
			)
			require.NoError(t, err)
			if mode == NonBlockingMode {
				l = NewBufferedLogger(l, DefaultBufSizeInBytes, 1024*1024, testContainerID)
			}

			require.NoError(t, l.Start(context.Background(), &cleanupTime, func() error { return nil }))
			stats := tee.Close(teeTestTimeout)

			require.Equal(t, lines, main.getLines())
			require.Equal(t, lines, second.getLines())
			require.True(t, second.isClosed())
			require.Equal(t, TeeStats{Received: 2000, Queued: 2000, Delivered: 2000}, stats)
		})
	}
}

// TestTeeCreatesOutputLazily tests that the second output is created in the tee
// goroutine at the first copy, not by NewTee.
func TestTeeCreatesOutputLazily(t *testing.T) {
	var calls atomic.Int32
	second := &teeRecorder{}
	tee := NewTee(TeeConfig{
		NewOutput: func() (TeeOutput, error) {
			calls.Add(1)
			return second, nil
		},
		MaxBufferBytes: 1024 * 1024,
	})
	time.Sleep(50 * time.Millisecond)
	require.Zero(t, calls.Load())

	logLines(t, tee.wrap(&teeRecorder{}), teeTestLines(3))
	require.Eventually(t, func() bool { return len(second.getLines()) == 3 }, teeTestTimeout, time.Millisecond)
	tee.Close(teeTestTimeout)
	require.Equal(t, int32(1), calls.Load())
}

// TestTeeRetriesCreate tests that a failed create is retried with backoff, and that the
// copies queued meanwhile are delivered once the output exists.
func TestTeeRetriesCreate(t *testing.T) {
	var calls atomic.Int32
	second := &teeRecorder{}
	tee := NewTee(TeeConfig{
		NewOutput: func() (TeeOutput, error) {
			if calls.Add(1) <= 2 {
				return nil, errors.New("agent not up yet")
			}
			return second, nil
		},
		MaxBufferBytes: 1024 * 1024,
		RetryMin:       10 * time.Millisecond,
		RetryMax:       20 * time.Millisecond,
	})
	main := &teeRecorder{}
	lines := teeTestLines(5)

	start := time.Now()
	logLines(t, tee.wrap(main), lines)
	require.Less(t, time.Since(start), time.Second)
	require.Equal(t, lines, main.getLines())
	require.Eventually(t, func() bool { return len(second.getLines()) == 5 }, teeTestTimeout, time.Millisecond)

	stats := tee.Close(teeTestTimeout)
	require.Equal(t, lines, second.getLines())
	require.Equal(t, TeeStats{Received: 5, Queued: 5, Delivered: 5, CreateFailures: 2}, stats)
}

// TestTeeOutputNeverCreated tests a dead agent: the copies fill the queue, then are
// dropped and counted, and Close returns without an output.
func TestTeeOutputNeverCreated(t *testing.T) {
	lines := teeTestLines(25)
	tee := NewTee(TeeConfig{
		NewOutput:      func() (TeeOutput, error) { return nil, errors.New("connection refused") },
		MaxBufferBytes: 10 * (len(lines[0]) + teeMsgOverheadBytes),
		RetryMin:       time.Hour,
	})
	main := &teeRecorder{}

	logLines(t, tee.wrap(main), lines)
	require.Eventually(t, func() bool { return tee.createFailures.Load() == 1 }, teeTestTimeout, time.Millisecond)
	stats := tee.Close(teeTestTimeout)

	require.Equal(t, lines, main.getLines())
	// One attempt at the first copy, one last attempt at Close.
	require.Equal(t, TeeStats{Received: 25, Queued: 10, Dropped: 15, Unflushed: 10, CreateFailures: 2}, stats)
}

// teeReporter is a second output with its own counters.
type teeReporter struct {
	*teeRecorder
}

func (teeReporter) SecondaryStats() TeeSecondaryStats {
	return TeeSecondaryStats{Received: 3, Exported: 2, Dropped: 1, FailedBatches: 1, Truncated: 1}
}

// TestTeeSecondaryStats tests that the counters of the second output are merged into the
// stats file, and that an async output counts posted, not delivered, copies.
func TestTeeSecondaryStats(t *testing.T) {
	statsFile := filepath.Join(t.TempDir(), "tee-stats.json")
	second := teeReporter{&teeRecorder{}}
	tee := NewTee(TeeConfig{
		NewOutput:      func() (TeeOutput, error) { return second, nil },
		Async:          true,
		MaxBufferBytes: 1024 * 1024,
		StatsFile:      statsFile,
	})
	logLines(t, tee.wrap(&teeRecorder{}), teeTestLines(3))
	tee.Close(teeTestTimeout)

	data, err := os.ReadFile(statsFile)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))
	require.Equal(t, float64(3), got["posted"])
	require.Equal(t, float64(0), got["delivered"])
	require.Equal(t, map[string]any{
		"Received": float64(3), "Exported": float64(2), "Dropped": float64(1),
		"FailedBatches": float64(1), "Truncated": float64(1),
	}, got["secondary"])
}

// TestTeeCloseTimeout tests the exit budget: containerd kills the logger 12s after
// SIGTERM, the drivers sleep the cleanup time and 1s, and non-blocking mode 1s more.
func TestTeeCloseTimeout(t *testing.T) {
	d := func(v time.Duration) *time.Duration { return &v }
	for _, tc := range []struct {
		cleanup     *time.Duration
		nonBlocking bool
		want        time.Duration
	}{
		{nil, false, 5 * time.Second},
		{d(0), false, 5 * time.Second},
		{d(2 * time.Second), false, 2 * time.Second},
		{d(5 * time.Second), false, 5 * time.Second},
		{d(5 * time.Second), true, 4 * time.Second},
		{d(6 * time.Second), true, 3 * time.Second},
		{d(8 * time.Second), false, 2 * time.Second},
		{d(10 * time.Second), true, 500 * time.Millisecond},
		{d(12 * time.Second), false, 500 * time.Millisecond},
	} {
		require.Equal(t, tc.want, TeeCloseTimeout(tc.cleanup, tc.nonBlocking), "cleanup %v, non-blocking %v", tc.cleanup, tc.nonBlocking)
	}
}

// teePanicker panics in Log or Close.
type teePanicker struct {
	logPanics, closePanics bool
	closed                 atomic.Bool
}

func (p *teePanicker) Log(*dockerlogger.Message) error {
	if p.logPanics {
		panic("log panic")
	}
	return nil
}

func (p *teePanicker) Close() error {
	p.closed.Store(true)
	if p.closePanics {
		panic("close panic")
	}
	return nil
}

// TestTeePanickingOutput tests that a panic of the second output disables the tee
// instead of crashing the logger, and that the main stream still gets every line.
func TestTeePanickingOutput(t *testing.T) {
	t.Run("Log panics", func(t *testing.T) {
		second := &teePanicker{logPanics: true}
		tee := NewTee(TeeConfig{NewOutput: func() (TeeOutput, error) { return second, nil }, MaxBufferBytes: 1024 * 1024})
		main := &teeRecorder{}
		c := tee.wrap(main)
		require.NoError(t, c.Log(newMessage([]byte("first"), sourceSTDOUT, dummyTime)))
		require.Eventually(t, tee.disabled.Load, teeTestTimeout, time.Millisecond)

		logLines(t, c, teeTestLines(5))
		stats := tee.Close(teeTestTimeout)
		require.Len(t, main.getLines(), 6)
		require.False(t, second.closed.Load())
		require.Equal(t, TeeStats{Received: 6, Queued: 1, Dropped: 5, SecondaryErrors: 1, Disabled: true}, stats)
	})
	t.Run("NewOutput panics", func(t *testing.T) {
		tee := NewTee(TeeConfig{NewOutput: func() (TeeOutput, error) { panic("create panic") }, MaxBufferBytes: 1024 * 1024})
		logLines(t, tee.wrap(&teeRecorder{}), teeTestLines(2))
		stats := tee.Close(teeTestTimeout)
		require.True(t, stats.Disabled)
		require.False(t, stats.TimedOut)
	})
	t.Run("Close panics", func(t *testing.T) {
		second := &teePanicker{closePanics: true}
		tee := NewTee(TeeConfig{NewOutput: func() (TeeOutput, error) { return second, nil }, MaxBufferBytes: 1024 * 1024})
		logLines(t, tee.wrap(&teeRecorder{}), teeTestLines(2))
		stats := tee.Close(teeTestTimeout)
		require.True(t, second.closed.Load())
		require.Equal(t, TeeStats{Received: 2, Queued: 2, Delivered: 2, SecondaryErrors: 1}, stats)
	})
}
