// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/shim-loggers-for-containerd/debug"

	dockerlogger "github.com/docker/docker/daemon/logger"
)

const (
	// teeMsgOverheadBytes, about the size of a Message, is counted for each queued copy on
	// top of its line, so that empty lines also fill the queue.
	teeMsgOverheadBytes = 128

	// DefaultTeeCloseTimeout is the close timeout of the tee when no cleanup time is set.
	DefaultTeeCloseTimeout = 5 * time.Second
	// teeExitBudget is the time the logger has after its pipes close: containerd kills the
	// logger 12s after SIGTERM (binaryIOProcTermTimeout in the shim's process/io.go), every
	// driver sleeps 1s after Start ("Logging finished"), and 1s is kept as a margin.
	teeExitBudget = 10 * time.Second
	// teeNonBlockingDelay is the 1s sleep of each pipe reader in non-blocking mode before
	// the ring buffer closes.
	teeNonBlockingDelay = time.Second
	teeMinCloseTimeout  = 500 * time.Millisecond

	defaultTeeRetryMin = time.Second
	defaultTeeRetryMax = 10 * time.Second
)

// TeeOutput is the second output of a tee, for example a fluentd or an OTLP client.
type TeeOutput interface {
	Log(*dockerlogger.Message) error
	Close() error
}

// TeeSecondaryStats are the counters of a second output that keeps its own, such as the
// OTLP client. The keys are the same as in the otlp stats file.
type TeeSecondaryStats struct {
	Received      uint64
	Exported      uint64
	Dropped       uint64
	FailedBatches uint64
	Truncated     uint64
}

// TeeStatsReporter is implemented by a second output that keeps its own counters.
type TeeStatsReporter interface {
	SecondaryStats() TeeSecondaryStats
}

// TeeConfig configures a tee.
type TeeConfig struct {
	// NewOutput creates the second output. The tee calls it in its own goroutine when the
	// first copy arrives, and again with backoff after a failure.
	NewOutput func() (TeeOutput, error)
	// Async is true when the output buffers copies, so that a nil error from Log does
	// not mean the copy was delivered.
	Async bool
	// MaxBufferBytes bounds the queue of copies.
	MaxBufferBytes int
	// StatsFile, if set, gets the counters as JSON when the tee is closed.
	StatsFile string
	// RetryMin and RetryMax bound the backoff of NewOutput. Zero means 1s and 10s.
	RetryMin, RetryMax time.Duration
}

// TeeStats are the counters of a tee.
type TeeStats struct {
	// Received counts the messages passed to the tee.
	Received uint64 `json:"received"`
	// Queued counts the copies put in the queue.
	Queued uint64 `json:"queued"`
	// Dropped counts the copies dropped because the queue was full or the tee was closed
	// or disabled.
	Dropped uint64 `json:"dropped"`
	// Delivered counts the copies a synchronous output wrote.
	Delivered uint64 `json:"delivered"`
	// Posted counts the copies an asynchronous output buffered. They can still be lost.
	Posted uint64 `json:"posted"`
	// SecondaryErrors counts the errors and panics of the second output (Log and Close).
	SecondaryErrors uint64 `json:"secondaryErrors"`
	// CreateFailures counts the failed attempts to create the second output.
	CreateFailures uint64 `json:"createFailures"`
	// Unflushed counts the queued copies never handed to the second output: the deadline
	// passed, the output was never created, or the tee was disabled.
	Unflushed uint64 `json:"unflushed"`
	// TimedOut is true when the final flush or Close passed the deadline.
	TimedOut bool `json:"timedOut"`
	// Disabled is true when the second output panicked and the tee stopped using it.
	Disabled bool `json:"disabled"`
	// Secondary are the counters of the second output, if it keeps its own.
	Secondary *TeeSecondaryStats `json:"secondary,omitempty"`
}

// Tee sends a copy of every message to a second output. The copies go through a
// byte-bounded queue that never blocks, and one goroutine creates the second output and
// drains the queue into it. Errors and panics of the second output are counted, never
// returned to the main path.
type Tee struct {
	cfg TeeConfig

	mu       sync.Mutex
	queue    []*dockerlogger.Message
	curBytes int
	closed   bool
	output   TeeOutput

	wake     chan struct{}
	closing  chan struct{}
	done     chan struct{}
	aborted  atomic.Bool
	disabled atomic.Bool

	received       atomic.Uint64
	queued         atomic.Uint64
	dropped        atomic.Uint64
	handedOK       atomic.Uint64
	logErrors      atomic.Uint64
	createFailures atomic.Uint64

	closeOnce sync.Once
	stats     TeeStats
}

// teeClient sends every message to the main stream and a copy to the tee.
type teeClient struct {
	main Client
	tee  *Tee
}

// NewTee creates a tee and starts its goroutine. It does not create the second output.
func NewTee(cfg TeeConfig) *Tee {
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = defaultTeeRetryMin
	}
	if cfg.RetryMax < cfg.RetryMin {
		cfg.RetryMax = max(defaultTeeRetryMax, cfg.RetryMin)
	}
	t := &Tee{
		cfg:     cfg,
		wake:    make(chan struct{}, 1),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
	}
	go t.run()
	return t
}

// TeeCloseTimeout returns how long the tee can flush and close after the log driver
// returned: the cleanup time (5s if unset), but not more than what the cleanup sleep and
// the 1s sleeps in the drivers leave of containerd's 12s kill timeout, and at least 500ms.
// It assumes that SIGTERM comes when the container pipes close.
func TeeCloseTimeout(cleanupTime *time.Duration, nonBlocking bool) time.Duration {
	var cleanup time.Duration
	if cleanupTime != nil && *cleanupTime > 0 {
		cleanup = *cleanupTime
	}
	timeout := DefaultTeeCloseTimeout
	if cleanup > 0 {
		timeout = cleanup
	}
	left := teeExitBudget - cleanup
	if nonBlocking {
		left -= teeNonBlockingDelay
	}
	return max(min(timeout, left), teeMinCloseTimeout)
}

// wrap returns a Client that sends every message to main and a copy to the tee.
func (t *Tee) wrap(main Client) Client {
	return &teeClient{main: main, tee: t}
}

// Log copies the message before main.Log, because the main driver can return the
// message to the pool. The main result is returned unchanged.
func (c *teeClient) Log(msg *dockerlogger.Message) error {
	c.tee.add(copyMessage(msg))
	return c.main.Log(msg)
}

// add queues a copy, or drops it if the queue is full or the tee is closed or disabled.
func (t *Tee) add(msg *dockerlogger.Message) {
	t.received.Add(1)
	size := len(msg.Line) + teeMsgOverheadBytes

	t.mu.Lock()
	if t.closed || t.disabled.Load() || (t.curBytes > 0 && t.curBytes+size > t.cfg.MaxBufferBytes) {
		t.mu.Unlock()
		t.dropped.Add(1)
		return
	}
	t.queue = append(t.queue, msg)
	t.curBytes += size
	t.mu.Unlock()

	t.queued.Add(1)
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// run creates the second output and drains the queue into it, in order, until the tee
// is closed and the queue is empty, or the flush deadline has passed. A panic of the
// second output disables the tee.
func (t *Tee) run() {
	defer close(t.done)
	defer func() {
		if r := recover(); r != nil {
			t.disabled.Store(true)
			t.mu.Lock()
			created := t.output != nil
			t.mu.Unlock()
			if created {
				t.logErrors.Add(1)
			} else {
				t.createFailures.Add(1)
			}
			debug.SendEventsToLog(DaemonName, fmt.Sprintf("Tee: second output panicked, tee disabled: %v", r), debug.ERROR, 0)
		}
	}()

	output := t.connect()
	if output == nil {
		return
	}
	dropLogged := false
	for {
		batch, closed := t.take()
		for i, msg := range batch {
			if t.aborted.Load() {
				return
			}
			// Take the size first: the output can return msg to the pool.
			size := len(msg.Line) + teeMsgOverheadBytes
			if err := output.Log(msg); err != nil {
				if t.logErrors.Add(1) == 1 {
					debug.SendEventsToLog(DaemonName, "Tee: second output failed: "+err.Error(), debug.ERROR, 0)
				}
			} else {
				t.handedOK.Add(1)
			}
			batch[i] = nil
			t.mu.Lock()
			t.curBytes -= size
			t.mu.Unlock()
		}
		if !dropLogged && t.dropped.Load() > 0 {
			dropLogged = true
			debug.SendEventsToLog(DaemonName, "Tee: queue is full, dropping copies", debug.ERROR, 0)
		}
		if closed && len(batch) == 0 {
			return
		}
	}
}

// connect waits for the first copy and creates the second output, with backoff until it
// works or the tee is closed. Meanwhile the copies stay queued; when the queue is full,
// new copies are dropped and counted. It returns nil if no output was created.
func (t *Tee) connect() TeeOutput {
	if !t.waitFirst() {
		return nil
	}
	delay := t.cfg.RetryMin
	for !t.aborted.Load() {
		output, err := t.cfg.NewOutput()
		if err == nil {
			t.mu.Lock()
			t.output = output
			t.mu.Unlock()
			if t.createFailures.Load() > 0 {
				debug.SendEventsToLog(DaemonName, "Tee: second output created", debug.INFO, 0)
			}
			return output
		}
		if t.createFailures.Add(1) == 1 {
			debug.SendEventsToLog(DaemonName, "Tee: unable to create second output, retrying: "+err.Error(), debug.ERROR, 0)
		}
		if t.isClosed() {
			return nil
		}
		// After Close, one last attempt is made right away.
		select {
		case <-time.After(delay):
		case <-t.closing:
		}
		delay = min(2*delay, t.cfg.RetryMax)
	}
	return nil
}

// waitFirst waits until a copy is queued or the tee is closed. It returns false if the
// tee was closed with an empty queue.
func (t *Tee) waitFirst() bool {
	for {
		t.mu.Lock()
		n, closed := len(t.queue), t.closed
		t.mu.Unlock()
		if n > 0 {
			return true
		}
		if closed {
			return false
		}
		t.waitWake()
	}
}

// take waits until copies are queued or the tee is closed, and returns all queued copies.
func (t *Tee) take() ([]*dockerlogger.Message, bool) {
	for {
		t.mu.Lock()
		batch, closed := t.queue, t.closed
		t.queue = nil
		t.mu.Unlock()
		if len(batch) > 0 || closed {
			return batch, closed
		}
		t.waitWake()
	}
}

func (t *Tee) waitWake() {
	select {
	case <-t.wake:
	case <-t.closing:
	}
}

func (t *Tee) isClosed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

// Close flushes the queued copies into the second output and closes it, both within
// timeout. Then it writes the counters to the debug log and to the stats file, if set.
// If the flush does not finish in time, the second output is not closed, because it is
// still busy.
func (t *Tee) Close(timeout time.Duration) TeeStats {
	t.closeOnce.Do(func() {
		deadline := time.NewTimer(timeout)
		defer deadline.Stop()

		t.mu.Lock()
		t.closed = true
		t.mu.Unlock()
		close(t.closing)
		t.mu.Lock()
		if s, ok := t.output.(interface{ StopBlocking() }); ok {
			s.StopBlocking()
		}
		t.mu.Unlock()
		// A first snapshot, so the stats file exists even if the logger is killed during the flush.
		t.writeStatsFile(t.snapshot(nil, false))

		var closeErr error
		timedOut := false
		select {
		case <-t.done:
			t.mu.Lock()
			output := t.output
			t.mu.Unlock()
			if output == nil || t.disabled.Load() {
				break
			}
			closeDone := make(chan error, 1)
			go func() { closeDone <- protect(output.Close) }()
			select {
			case closeErr = <-closeDone:
			case <-deadline.C:
				timedOut = true
			}
		case <-deadline.C:
			t.aborted.Store(true)
			timedOut = true
		}

		t.stats = t.snapshot(closeErr, timedOut)
		t.report(closeErr)
	})
	return t.stats
}

// protect runs f and turns a panic into an error.
func protect(f func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("tee: second output panicked: %v", r)
		}
	}()
	return f()
}

func (t *Tee) snapshot(closeErr error, timedOut bool) TeeStats {
	s := TeeStats{
		Received:        t.received.Load(),
		Queued:          t.queued.Load(),
		Dropped:         t.dropped.Load(),
		SecondaryErrors: t.logErrors.Load(),
		CreateFailures:  t.createFailures.Load(),
		TimedOut:        timedOut,
		Disabled:        t.disabled.Load(),
	}
	ok := t.handedOK.Load()
	if t.cfg.Async {
		s.Posted = ok
	} else {
		s.Delivered = ok
	}
	if handed := ok + s.SecondaryErrors; s.Queued > handed {
		s.Unflushed = s.Queued - handed
	}
	if closeErr != nil {
		s.SecondaryErrors++
	}

	t.mu.Lock()
	output := t.output
	t.mu.Unlock()
	if reporter, isReporter := output.(TeeStatsReporter); isReporter && !s.Disabled {
		var secondary TeeSecondaryStats
		if err := protect(func() error { secondary = reporter.SecondaryStats(); return nil }); err == nil {
			s.Secondary = &secondary
		}
	}
	return s
}

func (t *Tee) report(closeErr error) {
	if closeErr != nil {
		debug.SendEventsToLog(DaemonName, "Tee: unable to close second output: "+closeErr.Error(), debug.ERROR, 0)
	}
	data, err := json.Marshal(t.stats)
	if err != nil {
		debug.SendEventsToLog(DaemonName, "Tee: unable to encode stats: "+err.Error(), debug.ERROR, 0)
		return
	}
	debug.SendEventsToLog(DaemonName, "Tee stats: "+string(data), debug.INFO, 0)
	t.writeStatsFile(t.stats)
}

func (t *Tee) writeStatsFile(stats TeeStats) {
	if t.cfg.StatsFile == "" {
		return
	}
	data, err := json.Marshal(stats)
	if err != nil {
		return
	}
	if err := os.WriteFile(t.cfg.StatsFile, append(data, '\n'), 0o644); err != nil {
		debug.SendEventsToLog(DaemonName,
			fmt.Sprintf("Tee: unable to write stats file %s: %s", t.cfg.StatsFile, err),
			debug.ERROR, 0)
	}
}

// copyMessage deep-copies msg. It does not take a message from the pool, whose line
// can have a much larger capacity than the queue counts.
func copyMessage(msg *dockerlogger.Message) *dockerlogger.Message {
	c := &dockerlogger.Message{
		Line:      slices.Clone(msg.Line),
		Source:    msg.Source,
		Timestamp: msg.Timestamp,
		Attrs:     slices.Clone(msg.Attrs),
		Err:       msg.Err,
	}
	if msg.PLogMetaData != nil {
		p := *msg.PLogMetaData
		c.PLogMetaData = &p
	}
	return c
}
