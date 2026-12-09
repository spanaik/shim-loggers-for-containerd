// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Package otlp sends container log lines as OpenTelemetry log records over OTLP/HTTP
// (protobuf, POST <endpoint>). It is used as the second output of the tee and as the
// main log driver "otlp".
package otlp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/aws/shim-loggers-for-containerd/debug"

	dockerlogger "github.com/docker/docker/daemon/logger"
	collogspb "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/slim/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/slim/otlp/resource/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Defaults of the Config fields. A zero field means its default.
const (
	DefaultTimeout         = 5 * time.Second
	DefaultMaxBatchRecords = 512
	DefaultMaxBatchBytes   = 900 * 1024
	DefaultFlushInterval   = time.Second
	DefaultMaxRetries      = 3
	DefaultMaxPartialBytes = 1024 * 1024
	DefaultMaxBufferBytes  = 4 * 1024 * 1024
	DefaultCloseTimeout    = 5 * time.Second
)

const (
	// MaxRequestBytes is the upper bound of MaxBatchBytes, so a request stays under 1 MB.
	MaxRequestBytes = 1000 * 1000
	// ScopeName is the instrumentation scope name of the records.
	ScopeName = "github.com/aws/shim-loggers-for-containerd/logger/otlp"
	// AttrIOStream is the log record attribute that holds stdout or stderr.
	AttrIOStream = "log.iostream"
	// AttrPartialTruncated is true on a record that is not the complete line: the join of
	// partial lines hit MaxPartialBytes, Close came before the last part, or the body was
	// cut to fit in one request.
	AttrPartialTruncated = "log.partial.truncated"
)

const (
	retryBaseDelay = 100 * time.Millisecond
	retryMaxDelay  = 5 * time.Second
	// recordReserve covers the record fields other than the body.
	recordReserve    = 256
	minBodyCap       = 16 * 1024
	maxOpenPartials  = 4
	maxResponseBytes = 64 * 1024
	failureLogPeriod = time.Minute
)

var (
	// ErrNotImplemented was returned by the stub. It is no longer used.
	ErrNotImplemented = errors.New("otlp: not implemented")
	// ErrClosed is returned by Log after Close.
	ErrClosed = errors.New("otlp: client is closed")
	// ErrDropped is returned by Log when the buffer is full and the record is dropped.
	ErrDropped = errors.New("otlp: buffer is full, record dropped")
)

// Config holds the settings of one OTLP client. One client serves one container.
type Config struct {
	// Endpoint is the full OTLP/HTTP logs URL, for example http://127.0.0.1:4318/v1/logs.
	Endpoint string
	// ContainerID and ContainerName become the container.id and container.name
	// resource attributes.
	ContainerID   string
	ContainerName string
	// Labels are the container labels. ECS labels (com.amazonaws.ecs.*) map to
	// aws.ecs.* resource attributes; other labels map to container.label.<key>.
	Labels map[string]string
	// Timeout is the timeout of one export request.
	Timeout time.Duration
	// MaxBatchRecords, MaxBatchBytes and FlushInterval bound one export request.
	// MaxBatchBytes must stay under 1 MB (the CloudWatch Logs OTLP request limit).
	MaxBatchRecords int
	MaxBatchBytes   int
	FlushInterval   time.Duration
	// MaxRetries is the number of retries of a failed batch before it is dropped.
	// A negative value means no retries.
	MaxRetries int
	// MaxPartialBytes bounds the join of partial lines (lines over 16 KB).
	MaxPartialBytes int
	// MaxBufferBytes bounds the records waiting for export, in flight included. When
	// it is full, Log drops the record and returns ErrDropped, unless BlockWhenFull is
	// set. A record is always admitted when the buffer is empty.
	MaxBufferBytes int
	// BlockWhenFull makes Log wait for buffer space, until Close, instead of dropping.
	// The main driver sets it, so a slow endpoint applies backpressure to the pipes.
	BlockWhenFull bool
	// CloseTimeout bounds the time Close waits for the last exports.
	CloseTimeout time.Duration
}

// Stats are counters of one client.
type Stats struct {
	// Received counts the messages passed to Log.
	Received uint64
	// Exported counts the log records the endpoint accepted.
	Exported uint64
	// Dropped counts the log records dropped: full buffer, or a batch that failed
	// after all retries.
	Dropped uint64
	// FailedBatches counts the export requests that failed after all retries.
	FailedBatches uint64
	// Truncated counts the records queued with log.partial.truncated=true.
	Truncated uint64
}

type item struct {
	rec       *logspb.LogRecord
	size      int // proto.Size(rec)
	cost      int // bytes the record adds to a request
	truncated bool
}

type partial struct {
	seq    uint64
	source string
	ts     time.Time
	buf    []byte
	next   int  // expected next Ordinal
	gap    bool // a part is missing
	// done means the record was emitted at the cap; the rest of the line is discarded.
	done bool
}

// Client sends log records over OTLP/HTTP.
type Client struct {
	cfg      Config
	http     *http.Client
	resource *resourcepb.Resource
	scope    *commonpb.InstrumentationScope
	baseSize int // size of a request with no records
	bodyCap  int

	mu         sync.Mutex
	space      *sync.Cond // signaled when buffer space is released or on Close
	closed     bool
	noBlock    bool // set by stopBlocking
	queue      []item
	queueCost  int
	bufBytes   int // queued and in-flight records
	partials   map[string]*partial
	partialSeq uint64

	kick      chan struct{} // a full batch is queued
	flush     chan struct{} // a blocked Log waits for space
	closing   chan struct{}
	done      chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	closeErr  error

	received, exported, dropped, failedBatches, truncated atomic.Uint64
	lastFailureLog                                        atomic.Int64
}

// NewClient creates a client and starts its export goroutine.
func NewClient(cfg Config) (*Client, error) {
	cfg, err := withDefaults(cfg)
	if err != nil {
		return nil, err
	}
	c := &Client{
		cfg:      cfg,
		http:     &http.Client{Transport: newTransport()},
		resource: buildResource(cfg.ContainerID, cfg.ContainerName, cfg.Labels),
		scope:    &commonpb.InstrumentationScope{Name: ScopeName},
		partials: make(map[string]*partial),
		kick:     make(chan struct{}, 1),
		flush:    make(chan struct{}, 1),
		closing:  make(chan struct{}),
		done:     make(chan struct{}),
	}
	c.space = sync.NewCond(&c.mu)
	c.baseSize = proto.Size(c.newRequest(nil))
	c.bodyCap = cfg.MaxBatchBytes - c.baseSize - recordReserve
	if c.bodyCap < minBodyCap {
		return nil, fmt.Errorf("otlp: max batch bytes %d is too small for the resource attributes (%d bytes)",
			cfg.MaxBatchBytes, c.baseSize)
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	go c.run()
	return c, nil
}

func newTransport() http.RoundTripper {
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		return t.Clone()
	}
	return &http.Transport{Proxy: http.ProxyFromEnvironment}
}

func withDefaults(cfg Config) (Config, error) {
	if err := validateEndpoint(cfg.Endpoint); err != nil {
		return cfg, err
	}
	for _, d := range []struct {
		v   *time.Duration
		def time.Duration
	}{{&cfg.Timeout, DefaultTimeout}, {&cfg.FlushInterval, DefaultFlushInterval}, {&cfg.CloseTimeout, DefaultCloseTimeout}} {
		if *d.v == 0 {
			*d.v = d.def
		}
		if *d.v < 0 {
			return cfg, errors.New("otlp: durations must be positive")
		}
	}
	for _, s := range []struct {
		v   *int
		def int
	}{
		{&cfg.MaxBatchRecords, DefaultMaxBatchRecords}, {&cfg.MaxBatchBytes, DefaultMaxBatchBytes},
		{&cfg.MaxPartialBytes, DefaultMaxPartialBytes}, {&cfg.MaxBufferBytes, DefaultMaxBufferBytes},
	} {
		if *s.v == 0 {
			*s.v = s.def
		}
		if *s.v < 0 {
			return cfg, errors.New("otlp: sizes must be positive")
		}
	}
	switch {
	case cfg.MaxRetries == 0:
		cfg.MaxRetries = DefaultMaxRetries
	case cfg.MaxRetries < 0:
		cfg.MaxRetries = 0
	}
	if cfg.MaxBatchBytes > MaxRequestBytes {
		return cfg, fmt.Errorf("otlp: max batch bytes %d is over the limit of %d", cfg.MaxBatchBytes, MaxRequestBytes)
	}
	return cfg, nil
}

func validateEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil {
		return fmt.Errorf("otlp: invalid endpoint %q: %w", endpoint, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("otlp: endpoint %q must be an http or https URL", endpoint)
	}
	return nil
}

// Log converts one message to a log record and queues it. It must copy what it keeps,
// because callers can return the message to a pool after Log returns. It never blocks,
// unless BlockWhenFull is set.
func (c *Client) Log(msg *dockerlogger.Message) error {
	c.received.Add(1)
	if msg == nil {
		return nil
	}
	if msg.PLogMetaData != nil {
		return c.logPartial(msg)
	}
	it := c.newItem(msg.Line, msg.Source, msg.Timestamp, false)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.dropped.Add(1)
		return ErrClosed
	}
	var emit []item
	if len(c.partials) > 0 {
		emit = c.endPartials(msg.Source, emit)
	}
	full, err := c.enqueueAll(append(emit, it))
	c.mu.Unlock()
	if full {
		c.wake()
	}
	return err
}

// logPartial joins the parts of one line, in arrival order, up to MaxPartialBytes.
func (c *Client) logPartial(msg *dockerlogger.Message) error {
	meta := msg.PLogMetaData
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.dropped.Add(1)
		return ErrClosed
	}
	var emit []item
	p := c.partials[meta.ID]
	if p == nil {
		emit = c.endPartials(msg.Source, emit)
		if len(c.partials) >= maxOpenPartials {
			emit = c.evictOldestPartial(emit)
		}
		c.partialSeq++
		p = &partial{seq: c.partialSeq, source: msg.Source, ts: msg.Timestamp, next: 1}
		c.partials[meta.ID] = p
	}
	if meta.Ordinal != p.next {
		p.gap = true
	}
	p.next = meta.Ordinal + 1
	if !p.done {
		if room := c.cfg.MaxPartialBytes - len(p.buf); len(msg.Line) >= room {
			p.buf = append(p.buf, msg.Line[:room]...)
			truncated := p.gap || !meta.Last || len(msg.Line) > room
			emit = append(emit, c.newItem(p.buf, p.source, p.ts, truncated))
			p.buf, p.done = nil, true
		} else {
			p.buf = append(p.buf, msg.Line...)
		}
	}
	if meta.Last {
		if !p.done {
			emit = append(emit, c.newItem(p.buf, p.source, p.ts, p.gap))
		}
		delete(c.partials, meta.ID)
	}
	full, err := c.enqueueAll(emit)
	c.mu.Unlock()
	if full {
		c.wake()
	}
	return err
}

// endPartials ends the open partial lines of source: the lines of one stream arrive in
// order, so a new line means the last part of the open one was lost. Called with mu held.
func (c *Client) endPartials(source string, emit []item) []item {
	var ended []*partial
	for id, p := range c.partials {
		if p.source == source {
			delete(c.partials, id)
			if !p.done {
				ended = append(ended, p)
			}
		}
	}
	sort.Slice(ended, func(i, j int) bool { return ended[i].seq < ended[j].seq })
	for _, p := range ended {
		emit = append(emit, c.newItem(p.buf, p.source, p.ts, true))
	}
	return emit
}

// evictOldestPartial ends the oldest open partial line. Called with mu held.
func (c *Client) evictOldestPartial(emit []item) []item {
	var oldestID string
	var oldest *partial
	for id, p := range c.partials {
		if oldest == nil || p.seq < oldest.seq {
			oldestID, oldest = id, p
		}
	}
	delete(c.partials, oldestID)
	if oldest == nil || oldest.done {
		return emit
	}
	return append(emit, c.newItem(oldest.buf, oldest.source, oldest.ts, true))
}

// enqueueAll queues records for Log. With BlockWhenFull it waits for buffer space until
// Close. Called with mu held. It returns the last error.
func (c *Client) enqueueAll(items []item) (bool, error) {
	full := false
	var err error
	for _, it := range items {
		for c.cfg.BlockWhenFull && !c.noBlock && !c.closed && !c.fits(it.size) {
			select {
			case c.flush <- struct{}{}:
			default:
			}
			c.space.Wait()
		}
		if c.closed {
			c.dropped.Add(1)
			err = ErrClosed
			continue
		}
		f, e := c.push(it)
		full = full || f
		if e != nil {
			err = e
		}
	}
	return full, err
}

// stopBlocking turns BlockWhenFull off: waiting and later Log calls drop when the buffer
// is full.
// StopBlocking makes a client with BlockWhenFull drop instead of wait, for example when
// its caller starts to shut down.
func (c *Client) StopBlocking() { c.stopBlocking() }

func (c *Client) stopBlocking() {
	c.mu.Lock()
	c.noBlock = true
	c.space.Broadcast()
	c.mu.Unlock()
}

func (c *Client) fits(size int) bool {
	return c.bufBytes == 0 || c.bufBytes+size <= c.cfg.MaxBufferBytes
}

// push queues one record, or drops it if the buffer is full. Called with mu held. It
// reports whether the queue holds a full batch.
func (c *Client) push(it item) (bool, error) {
	if !c.fits(it.size) {
		c.dropped.Add(1)
		return false, ErrDropped
	}
	if it.truncated {
		c.truncated.Add(1)
	}
	c.queue = append(c.queue, it)
	c.queueCost += it.cost
	c.bufBytes += it.size
	return len(c.queue) >= c.cfg.MaxBatchRecords || c.baseSize+c.queueCost >= c.cfg.MaxBatchBytes, nil
}

func (c *Client) wake() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

// newItem copies line into a new log record.
func (c *Client) newItem(line []byte, source string, ts time.Time, truncated bool) item {
	body := string(line)
	if !utf8.ValidString(body) {
		// Protobuf strings must be valid UTF-8.
		body = strings.ToValidUTF8(body, "\uFFFD")
	}
	if len(body) > c.bodyCap {
		n := c.bodyCap
		for n > 0 && !utf8.RuneStart(body[n]) {
			n--
		}
		body, truncated = body[:n], true
	}
	rec := &logspb.LogRecord{
		ObservedTimeUnixNano: unixNano(time.Now()),
		TimeUnixNano:         unixNano(ts),
		Body:                 &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: body}},
	}
	if source != "" {
		rec.Attributes = append(rec.Attributes, stringAttr(AttrIOStream, source))
	}
	if truncated {
		rec.Attributes = append(rec.Attributes, &commonpb.KeyValue{
			Key:   AttrPartialTruncated,
			Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}},
		})
	}
	size := proto.Size(rec)
	return item{rec: rec, size: size, cost: protowire.SizeTag(2) + protowire.SizeBytes(size), truncated: truncated}
}

func unixNano(t time.Time) uint64 {
	if t.IsZero() || t.UnixNano() <= 0 {
		return 0
	}
	return uint64(t.UnixNano()) //nolint:gosec // positive
}

func validString(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}

func stringAttr(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   validString(key),
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: validString(value)}},
	}
}

const ecsLabelPrefix = "com.amazonaws.ecs."

func buildResource(containerID, containerName string, labels map[string]string) *resourcepb.Resource {
	var attrs []*commonpb.KeyValue
	if containerID != "" {
		attrs = append(attrs, stringAttr("container.id", containerID))
	}
	ecsName := labels[ecsLabelPrefix+"container-name"]
	switch {
	case containerName != "":
		attrs = append(attrs, stringAttr("container.name", containerName))
	case ecsName != "":
		attrs = append(attrs, stringAttr("container.name", ecsName))
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := labels[k]
		switch k {
		case ecsLabelPrefix + "task-arn":
			attrs = append(attrs, stringAttr("aws.ecs.task.arn", v))
		case ecsLabelPrefix + "task-definition-family":
			attrs = append(attrs, stringAttr("aws.ecs.task.family", v))
		case ecsLabelPrefix + "task-definition-version":
			attrs = append(attrs, stringAttr("aws.ecs.task.revision", v))
		case ecsLabelPrefix + "cluster":
			if strings.HasPrefix(v, "arn:") {
				attrs = append(attrs, stringAttr("aws.ecs.cluster.arn", v))
			} else {
				// aws.ecs.cluster.name is not an OTel semantic convention.
				attrs = append(attrs, stringAttr("aws.ecs.cluster.name", v))
			}
		case ecsLabelPrefix + "container-name":
			// Used as container.name above; kept as a label when ContainerName is set.
			if containerName != "" {
				attrs = append(attrs, stringAttr("container.label."+k, v))
			}
		default:
			attrs = append(attrs, stringAttr("container.label."+k, v))
		}
	}
	return &resourcepb.Resource{Attributes: attrs}
}

func (c *Client) newRequest(records []*logspb.LogRecord) *collogspb.ExportLogsServiceRequest {
	return &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  c.resource,
		ScopeLogs: []*logspb.ScopeLogs{{Scope: c.scope, LogRecords: records}},
	}}}
}

func (c *Client) run() {
	defer close(c.done)
	ticker := time.NewTicker(c.cfg.FlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.kick:
			c.exportQueued(true)
		case <-ticker.C:
			c.exportQueued(false)
		case <-c.flush:
			c.exportQueued(false)
		case <-c.closing:
			c.exportQueued(false)
			return
		}
	}
}

// exportQueued sends the queue in batches. With onlyFull it keeps a last batch that is
// not full for the next tick.
func (c *Client) exportQueued(onlyFull bool) {
	for {
		if c.ctx.Err() != nil {
			c.dropQueued()
			return
		}
		batch, size := c.takeBatch(onlyFull)
		if batch == nil {
			return
		}
		c.export(batch)
		c.mu.Lock()
		c.bufBytes -= size
		c.space.Broadcast()
		c.mu.Unlock()
	}
}

func (c *Client) takeBatch(onlyFull bool) ([]*logspb.LogRecord, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, total := 0, c.baseSize
	for n < len(c.queue) && n < c.cfg.MaxBatchRecords {
		if n > 0 && total+c.queue[n].cost > c.cfg.MaxBatchBytes {
			break
		}
		total += c.queue[n].cost
		n++
	}
	full := n < len(c.queue) || n == c.cfg.MaxBatchRecords || total >= c.cfg.MaxBatchBytes
	if n == 0 || (onlyFull && !full) {
		return nil, 0
	}
	batch := make([]*logspb.LogRecord, n)
	size := 0
	for i := range n {
		batch[i] = c.queue[i].rec
		size += c.queue[i].size
		c.queue[i] = item{}
	}
	c.queue = c.queue[n:]
	c.queueCost -= total - c.baseSize
	return batch, size
}

func (c *Client) dropQueued() {
	c.mu.Lock()
	n := len(c.queue)
	c.queue, c.queueCost, c.bufBytes = nil, 0, 0
	c.space.Broadcast()
	c.mu.Unlock()
	c.dropped.Add(uint64(n)) //nolint:gosec // non-negative
}

// export sends one batch with retries, then updates the counters.
func (c *Client) export(batch []*logspb.LogRecord) {
	n := int64(len(batch))
	body, err := proto.Marshal(c.newRequest(batch))
	if err != nil {
		c.fail(n, err)
		return
	}
	for attempt := 0; ; attempt++ {
		status, retryAfter, rejected, err := c.send(body)
		if err == nil && status >= 200 && status < 300 {
			rejected = min(max(rejected, 0), n)
			c.exported.Add(uint64(n - rejected)) //nolint:gosec // non-negative
			c.dropped.Add(uint64(rejected))      //nolint:gosec // non-negative
			return
		}
		if err == nil {
			err = fmt.Errorf("otlp: export failed with HTTP status %d", status)
		}
		retryable := status == 0 || status == http.StatusTooManyRequests || status == http.StatusBadGateway ||
			status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
		if !retryable || attempt >= c.cfg.MaxRetries || c.ctx.Err() != nil {
			c.fail(n, err)
			return
		}
		timer := time.NewTimer(backoff(attempt, retryAfter))
		select {
		case <-timer.C:
		case <-c.ctx.Done():
			timer.Stop()
			c.fail(n, c.ctx.Err())
			return
		}
	}
}

func backoff(attempt int, retryAfter time.Duration) time.Duration {
	d := retryAfter
	if d <= 0 {
		d = retryBaseDelay << min(attempt, 10)
	}
	return min(d, retryMaxDelay)
}

func (c *Client) fail(n int64, err error) {
	c.dropped.Add(uint64(n)) //nolint:gosec // non-negative
	c.failedBatches.Add(1)
	now := time.Now().UnixNano()
	last := c.lastFailureLog.Load()
	if now-last >= int64(failureLogPeriod) && c.lastFailureLog.CompareAndSwap(last, now) {
		debug.SendEventsToLog(c.cfg.ContainerID,
			fmt.Sprintf("otlp: dropped a batch of %d records: %v", n, err), debug.ERROR, 0)
	}
}

// send posts one request. status is 0 on a network error.
func (c *Client) send(body []byte) (status int, retryAfter time.Duration, rejected int64, err error) {
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, 0, 0, err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("User-Agent", "shim-loggers-for-containerd")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, 0, 0, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		var out collogspb.ExportLogsServiceResponse
		if proto.Unmarshal(respBody, &out) == nil {
			rejected = out.GetPartialSuccess().GetRejectedLogRecords()
		}
	}
	return resp.StatusCode, parseRetryAfter(resp.Header.Get("Retry-After")), rejected, nil
}

func parseRetryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(v); err == nil {
		return time.Duration(s) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		return time.Until(t)
	}
	return 0
}

// Close flushes the queued records, waits for the export goroutine, and stops it.
// It emits incomplete partial lines first. It waits at most CloseTimeout; then it
// stops the export and drops what is left.
func (c *Client) Close() error {
	c.closeOnce.Do(func() { c.closeErr = c.close() })
	return c.closeErr
}

func (c *Client) close() error {
	c.mu.Lock()
	c.closed = true
	c.space.Broadcast()
	open := make([]*partial, 0, len(c.partials))
	for _, p := range c.partials {
		if !p.done {
			open = append(open, p)
		}
	}
	sort.Slice(open, func(i, j int) bool { return open[i].seq < open[j].seq })
	for _, p := range open {
		_, _ = c.push(c.newItem(p.buf, p.source, p.ts, true))
	}
	c.partials = nil
	c.mu.Unlock()

	close(c.closing)
	timer := time.NewTimer(c.cfg.CloseTimeout)
	defer timer.Stop()
	select {
	case <-c.done:
		c.cancel()
		return nil
	case <-timer.C:
	}
	c.cancel()
	<-c.done
	return fmt.Errorf("otlp: close timed out after %s, remaining records dropped", c.cfg.CloseTimeout)
}

// Stats returns a snapshot of the counters.
func (c *Client) Stats() Stats {
	return Stats{
		Received:      c.received.Load(),
		Exported:      c.exported.Load(),
		Dropped:       c.dropped.Load(),
		FailedBatches: c.failedBatches.Load(),
		Truncated:     c.truncated.Load(),
	}
}
