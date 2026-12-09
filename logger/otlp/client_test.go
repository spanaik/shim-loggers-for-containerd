// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/docker/docker/api/types/backend"
	dockerlogger "github.com/docker/docker/daemon/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	collogspb "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/slim/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

// fakeServer is an OTLP/HTTP logs receiver on 127.0.0.1 that records every request.
type fakeServer struct {
	*httptest.Server
	mu      sync.Mutex
	reqs    []*collogspb.ExportLogsServiceRequest
	sizes   []int
	headers []http.Header
	// respond writes the response of call n (0-based). Nil means 200 with an empty body.
	respond func(n int, w http.ResponseWriter, r *http.Request)
}

func newFakeServer(t *testing.T, respond func(n int, w http.ResponseWriter, r *http.Request)) *fakeServer {
	t.Helper()
	s := &fakeServer{respond: respond}
	s.Server = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.Close)
	return s
}

func (s *fakeServer) handle(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	req := &collogspb.ExportLogsServiceRequest{}
	if err := proto.Unmarshal(body, req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	n := len(s.reqs)
	s.reqs = append(s.reqs, req)
	s.sizes = append(s.sizes, len(body))
	s.headers = append(s.headers, r.Header.Clone())
	s.mu.Unlock()
	if s.respond != nil {
		s.respond(n, w, r)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
}

func (s *fakeServer) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reqs)
}

func (s *fakeServer) requests() []*collogspb.ExportLogsServiceRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*collogspb.ExportLogsServiceRequest(nil), s.reqs...)
}

func (s *fakeServer) requestSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.sizes...)
}

func (s *fakeServer) header(n int) http.Header {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.headers[n]
}

func (s *fakeServer) records() []*logspb.LogRecord {
	var out []*logspb.LogRecord
	for _, req := range s.requests() {
		out = append(out, requestRecords(req)...)
	}
	return out
}

func (s *fakeServer) endpoint() string {
	return s.URL + "/v1/logs"
}

func requestRecords(req *collogspb.ExportLogsServiceRequest) []*logspb.LogRecord {
	var out []*logspb.LogRecord
	for _, rl := range req.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			out = append(out, sl.GetLogRecords()...)
		}
	}
	return out
}

func attrMap(kvs []*commonpb.KeyValue) map[string]any {
	m := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		switch v := kv.GetValue().GetValue().(type) {
		case *commonpb.AnyValue_StringValue:
			m[kv.GetKey()] = v.StringValue
		case *commonpb.AnyValue_BoolValue:
			m[kv.GetKey()] = v.BoolValue
		default:
			m[kv.GetKey()] = kv.GetValue()
		}
	}
	return m
}

func respondStatus(w http.ResponseWriter, status int) {
	w.WriteHeader(status)
}

func newTestClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	c, err := NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func msg(line, source string, ts time.Time) *dockerlogger.Message {
	return &dockerlogger.Message{Line: []byte(line), Source: source, Timestamp: ts}
}

func partialMsg(line, id string, ordinal int, last bool) *dockerlogger.Message {
	m := msg(line, "stdout", time.Unix(1700000000, 0))
	m.PLogMetaData = &backend.PartialLogMetaData{ID: id, Ordinal: ordinal, Last: last}
	return m
}

func bodies(recs []*logspb.LogRecord) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.GetBody().GetStringValue()
	}
	return out
}

func TestRecordAndResource(t *testing.T) {
	srv := newFakeServer(t, nil)
	labels := map[string]string{
		"com.amazonaws.ecs.task-arn":                "arn:aws:ecs:us-west-2:111122223333:task/c/abc",
		"com.amazonaws.ecs.task-definition-family":  "web",
		"com.amazonaws.ecs.task-definition-version": "7",
		"com.amazonaws.ecs.cluster":                 "arn:aws:ecs:us-west-2:111122223333:cluster/c",
		"com.amazonaws.ecs.container-name":          "app",
		"team":                                      "obs",
	}
	c := newTestClient(t, Config{
		Endpoint: srv.endpoint(), ContainerID: "cid-1", ContainerName: "runtime-name", Labels: labels, FlushInterval: time.Hour,
	})

	ts := time.Date(2026, 12, 9, 10, 0, 0, 123456789, time.UTC)
	before := time.Now()
	m := msg("hello stdout", "stdout", ts)
	require.NoError(t, c.Log(m))
	// The caller may reuse the message after Log returns.
	copy(m.Line, "XXXXX")
	require.NoError(t, c.Log(msg("bad \xff utf8", "stderr", ts)))
	require.NoError(t, c.Close())

	reqs := srv.requests()
	require.Len(t, reqs, 1)
	assert.Equal(t, "application/x-protobuf", srv.header(0).Get("Content-Type"))

	require.Len(t, reqs[0].GetResourceLogs(), 1)
	rl := reqs[0].GetResourceLogs()[0]
	assert.Equal(t, map[string]any{
		"container.id":          "cid-1",
		"container.name":        "runtime-name",
		"aws.ecs.task.arn":      "arn:aws:ecs:us-west-2:111122223333:task/c/abc",
		"aws.ecs.task.family":   "web",
		"aws.ecs.task.revision": "7",
		"aws.ecs.cluster.arn":   "arn:aws:ecs:us-west-2:111122223333:cluster/c",
		"container.label.com.amazonaws.ecs.container-name": "app",
		"container.label.team":                             "obs",
	}, attrMap(rl.GetResource().GetAttributes()))
	require.Len(t, rl.GetScopeLogs(), 1)
	assert.Equal(t, ScopeName, rl.GetScopeLogs()[0].GetScope().GetName())

	recs := requestRecords(reqs[0])
	require.Len(t, recs, 2)
	r := recs[0]
	assert.Equal(t, "hello stdout", r.GetBody().GetStringValue())
	assert.Equal(t, uint64(ts.UnixNano()), r.GetTimeUnixNano())
	assert.GreaterOrEqual(t, r.GetObservedTimeUnixNano(), uint64(before.UnixNano()))
	assert.LessOrEqual(t, r.GetObservedTimeUnixNano(), uint64(time.Now().UnixNano()))
	assert.Equal(t, logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, r.GetSeverityNumber())
	assert.Empty(t, r.GetSeverityText())
	assert.Equal(t, map[string]any{AttrIOStream: "stdout"}, attrMap(r.GetAttributes()))

	assert.Equal(t, "bad \uFFFD utf8", recs[1].GetBody().GetStringValue())
	assert.Equal(t, map[string]any{AttrIOStream: "stderr"}, attrMap(recs[1].GetAttributes()))

	assert.Equal(t, Stats{Received: 2, Exported: 2}, c.Stats())
}

func TestBuildResourceClusterNameAndContainerNameLabel(t *testing.T) {
	res := buildResource("", "", map[string]string{
		"com.amazonaws.ecs.cluster":        "my-cluster",
		"com.amazonaws.ecs.container-name": "app",
	})
	assert.Equal(t, map[string]any{
		"container.name":       "app",
		"aws.ecs.cluster.name": "my-cluster",
	}, attrMap(res.GetAttributes()))
}

func TestPartialJoin(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{Endpoint: srv.endpoint()})

	require.NoError(t, c.Log(partialMsg("aaa", "p1", 1, false)))
	require.NoError(t, c.Log(msg("other", "stderr", time.Now())))
	require.NoError(t, c.Log(partialMsg("bbb", "p1", 2, false)))
	require.NoError(t, c.Log(partialMsg("ccc", "p1", 3, true)))
	require.NoError(t, c.Close())

	recs := srv.records()
	require.Len(t, recs, 2)
	assert.Equal(t, []string{"other", "aaabbbccc"}, bodies(recs))
	assert.Equal(t, map[string]any{AttrIOStream: "stdout"}, attrMap(recs[1].GetAttributes()))
	assert.Equal(t, uint64(time.Unix(1700000000, 0).UnixNano()), recs[1].GetTimeUnixNano())
	assert.Equal(t, Stats{Received: 4, Exported: 2}, c.Stats())
}

func TestPartialTruncation(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), MaxPartialBytes: 10})

	// Cap reached: emit the first 10 bytes and discard the rest of the line.
	require.NoError(t, c.Log(partialMsg("abcdef", "p1", 1, false)))
	require.NoError(t, c.Log(partialMsg("ghijkl", "p1", 2, false)))
	require.NoError(t, c.Log(partialMsg("mno", "p1", 3, true)))
	// Exactly at the cap with the last part: complete, not truncated.
	require.NoError(t, c.Log(partialMsg("12345", "p2", 1, false)))
	require.NoError(t, c.Log(partialMsg("67890", "p2", 2, true)))
	// No last part before Close: emitted by Close as truncated.
	require.NoError(t, c.Log(partialMsg("open", "p3", 1, false)))
	require.NoError(t, c.Close())

	recs := srv.records()
	require.Len(t, recs, 3)
	assert.Equal(t, []string{"abcdefghij", "1234567890", "open"}, bodies(recs))
	assert.Equal(t, true, attrMap(recs[0].GetAttributes())[AttrPartialTruncated])
	assert.NotContains(t, attrMap(recs[1].GetAttributes()), AttrPartialTruncated)
	assert.Equal(t, true, attrMap(recs[2].GetAttributes())[AttrPartialTruncated])
	assert.Equal(t, Stats{Received: 6, Exported: 3, Truncated: 2}, c.Stats())
}

func TestTooManyOpenPartials(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{Endpoint: srv.endpoint()})
	for i := range maxOpenPartials + 1 {
		m := partialMsg(string(rune('a'+i)), string(rune('A'+i)), 1, false)
		m.Source = fmt.Sprintf("stream%d", i)
		require.NoError(t, c.Log(m))
	}
	require.NoError(t, c.Close())
	assert.Equal(t, []string{"a", "b", "c", "d", "e"}, bodies(srv.records()))
	assert.Equal(t, uint64(maxOpenPartials+1), c.Stats().Truncated)
}

func TestBodyCutToFitOneRequest(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), MaxBatchBytes: 20000, MaxPartialBytes: 50000})
	line := strings.Repeat("é", 10000) // 20000 bytes
	require.NoError(t, c.Log(partialMsg(line, "p1", 1, false)))
	require.NoError(t, c.Log(partialMsg(line, "p1", 2, true)))
	require.NoError(t, c.Close())

	recs := srv.records()
	require.Len(t, recs, 1)
	body := recs[0].GetBody().GetStringValue()
	assert.True(t, utf8.ValidString(body))
	assert.Less(t, len(body), 20000)
	assert.Equal(t, true, attrMap(recs[0].GetAttributes())[AttrPartialTruncated])
	assert.LessOrEqual(t, srv.requestSizes()[0], 20000)
}

func TestBatchLimitRecords(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), MaxBatchRecords: 10, FlushInterval: time.Hour})
	for i := range 25 {
		require.NoError(t, c.Log(msg(strings.Repeat("x", i+1), "stdout", time.Now())))
	}
	require.NoError(t, c.Close())

	var counts []int
	for _, req := range srv.requests() {
		counts = append(counts, len(requestRecords(req)))
	}
	assert.Equal(t, []int{10, 10, 5}, counts)
	assert.Len(t, srv.records(), 25)
	assert.Equal(t, uint64(25), c.Stats().Exported)
}

func TestBatchLimitBytes(t *testing.T) {
	srv := newFakeServer(t, nil)
	const maxBytes = 20000
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), MaxBatchBytes: maxBytes, FlushInterval: time.Hour})
	for range 20 {
		require.NoError(t, c.Log(msg(strings.Repeat("y", 4000), "stdout", time.Now())))
	}
	require.NoError(t, c.Close())

	reqs, sizes := srv.requests(), srv.requestSizes()
	assert.Len(t, srv.records(), 20)
	assert.GreaterOrEqual(t, len(reqs), 5)
	for i, req := range reqs {
		assert.LessOrEqual(t, sizes[i], maxBytes)
		assert.Equal(t, sizes[i], proto.Size(req))
		assert.LessOrEqual(t, len(requestRecords(req)), 4)
	}
	assert.Len(t, requestRecords(reqs[0]), 4)
}

func TestRetryThenSuccess(t *testing.T) {
	srv := newFakeServer(t, func(n int, w http.ResponseWriter, _ *http.Request) {
		switch n {
		case 0:
			// Network error: close the connection without a response.
			conn, _, err := w.(http.Hijacker).Hijack() //nolint:forcetypeassert // httptest supports it
			if err == nil {
				_ = conn.Close()
			}
		case 1:
			respondStatus(w, http.StatusServiceUnavailable)
		case 2:
			w.Header().Set("Retry-After", "0")
			respondStatus(w, http.StatusTooManyRequests)
		default:
			respondStatus(w, http.StatusOK)
		}
	})
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), MaxRetries: 3, FlushInterval: time.Hour})
	require.NoError(t, c.Log(msg("one", "stdout", time.Now())))
	require.NoError(t, c.Log(msg("two", "stdout", time.Now())))
	require.NoError(t, c.Close())

	assert.Equal(t, 4, srv.calls())
	assert.Equal(t, Stats{Received: 2, Exported: 2}, c.Stats())
}

func TestRetryThenDrop(t *testing.T) {
	srv := newFakeServer(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		respondStatus(w, http.StatusBadGateway)
	})
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), MaxRetries: 2, FlushInterval: time.Hour})
	for range 3 {
		require.NoError(t, c.Log(msg("x", "stdout", time.Now())))
	}
	require.NoError(t, c.Close())

	assert.Equal(t, 3, srv.calls())
	assert.Equal(t, Stats{Received: 3, Dropped: 3, FailedBatches: 1}, c.Stats())
}

func TestNonRetryableDropped(t *testing.T) {
	srv := newFakeServer(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		respondStatus(w, http.StatusBadRequest)
	})
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), FlushInterval: time.Hour})
	require.NoError(t, c.Log(msg("x", "stdout", time.Now())))
	require.NoError(t, c.Log(msg("y", "stdout", time.Now())))
	require.NoError(t, c.Close())

	assert.Equal(t, 1, srv.calls())
	assert.Equal(t, Stats{Received: 2, Dropped: 2, FailedBatches: 1}, c.Stats())
}

func TestPartialSuccessCounted(t *testing.T) {
	srv := newFakeServer(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		out, err := proto.Marshal(&collogspb.ExportLogsServiceResponse{
			PartialSuccess: &collogspb.ExportLogsPartialSuccess{RejectedLogRecords: 2, ErrorMessage: "too old"},
		})
		if err != nil {
			respondStatus(w, http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(out)
	})
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), FlushInterval: time.Hour})
	for range 5 {
		require.NoError(t, c.Log(msg("x", "stdout", time.Now())))
	}
	require.NoError(t, c.Close())

	assert.Equal(t, 1, srv.calls())
	assert.Equal(t, Stats{Received: 5, Exported: 3, Dropped: 2}, c.Stats())
}

func TestLogDoesNotBlockWhenServerHangs(t *testing.T) {
	release := make(chan struct{})
	srv := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
		respondStatus(w, http.StatusOK)
	})
	t.Cleanup(func() { close(release) })
	c := newTestClient(t, Config{
		Endpoint:       srv.endpoint(),
		MaxBufferBytes: 64 * 1024,
		Timeout:        time.Minute,
		CloseTimeout:   300 * time.Millisecond,
		FlushInterval:  10 * time.Millisecond,
	})

	const n = 20000
	line := strings.Repeat("z", 100)
	start := time.Now()
	var errDropped uint64
	for range n {
		if err := c.Log(msg(line, "stdout", time.Now())); err != nil {
			require.ErrorIs(t, err, ErrDropped)
			errDropped++
		}
	}
	elapsed := time.Since(start)
	assert.Less(t, elapsed, 5*time.Second, "Log blocked")
	assert.Positive(t, errDropped, "full buffer should drop")
	assert.Equal(t, errDropped, c.Stats().Dropped)

	start = time.Now()
	require.Error(t, c.Close())
	assert.Less(t, time.Since(start), 2*time.Second)
	s := c.Stats()
	assert.Equal(t, uint64(n), s.Received)
	assert.Equal(t, uint64(0), s.Exported)
	assert.Equal(t, uint64(n), s.Dropped)
}

func TestBlockWhenFullBackpressure(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	heal := func() { once.Do(func() { close(release) }) }
	srv := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
		respondStatus(w, http.StatusOK)
	})
	t.Cleanup(heal)
	c := newTestClient(t, Config{
		Endpoint: srv.endpoint(), BlockWhenFull: true, MaxBufferBytes: 4096, FlushInterval: 10 * time.Millisecond,
	})

	const n = 200
	var logged atomic.Int64
	errs := make(chan error, n)
	go func() {
		defer close(errs)
		for range n {
			errs <- c.Log(msg(strings.Repeat("b", 100), "stdout", time.Now()))
			logged.Add(1)
		}
	}()
	time.Sleep(200 * time.Millisecond)
	assert.Less(t, logged.Load(), int64(n), "Log should block while the server hangs")
	assert.Equal(t, uint64(0), c.Stats().Dropped)

	heal()
	for err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, c.Close())
	assert.Len(t, srv.records(), n)
	assert.Equal(t, Stats{Received: n, Exported: n}, c.Stats())
}

func TestBlockWhenFullUnblockedByClose(t *testing.T) {
	srv := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	c := newTestClient(t, Config{
		Endpoint: srv.endpoint(), BlockWhenFull: true, MaxBufferBytes: 1024,
		FlushInterval: 10 * time.Millisecond, CloseTimeout: 200 * time.Millisecond, Timeout: time.Minute,
	})
	const n = 100
	errs := make(chan error, n)
	go func() {
		defer close(errs)
		for range n {
			errs <- c.Log(msg(strings.Repeat("c", 100), "stdout", time.Now()))
		}
	}()
	time.Sleep(100 * time.Millisecond)
	require.Error(t, c.Close())

	closedErrs := 0
	for err := range errs {
		if err != nil {
			require.ErrorIs(t, err, ErrClosed)
			closedErrs++
		}
	}
	assert.Positive(t, closedErrs)
	assert.Equal(t, Stats{Received: n, Dropped: n, FailedBatches: 1}, c.Stats())
}

func TestStopBlockingDrops(t *testing.T) {
	srv := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	c := newTestClient(t, Config{
		Endpoint: srv.endpoint(), BlockWhenFull: true, MaxBufferBytes: 1024,
		FlushInterval: 10 * time.Millisecond, CloseTimeout: 100 * time.Millisecond, Timeout: time.Minute,
	})
	errs := make(chan error, 100)
	go func() {
		defer close(errs)
		for range 100 {
			errs <- c.Log(msg(strings.Repeat("d", 100), "stdout", time.Now()))
		}
	}()
	time.Sleep(100 * time.Millisecond)
	c.stopBlocking()
	dropped := uint64(0)
	for err := range errs {
		if err != nil {
			require.ErrorIs(t, err, ErrDropped)
			dropped++
		}
	}
	assert.Positive(t, dropped)
	assert.Equal(t, dropped, c.Stats().Dropped)
}

func TestBlockWhenFullAdmitsOversizedRecord(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{
		Endpoint: srv.endpoint(), BlockWhenFull: true, MaxBufferBytes: 1024, FlushInterval: 10 * time.Millisecond,
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 3 {
			assert.NoError(t, c.Log(msg(strings.Repeat("o", 5000), "stdout", time.Now())))
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Log blocked on a record larger than the buffer")
	}
	require.NoError(t, c.Close())
	assert.Equal(t, Stats{Received: 3, Exported: 3}, c.Stats())
}

func TestPartialOrdinalGap(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), FlushInterval: time.Hour})
	for _, m := range []*dockerlogger.Message{
		// Part 2 was lost.
		partialMsg("aa", "p1", 1, false), partialMsg("cc", "p1", 3, true),
		// Part 1 was lost.
		partialMsg("dd", "p2", 2, false), partialMsg("ee", "p2", 3, true),
		// The last part was lost: the next line of the same stream ends it.
		partialMsg("ff", "p3", 1, false), msg("next", "stdout", time.Now()),
		// A line of the other stream does not end it.
		partialMsg("gg", "p4", 1, false), msg("other", "stderr", time.Now()), partialMsg("hh", "p4", 2, true),
	} {
		require.NoError(t, c.Log(m))
	}
	require.NoError(t, c.Close())

	recs := srv.records()
	assert.Equal(t, []string{"aacc", "ddee", "ff", "next", "other", "gghh"}, bodies(recs))
	var truncated []bool
	for _, r := range recs {
		truncated = append(truncated, attrMap(r.GetAttributes())[AttrPartialTruncated] == true)
	}
	assert.Equal(t, []bool{true, true, true, false, false, false}, truncated)
	assert.Equal(t, uint64(3), c.Stats().Truncated)
}

func TestCloseFlushesAndIsIdempotent(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), FlushInterval: time.Hour})
	for _, l := range []string{"a", "b", "c"} {
		require.NoError(t, c.Log(msg(l, "stdout", time.Now())))
	}
	assert.Equal(t, 0, srv.calls())
	require.NoError(t, c.Close())
	assert.Equal(t, []string{"a", "b", "c"}, bodies(srv.records()))

	start := time.Now()
	require.NoError(t, c.Close())
	assert.Less(t, time.Since(start), 100*time.Millisecond)

	require.ErrorIs(t, c.Log(msg("late", "stdout", time.Now())), ErrClosed)
	require.ErrorIs(t, c.Log(partialMsg("late", "p", 1, false)), ErrClosed)
	assert.Equal(t, Stats{Received: 5, Exported: 3, Dropped: 2}, c.Stats())
}

func TestFlushInterval(t *testing.T) {
	srv := newFakeServer(t, nil)
	c := newTestClient(t, Config{Endpoint: srv.endpoint(), FlushInterval: 20 * time.Millisecond})
	require.NoError(t, c.Log(msg("tick", "stdout", time.Now())))
	assert.Eventually(t, func() bool { return srv.calls() == 1 }, 2*time.Second, 10*time.Millisecond)
	assert.Equal(t, uint64(1), c.Stats().Exported)
}

func TestNewClientValidation(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no endpoint":       {},
		"bad scheme":        {Endpoint: "ftp://127.0.0.1/v1/logs"},
		"no host":           {Endpoint: "http:///v1/logs"},
		"batch over 1 MB":   {Endpoint: "http://127.0.0.1:4318/v1/logs", MaxBatchBytes: 1 << 20},
		"batch too small":   {Endpoint: "http://127.0.0.1:4318/v1/logs", MaxBatchBytes: 1000},
		"negative duration": {Endpoint: "http://127.0.0.1:4318/v1/logs", Timeout: -time.Second},
		"negative size":     {Endpoint: "http://127.0.0.1:4318/v1/logs", MaxBufferBytes: -1},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewClient(cfg)
			require.Error(t, err)
		})
	}
}

func TestBackoffAndRetryAfter(t *testing.T) {
	assert.Equal(t, 100*time.Millisecond, backoff(0, 0))
	assert.Equal(t, 400*time.Millisecond, backoff(2, 0))
	assert.Equal(t, 5*time.Second, backoff(9, 0))
	assert.Equal(t, 2*time.Second, backoff(0, 2*time.Second))
	assert.Equal(t, 5*time.Second, backoff(0, time.Minute))

	assert.Equal(t, 3*time.Second, parseRetryAfter("3"))
	assert.Equal(t, time.Duration(0), parseRetryAfter(""))
	assert.Equal(t, time.Duration(0), parseRetryAfter("soon"))
	d := parseRetryAfter(time.Now().Add(10 * time.Second).UTC().Format(http.TimeFormat))
	assert.InDelta(t, float64(10*time.Second), float64(d), float64(2*time.Second))
}

func TestGarbageResponseBody(t *testing.T) {
	big := bytes.Repeat([]byte{0}, 2*maxResponseBytes)
	srv := newFakeServer(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(big)
	})
	c := newTestClient(t, Config{Endpoint: srv.endpoint()})
	require.NoError(t, c.Log(msg("x", "stdout", time.Now())))
	require.NoError(t, c.Close())
	assert.Equal(t, uint64(1), c.Stats().Exported)
}
