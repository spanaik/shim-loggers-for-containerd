// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build unit
// +build unit

package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/shim-loggers-for-containerd/logger"
	"github.com/aws/shim-loggers-for-containerd/logger/fluentd"
	"github.com/aws/shim-loggers-for-containerd/logger/otlp"

	dockerlogger "github.com/docker/docker/daemon/logger"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

const teeTestLabels = `{"com.amazonaws.ecs.task-arn":"arn:task","com.amazonaws.ecs.container-name":"app","other":"x"}`

// countingStream is a main stream that only counts lines.
type countingStream struct{ n atomic.Int64 }

func (c *countingStream) Log(*dockerlogger.Message) error {
	c.n.Add(1)
	return nil
}

// startTestTee builds the tee from the viper values set by the test and wraps a main
// stream with it, as NewLogger does.
func startTestTee(t *testing.T) (*logger.Tee, *countingStream, logger.Client) {
	t.Helper()
	args, err := getTeeArgs()
	require.NoError(t, err)
	cfg, err := newTeeConfig(&logger.GlobalArgs{ContainerID: testContainerID, ContainerName: testContainerName}, args, 2*time.Second)
	require.NoError(t, err)
	tee := logger.NewTee(cfg)
	mainStream := &countingStream{}
	l, err := logger.NewLogger(logger.WithStream(mainStream), logger.WithTee(tee))
	require.NoError(t, err)
	return tee, mainStream, l
}

func logTestLines(t *testing.T, c logger.Client, n, size int) {
	t.Helper()
	pad := strings.Repeat("p", max(0, size-11))
	for i := 0; i < n; i++ {
		msg := dockerlogger.NewMessage()
		msg.Line = append(msg.Line, fmt.Sprintf("line %05d %s", i, pad)...)
		msg.Source = "stdout"
		msg.Timestamp = time.Now()
		require.NoError(t, c.Log(msg))
	}
}

// listen starts a 127.0.0.1 listener that hands each connection to handle.
func listen(t *testing.T, handle func(net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				handle(conn)
			}()
		}
	}()
	return ln.Addr().String()
}

// TestGetTeeArgs tests the parsing and the defaults of the tee arguments.
func TestGetTeeArgs(t *testing.T) {
	defer viper.Reset()

	args, err := getTeeArgs()
	require.NoError(t, err)
	require.Equal(t, &teeArgs{}, args)

	viper.Set(teeLogDriverKey, fluentd.DriverName)
	viper.Set(teeLabelsKey, " a, ,b ")
	args, err = getTeeArgs()
	require.NoError(t, err)
	require.False(t, args.FluentdAsync)
	require.Equal(t, 1024*1024, args.MaxBufferSize)
	require.Equal(t, []string{"a", "b"}, args.LabelKeys)

	viper.Set(teeFluentdAsyncKey, "true")
	viper.Set(teeMaxBufferSizeKey, "64k")
	args, err = getTeeArgs()
	require.NoError(t, err)
	require.True(t, args.FluentdAsync)
	require.Equal(t, 64*1024, args.MaxBufferSize)

	viper.Set(teeFluentdAsyncKey, "maybe")
	_, err = getTeeArgs()
	require.Error(t, err)
	viper.Set(teeFluentdAsyncKey, "false")
	viper.Set(teeMaxBufferSizeKey, "lots")
	_, err = getTeeArgs()
	require.Error(t, err)
}

// TestTeeFluentdConfig tests the fluentd options of the tee in sync and async mode.
func TestTeeFluentdConfig(t *testing.T) {
	labels := map[string]string{"com.amazonaws.ecs.task-arn": "arn", "com.amazonaws.ecs.cluster": "c"}
	syncConfig := teeFluentdConfig(&teeArgs{FluentdAddress: "unix:///run/agent.sock"}, labels)
	require.Equal(t, map[string]string{
		"fluentd-address":              "unix:///run/agent.sock",
		"fluentd-async":                "false",
		"fluentd-sub-second-precision": "true",
		"fluentd-write-timeout":        "1s",
		"fluentd-max-retries":          "2",
		"fluentd-retry-wait":           "100ms",
		"labels":                       "com.amazonaws.ecs.cluster,com.amazonaws.ecs.task-arn",
	}, syncConfig)
	require.NoError(t, dockerlogger.ValidateLogOpts(fluentd.DriverName, syncConfig))

	async := teeFluentdConfig(&teeArgs{FluentdAsync: true}, nil)
	require.Equal(t, "true", async["fluentd-async"])
	require.Equal(t, "1024", async["fluentd-buffer-limit"])
	require.NotContains(t, async, "labels")
}

// TestTeeLabels tests the default ECS prefix and an explicit key list.
func TestTeeLabels(t *testing.T) {
	labels := map[string]string{"com.amazonaws.ecs.task-arn": "arn", "other": "x", "k": "v"}
	require.Equal(t, map[string]string{"com.amazonaws.ecs.task-arn": "arn"}, teeLabels(nil, labels))
	require.Equal(t, map[string]string{"k": "v"}, teeLabels([]string{"k", "missing"}, labels))
}

// TestNewTeeConfigErrors tests that bad tee arguments are found before the log driver starts.
func TestNewTeeConfigErrors(t *testing.T) {
	defer viper.Reset()
	globalArgs := &logger.GlobalArgs{ContainerID: testContainerID, ContainerName: testContainerName}
	for _, args := range []*teeArgs{
		{LogDriver: "syslog"},
		{LogDriver: otlp.DriverName},
		{LogDriver: fluentd.DriverName, FluentdAddress: "ftp://agent"},
	} {
		_, err := newTeeConfig(globalArgs, args, time.Second)
		require.Error(t, err, args.LogDriver)
	}
	viper.Set(ContainerLabelsKey, "not json")
	_, err := newTeeConfig(globalArgs, &teeArgs{LogDriver: fluentd.DriverName}, time.Second)
	require.Error(t, err)
}

// TestTeeFluentdSync tests the fluentd tee end to end in sync mode: the agent gets every
// line with the ECS labels, and the lines count as delivered.
func TestTeeFluentdSync(t *testing.T) {
	defer viper.Reset()
	var mu sync.Mutex
	var received bytes.Buffer
	addr := listen(t, func(conn net.Conn) {
		buf := make([]byte, 4096)
		for {
			n, err := conn.Read(buf)
			mu.Lock()
			received.Write(buf[:n])
			mu.Unlock()
			if err != nil {
				return
			}
		}
	})
	viper.Set(teeLogDriverKey, fluentd.DriverName)
	viper.Set(teeFluentdAddressKey, addr)
	viper.Set(ContainerLabelsKey, teeTestLabels)

	tee, mainStream, l := startTestTee(t)
	logTestLines(t, l, 3, 20)
	stats := tee.Close(2 * time.Second)

	require.Equal(t, int64(3), mainStream.n.Load())
	require.Equal(t, logger.TeeStats{Received: 3, Queued: 3, Delivered: 3}, stats)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return bytes.Contains(received.Bytes(), []byte("line 00002"))
	}, 2*time.Second, 10*time.Millisecond)
	mu.Lock()
	got := received.String()
	mu.Unlock()
	require.Contains(t, got, "line 00000")
	require.Contains(t, got, "com.amazonaws.ecs.task-arn")
	require.Contains(t, got, "arn:task")
	require.NotContains(t, got, "other")
}

// TestTeeFluentdDeadAgent tests that with no agent the main path stays fast, the tee
// queue fills, and the drops and failed creates are counted.
func TestTeeFluentdDeadAgent(t *testing.T) {
	defer viper.Reset()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	viper.Set(teeLogDriverKey, fluentd.DriverName)
	viper.Set(teeFluentdAddressKey, addr)
	viper.Set(teeMaxBufferSizeKey, "4k")

	tee, mainStream, l := startTestTee(t)
	start := time.Now()
	logTestLines(t, l, 1000, 100)
	require.Less(t, time.Since(start), time.Second)
	stats := tee.Close(2 * time.Second)

	require.Equal(t, int64(1000), mainStream.n.Load())
	require.Equal(t, uint64(1000), stats.Received)
	require.Equal(t, uint64(1000), stats.Queued+stats.Dropped)
	require.NotZero(t, stats.Dropped)
	require.Equal(t, stats.Queued, stats.Unflushed)
	require.GreaterOrEqual(t, stats.CreateFailures, uint64(1))
	require.Zero(t, stats.Delivered)
}

// TestTeeFluentdSlowAgent tests an agent that accepts but never reads: the sync tee
// blocks only its own goroutine, so the main path stays fast and the drops are counted.
func TestTeeFluentdSlowAgent(t *testing.T) {
	defer viper.Reset()
	// The connection is never read; the listener cleanup closes it.
	addr := listen(t, func(conn net.Conn) {
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetReadBuffer(1024)
		}
	})
	viper.Set(teeLogDriverKey, fluentd.DriverName)
	viper.Set(teeFluentdAddressKey, addr)
	viper.Set(teeMaxBufferSizeKey, "256k")

	tee, mainStream, l := startTestTee(t)
	start := time.Now()
	logTestLines(t, l, 3000, 8*1024)
	require.Less(t, time.Since(start), 3*time.Second)
	stats := tee.Close(500 * time.Millisecond)

	require.Equal(t, int64(3000), mainStream.n.Load())
	require.Equal(t, uint64(3000), stats.Queued+stats.Dropped)
	require.NotZero(t, stats.Dropped)
}

// TestTeeOTLPSecondaryStats tests the otlp tee end to end: the OTLP client counters are
// merged into the tee stats, and the copies count as posted, not delivered.
func TestTeeOTLPSecondaryStats(t *testing.T) {
	defer viper.Reset()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	viper.Set(teeLogDriverKey, otlp.DriverName)
	viper.Set(teeOTLPEndpointKey, server.URL+"/v1/logs")
	viper.Set(ContainerLabelsKey, teeTestLabels)

	tee, _, l := startTestTee(t)
	logTestLines(t, l, 3, 20)
	stats := tee.Close(2 * time.Second)

	require.Equal(t, uint64(3), stats.Posted)
	require.Zero(t, stats.Delivered)
	require.NotNil(t, stats.Secondary)
	require.Equal(t, logger.TeeSecondaryStats{Received: 3, Exported: 3}, *stats.Secondary)
}
