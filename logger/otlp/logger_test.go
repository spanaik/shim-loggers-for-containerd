// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/shim-loggers-for-containerd/debug"
	"github.com/aws/shim-loggers-for-containerd/logger"

	"github.com/containerd/containerd/v2/core/runtime/v2/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testEndpoint = "http://127.0.0.1:4318/v1/logs"

func TestConfigFromArgsDefaults(t *testing.T) {
	labels := map[string]string{"a": "b"}
	cfg, err := ConfigFromArgs(&Args{Endpoint: testEndpoint}, "cid", "name", labels)
	require.NoError(t, err)
	assert.Equal(t, Config{
		Endpoint:        testEndpoint,
		ContainerID:     "cid",
		ContainerName:   "name",
		Labels:          labels,
		Timeout:         5 * time.Second,
		MaxBatchRecords: 512,
		MaxBatchBytes:   900 * 1024,
		FlushInterval:   time.Second,
		MaxRetries:      3,
		MaxPartialBytes: 1024 * 1024,
		MaxBufferBytes:  4 * 1024 * 1024,
		CloseTimeout:    5 * time.Second,
	}, cfg)
}

func TestConfigFromArgsValues(t *testing.T) {
	cfg, err := ConfigFromArgs(&Args{
		Endpoint:        "https://collector.example:4318/v1/logs",
		Timeout:         "2s",
		MaxBatchRecords: "100",
		MaxBatchBytes:   "500k",
		FlushInterval:   "250ms",
		MaxRetries:      "0",
	}, "", "", nil)
	require.NoError(t, err)
	assert.Equal(t, 2*time.Second, cfg.Timeout)
	assert.Equal(t, 100, cfg.MaxBatchRecords)
	assert.Equal(t, 500*1024, cfg.MaxBatchBytes)
	assert.Equal(t, 250*time.Millisecond, cfg.FlushInterval)
	// "0" means no retries, which Config spells as a negative value.
	assert.Equal(t, -1, cfg.MaxRetries)
	resolved, err := withDefaults(cfg)
	require.NoError(t, err)
	assert.Equal(t, 0, resolved.MaxRetries)
}

func TestConfigFromArgsErrors(t *testing.T) {
	for name, args := range map[string]*Args{
		"nil args":            nil,
		"no endpoint":         {},
		"bad scheme":          {Endpoint: "unix:///run/otel.sock"},
		"no host":             {Endpoint: "http://"},
		"bad timeout":         {Endpoint: testEndpoint, Timeout: "5"},
		"zero flush interval": {Endpoint: testEndpoint, FlushInterval: "0s"},
		"bad records":         {Endpoint: testEndpoint, MaxBatchRecords: "many"},
		"zero records":        {Endpoint: testEndpoint, MaxBatchRecords: "0"},
		"bad bytes":           {Endpoint: testEndpoint, MaxBatchBytes: "big"},
		"bytes over 1 MB":     {Endpoint: testEndpoint, MaxBatchBytes: "1m"},
		"negative retries":    {Endpoint: testEndpoint, MaxRetries: "-1"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ConfigFromArgs(args, "", "", nil)
			require.Error(t, err)
		})
	}
}

func TestCloseTimeoutBudget(t *testing.T) {
	for _, tc := range []struct {
		timeout, cleanup time.Duration
		nonBlocking      bool
		want             time.Duration
	}{
		{5 * time.Second, 5 * time.Second, false, 5 * time.Second},
		{5 * time.Second, 5 * time.Second, true, 4 * time.Second},
		{5 * time.Second, 8 * time.Second, false, 2 * time.Second},
		{5 * time.Second, 0, false, 5 * time.Second},
		{20 * time.Second, 0, false, 10 * time.Second},
		{5 * time.Second, 9700 * time.Millisecond, false, 500 * time.Millisecond},
		{5 * time.Second, 30 * time.Second, false, 500 * time.Millisecond},
	} {
		assert.Equal(t, tc.want, closeTimeout(tc.timeout, tc.cleanup, tc.nonBlocking), "timeout %s, cleanup %s, non-blocking %v", tc.timeout, tc.cleanup, tc.nonBlocking)
	}
}

func TestDriverConfig(t *testing.T) {
	cleanup := 8 * time.Second
	labels := map[string]string{"com.amazonaws.ecs.cluster": "c1"}
	la := InitLogger(&logger.GlobalArgs{ContainerID: "cid", ContainerName: "web", CleanupTime: &cleanup},
		&logger.DockerConfigs{ContainerLabels: labels}, &Args{Endpoint: testEndpoint})
	cfg, err := la.driverConfig()
	require.NoError(t, err)
	assert.True(t, cfg.BlockWhenFull)
	assert.Equal(t, 2*time.Second, cfg.CloseTimeout) // 10s budget - 8s cleanup
	assert.Equal(t, labels, cfg.Labels)
	assert.Equal(t, "cid", cfg.ContainerID)
}

func TestRunLogDriverInvalidArgs(t *testing.T) {
	t.Cleanup(func() { debug.ErrLogger = nil })
	cleanup := time.Millisecond
	la := InitLogger(&logger.GlobalArgs{CleanupTime: &cleanup}, nil, &Args{Endpoint: "ftp://x"})
	err := la.RunLogDriver(context.Background(), &logging.Config{}, func() error { return nil })
	require.Error(t, err)
}

func TestRunLogDriver(t *testing.T) {
	for _, mode := range []string{"blocking", logger.NonBlockingMode} {
		t.Run(mode, func(t *testing.T) {
			srv := newFakeServer(t, nil)
			statsFile := filepath.Join(t.TempDir(), "stats.json")
			cleanup := 10 * time.Millisecond
			la := InitLogger(
				&logger.GlobalArgs{
					ContainerID: "cid", ContainerName: "web", LogDriver: DriverName,
					Mode: mode, MaxBufferSize: 1 << 20, CleanupTime: &cleanup,
				},
				&logger.DockerConfigs{ContainerLabels: map[string]string{"com.amazonaws.ecs.cluster": "c1"}},
				&Args{Endpoint: srv.endpoint(), FlushInterval: "20ms", StatsFile: statsFile},
			)

			stdoutR, stdoutW := io.Pipe()
			stderrR, stderrW := io.Pipe()
			long := strings.Repeat("L", 40*1024) // over 16 KB: split into partial messages
			go func() {
				_, _ = io.WriteString(stdoutW, "out1\n"+long+"\nout2\n")
				_, _ = io.WriteString(stderrW, "err1\n")
				// Close the pipes once the lines are exported.
				for deadline := time.Now().Add(5 * time.Second); len(srv.records()) < 4 && time.Now().Before(deadline); {
					time.Sleep(10 * time.Millisecond)
				}
				_ = stdoutW.Close()
				_ = stderrW.Close()
			}()

			ready := false
			err := la.RunLogDriver(context.Background(), &logging.Config{Stdout: stdoutR, Stderr: stderrR},
				func() error { ready = true; return nil })
			require.NoError(t, err)
			assert.True(t, ready)

			var stdout, stderr []string
			for _, r := range srv.records() {
				switch attrMap(r.GetAttributes())[AttrIOStream] {
				case "stdout":
					stdout = append(stdout, r.GetBody().GetStringValue())
				case "stderr":
					stderr = append(stderr, r.GetBody().GetStringValue())
				}
			}
			assert.Equal(t, []string{"out1", long, "out2"}, stdout)
			assert.Equal(t, []string{"err1"}, stderr)
			res := attrMap(srv.requests()[0].GetResourceLogs()[0].GetResource().GetAttributes())
			assert.Equal(t, map[string]any{"container.id": "cid", "container.name": "web", "aws.ecs.cluster.name": "c1"}, res)

			data, err := os.ReadFile(statsFile)
			require.NoError(t, err)
			var stats Stats
			require.NoError(t, json.Unmarshal(data, &stats))
			assert.Equal(t, uint64(4), stats.Exported)
			assert.Equal(t, uint64(0), stats.Dropped)
			assert.GreaterOrEqual(t, stats.Received, uint64(6)) // the long line arrives in 3 parts
		})
	}
}

func TestRunLogDriverNoDropsUnderLoad(t *testing.T) {
	srv := newFakeServer(t, nil)
	cleanup := time.Millisecond
	la := InitLogger(&logger.GlobalArgs{ContainerID: "cid", CleanupTime: &cleanup}, nil, &Args{Endpoint: srv.endpoint()})

	const small, big = 20000, 200
	stdoutR, stdoutW := io.Pipe()
	stderrR, stderrW := io.Pipe()
	go func() {
		line := strings.Repeat("s", 99) + "\n"
		for range small {
			_, _ = io.WriteString(stdoutW, line)
		}
		_ = stdoutW.Close()
	}()
	go func() {
		line := strings.Repeat("B", 64*1024-1) + "\n"
		for range big {
			_, _ = io.WriteString(stderrW, line)
		}
		_ = stderrW.Close()
	}()
	require.NoError(t, la.RunLogDriver(context.Background(), &logging.Config{Stdout: stdoutR, Stderr: stderrR},
		func() error { return nil }))

	assert.Equal(t, small+big, len(srv.records()))
}
