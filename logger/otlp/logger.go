// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/shim-loggers-for-containerd/debug"
	"github.com/aws/shim-loggers-for-containerd/logger"

	"github.com/containerd/containerd/v2/core/runtime/v2/logging"
	"github.com/docker/go-units"
)

// Main driver "otlp". The flags are registered in init.go and parsed in args.go
// (outside this package), with the keys below.

const (
	// DriverName is the name of the otlp log driver.
	DriverName = "otlp"
	// EndpointKey is the full OTLP/HTTP logs URL, for example http://127.0.0.1:4318/v1/logs.
	EndpointKey = "otlp-endpoint"
	// TimeoutKey is the timeout of one export request, for example 5s.
	TimeoutKey = "otlp-timeout"
	// MaxBatchRecordsKey is the maximum number of records in one request.
	MaxBatchRecordsKey = "otlp-max-batch-records"
	// MaxBatchBytesKey is the maximum size of one request, for example 900k.
	MaxBatchBytesKey = "otlp-max-batch-bytes"
	// FlushIntervalKey is the maximum wait before a partial batch is sent, for example 1s.
	FlushIntervalKey = "otlp-flush-interval"
	// MaxRetriesKey is the number of retries of a failed batch.
	MaxRetriesKey = "otlp-max-retries"
	// StatsFileKey is a file path; on exit the main driver writes its Stats there as JSON.
	StatsFileKey = "otlp-stats-file"
)

const (
	// exitBudget is the time the driver has after SIGTERM: containerd kills the logger
	// 12 s after SIGTERM (binaryIOProcTermTimeout), minus a margin of 1 s.
	exitBudget      = 10 * time.Second
	minCloseTimeout = 500 * time.Millisecond
)

// Args holds the raw flag values of the otlp main driver. Empty means the default.
type Args struct {
	Endpoint        string
	Timeout         string
	MaxBatchRecords string
	MaxBatchBytes   string
	FlushInterval   string
	MaxRetries      string
	StatsFile       string
}

// LoggerArgs stores global logger args, docker configs and otlp specific args.
type LoggerArgs struct {
	globalArgs    *logger.GlobalArgs
	dockerConfigs *logger.DockerConfigs
	args          *Args
}

// InitLogger initializes the input arguments.
func InitLogger(globalArgs *logger.GlobalArgs, dockerConfigs *logger.DockerConfigs, args *Args) *LoggerArgs {
	return &LoggerArgs{globalArgs: globalArgs, dockerConfigs: dockerConfigs, args: args}
}

// ConfigFromArgs builds a client Config from the raw flag values, with defaults.
func ConfigFromArgs(args *Args, containerID, containerName string, labels map[string]string) (Config, error) {
	cfg := Config{
		ContainerID:     containerID,
		ContainerName:   containerName,
		Labels:          labels,
		MaxPartialBytes: DefaultMaxPartialBytes,
		MaxBufferBytes:  DefaultMaxBufferBytes,
		CloseTimeout:    DefaultCloseTimeout,
	}
	if args == nil {
		return cfg, errors.New("otlp: no arguments")
	}
	cfg.Endpoint = strings.TrimSpace(args.Endpoint)
	if cfg.Endpoint == "" {
		return cfg, fmt.Errorf("otlp: %s is required", EndpointKey)
	}
	if err := validateEndpoint(cfg.Endpoint); err != nil {
		return cfg, err
	}
	var err error
	if cfg.Timeout, err = parseDuration(TimeoutKey, args.Timeout, DefaultTimeout); err != nil {
		return cfg, err
	}
	if cfg.FlushInterval, err = parseDuration(FlushIntervalKey, args.FlushInterval, DefaultFlushInterval); err != nil {
		return cfg, err
	}
	if cfg.MaxBatchRecords, err = parseInt(MaxBatchRecordsKey, args.MaxBatchRecords, DefaultMaxBatchRecords, 1); err != nil {
		return cfg, err
	}
	if cfg.MaxRetries, err = parseInt(MaxRetriesKey, args.MaxRetries, DefaultMaxRetries, 0); err != nil {
		return cfg, err
	}
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = -1 // Config treats 0 as the default.
	}
	cfg.MaxBatchBytes = DefaultMaxBatchBytes
	if v := strings.TrimSpace(args.MaxBatchBytes); v != "" {
		n, err := units.RAMInBytes(v)
		if err != nil {
			return cfg, fmt.Errorf("otlp: invalid %s %q: %w", MaxBatchBytesKey, v, err)
		}
		if n <= 0 || n > MaxRequestBytes {
			return cfg, fmt.Errorf("otlp: %s must be between 1 and %d bytes, got %d", MaxBatchBytesKey, MaxRequestBytes, n)
		}
		cfg.MaxBatchBytes = int(n)
	}
	return cfg, nil
}

func parseDuration(key, v string, def time.Duration) (time.Duration, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("otlp: invalid %s %q: %w", key, v, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("otlp: %s must be positive, got %s", key, v)
	}
	return d, nil
}

func parseInt(key, v string, def, minValue int) (int, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("otlp: invalid %s %q: %w", key, v, err)
	}
	if n < minValue {
		return 0, fmt.Errorf("otlp: %s must be at least %d, got %d", key, minValue, n)
	}
	return n, nil
}

// driverConfig is the client Config of the main driver. Log blocks when the buffer is
// full, like the other drivers in blocking mode; in non-blocking mode the ring buffer in
// front of the client drops instead. Close must end within the exit budget, after the
// cleanup sleep.
func (la *LoggerArgs) driverConfig() (Config, error) {
	var labels map[string]string
	if la.dockerConfigs != nil {
		labels = la.dockerConfigs.ContainerLabels
	}
	cfg, err := ConfigFromArgs(la.args, la.globalArgs.ContainerID, la.globalArgs.ContainerName, labels)
	if err != nil {
		return cfg, err
	}
	cfg.BlockWhenFull = true
	var cleanupTime time.Duration
	if la.globalArgs.CleanupTime != nil {
		cleanupTime = *la.globalArgs.CleanupTime
	}
	cfg.CloseTimeout = closeTimeout(cfg.CloseTimeout, cleanupTime, la.globalArgs.Mode == logger.NonBlockingMode)
	return cfg, nil
}

// closeTimeout is min(timeout, exitBudget - cleanupTime), minus the 1s sleep of the pipe
// readers in non-blocking mode, and at least minCloseTimeout.
func closeTimeout(timeout, cleanupTime time.Duration, nonBlocking bool) time.Duration {
	left := exitBudget - cleanupTime
	if nonBlocking {
		left -= time.Second
	}
	return max(min(timeout, left), minCloseTimeout)
}

// RunLogDriver initializes and starts the otlp logger.
// Errors with the log driver are logged but not returned to prevent container termination.
func (la *LoggerArgs) RunLogDriver(ctx context.Context, config *logging.Config, ready func() error) error {
	defer debug.DeferFuncForRunLogDriver()

	cfg, err := la.driverConfig()
	if err != nil {
		debug.ErrLogger = fmt.Errorf("unable to validate log options: %w", err)
		return debug.ErrLogger
	}
	client, err := NewClient(cfg)
	if err != nil {
		debug.ErrLogger = fmt.Errorf("unable to create otlp client: %w", err)
		return debug.ErrLogger
	}
	defer la.closeClient(client)
	// After SIGTERM, drop instead of blocking, so the driver exits within the budget.
	defer context.AfterFunc(ctx, client.stopBlocking)()

	info := logger.NewInfo(la.globalArgs.ContainerID, la.globalArgs.ContainerName)
	l, err := logger.NewLogger(
		logger.WithStdout(config.Stdout),
		logger.WithStderr(config.Stderr),
		logger.WithInfo(info),
		logger.WithStream(client),
	)
	if err != nil {
		debug.ErrLogger = fmt.Errorf("unable to create otlp driver: %w", err)
		return debug.ErrLogger
	}

	if la.globalArgs.Mode == logger.NonBlockingMode {
		debug.SendEventsToLog(logger.DaemonName, "Starting non-blocking mode driver", debug.INFO, 0)
		l = logger.NewBufferedLogger(l, logger.DefaultBufSizeInBytes, la.globalArgs.MaxBufferSize, la.globalArgs.ContainerID)
	}

	debug.SendEventsToLog(logger.DaemonName, "Starting otlp driver", debug.INFO, 0)
	if err := l.Start(ctx, la.globalArgs.CleanupTime, ready); err != nil {
		debug.ErrLogger = fmt.Errorf("failed to run otlp driver: %w", err)
		// Do not return the error: containerd would kill the shim and the container.
		return nil
	}
	debug.SendEventsToLog(logger.DaemonName, "Logging finished", debug.INFO, 0)
	return nil
}

// closeClient closes the client, logs its stats and writes them to the stats file. The
// file is also written before Close, so a snapshot survives if the logger is killed.
func (la *LoggerArgs) closeClient(client *Client) {
	statsFile := ""
	if la.args != nil {
		statsFile = la.args.StatsFile
	}
	if statsFile != "" {
		_ = writeStats(statsFile, client.Stats())
	}
	if err := client.Close(); err != nil {
		debug.SendEventsToLog(logger.DaemonName, err.Error(), debug.ERROR, 0)
	}
	stats := client.Stats()
	debug.SendEventsToLog(logger.DaemonName,
		fmt.Sprintf("otlp stats: received=%d exported=%d dropped=%d failed_batches=%d truncated=%d",
			stats.Received, stats.Exported, stats.Dropped, stats.FailedBatches, stats.Truncated),
		debug.INFO, 0)
	if statsFile == "" {
		return
	}
	if err := writeStats(statsFile, stats); err != nil {
		debug.SendEventsToLog(logger.DaemonName, err.Error(), debug.ERROR, 0)
	}
}

func writeStats(path string, stats Stats) error {
	data, err := json.Marshal(stats)
	if err != nil {
		return fmt.Errorf("otlp: unable to encode stats: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("otlp: unable to write stats file: %w", err)
	}
	return nil
}
