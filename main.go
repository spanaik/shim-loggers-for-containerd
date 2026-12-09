// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Package main denotes the entry of shim loggers for Containerd.
package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/shim-loggers-for-containerd/debug"
	"github.com/aws/shim-loggers-for-containerd/logger"
	"github.com/aws/shim-loggers-for-containerd/logger/awslogs"
	"github.com/aws/shim-loggers-for-containerd/logger/fluentd"
	"github.com/aws/shim-loggers-for-containerd/logger/jsonfile"
	"github.com/aws/shim-loggers-for-containerd/logger/otlp"
	"github.com/aws/shim-loggers-for-containerd/logger/splunk"

	"github.com/containerd/containerd/v2/core/runtime/v2/logging"
	dockerlogger "github.com/docker/docker/daemon/logger"
	dockerfluentd "github.com/docker/docker/daemon/logger/fluentd"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

const (
	// dockerLabelsOpt is the moby log option that lists the label keys added to each record.
	dockerLabelsOpt = "labels"
	// moby fluentd options that the shim fluentd driver does not expose.
	fluentdMaxRetriesOpt = "fluentd-max-retries"
	fluentdRetryWaitOpt  = "fluentd-retry-wait"

	// Fluentd options of the tee.
	teeFluentdMaxRetries       = 2
	teeFluentdRetryWait        = 100 * time.Millisecond
	teeFluentdWriteTimeout     = time.Second
	teeFluentdAsyncBufferLimit = 1024
)

func init() {
	initCommonLogOpts()
	initWindowsOpts()
	initDockerConfigOpts()
	initAWSLogsOpts()
	initFluentdOpts()
	initJSONFileOpts()
	initSplunkOpts()
	initOTLPOpts()
	initTeeOpts()
}

func main() {
	// Ensure that we don't panic or exit out without logging if there are issues parsing
	// flags. Those tend to be hard to debug.
	pflag.CommandLine.Init(logger.DaemonName, pflag.ContinueOnError)
	// pflag.Parse() will panic out if there are issues parsing flags. Using CommandLine.Parse()
	// gives us a chance to gracefully handle the error.
	if err := pflag.CommandLine.Parse(os.Args[1:]); err != nil {
		debug.SendEventsToLog(logger.DaemonName, err.Error(), debug.ERROR, 1)
		os.Exit(1)
	}
	if err := run(); err != nil {
		debug.SendEventsToLog(logger.DaemonName, err.Error(), debug.ERROR, 1)
		os.Exit(1)
	}
}

func run() error {
	if err := viper.BindPFlags(pflag.CommandLine); err != nil {
		return fmt.Errorf("unable to bind command line flags: %w", err)
	}

	globalArgs, err := getGlobalArgs()
	if err != nil {
		return fmt.Errorf("unable to get global arguments: %w", err)
	}

	// Read the Windows specific options and set the environment up accordingly
	if runtime.GOOS == "windows" {
		windowsArgs := getWindowsArgs()
		err = setWindowsEnv(windowsArgs.LogFileDir, globalArgs.ContainerName, windowsArgs.ProxyEnvVar)
		if err != nil {
			return fmt.Errorf("failed to set up Windows env with options: %w", err)
		}
		defer cleanWindowsEnv(windowsArgs.ProxyEnvVar)
	}

	debug.Verbose = viper.GetBool(verboseKey)
	if debug.Verbose {
		debug.SendEventsToLog(logger.DaemonName, "Using verbose mode", debug.INFO, 0)
		// If in Verbose mode, start a goroutine to catch os signal and print stack trace
		debug.StartStackTraceHandler()
	}
	// Set UID and/or GID of main goroutine/shim logger process if specified.
	// If you are building with go version includes the following commit, you only need
	// to call this once in main goroutine. Otherwise you need call this function in all
	// goroutines to let this syscall work properly.
	// Commit: https://github.com/golang/go/commit/d1b1145cace8b968307f9311ff611e4bb810710c
	// TODO: remove the above comment once the changes are released: https://go-review.googlesource.com/c/go/+/210639
	if err = logger.SetUIDAndGID(globalArgs.UID, globalArgs.GID); err != nil {
		return err
	}

	logDriver := globalArgs.LogDriver
	debug.SendEventsToLog(logger.DaemonName, "Driver: "+logDriver, debug.INFO, 0)
	switch logDriver {
	case awslogs.DriverName:
		if err := runAWSLogsDriver(globalArgs); err != nil {
			return fmt.Errorf("unable to run awslogs driver: %w", err)
		}
	case fluentd.DriverName:
		runFluentdDriver(globalArgs)
	case jsonfile.DriverName:
		if err := runJSONFileDriver(globalArgs); err != nil {
			return fmt.Errorf("unable to run json-file driver: %w", err)
		}
	case splunk.DriverName:
		if err := runSplunkDriver(globalArgs); err != nil {
			return fmt.Errorf("unable to run splunk driver: %w", err)
		}
	case otlp.DriverName:
		if err := runOTLPDriver(globalArgs); err != nil {
			return fmt.Errorf("unable to run otlp driver: %w", err)
		}
	default:
		return fmt.Errorf("unknown log driver: %s", logDriver)
	}

	return nil
}

func runAWSLogsDriver(globalArgs *logger.GlobalArgs) error {
	args, err := getAWSLogsArgs()
	if err != nil {
		return fmt.Errorf("unable to get awslogs specified arguments: %w", err)
	}
	globalArgs.Tee = newTee(globalArgs)
	loggerArgs := awslogs.InitLogger(globalArgs, args)
	runWithTee(globalArgs, loggerArgs.RunLogDriver)

	return nil
}

func runFluentdDriver(globalArgs *logger.GlobalArgs) {
	args := getFluentdArgs()
	globalArgs.Tee = newTee(globalArgs)
	loggerArgs := fluentd.InitLogger(globalArgs, containerLabelsOnly(), args)
	runWithTee(globalArgs, loggerArgs.RunLogDriver)
}

func runJSONFileDriver(globalArgs *logger.GlobalArgs) error {
	args, err := getJSONFileArgs()
	if err != nil {
		return fmt.Errorf("unable to get json-file specified arguments: %w", err)
	}
	globalArgs.Tee = newTee(globalArgs)
	loggerArgs := jsonfile.InitLogger(globalArgs, containerLabelsOnly(), args)
	runWithTee(globalArgs, loggerArgs.RunLogDriver)

	return nil
}

func runSplunkDriver(globalArgs *logger.GlobalArgs) error {
	dockerConfigs, err := getDockerConfigs()
	if err != nil {
		return fmt.Errorf("unable to get docker config arguments: %w", err)
	}

	args, err := getSplunkArgs()
	if err != nil {
		return fmt.Errorf("unable to get splunk specified arguments: %w", err)
	}

	globalArgs.Tee = newTee(globalArgs)
	loggerArgs := splunk.InitLogger(globalArgs, dockerConfigs, args)
	runWithTee(globalArgs, loggerArgs.RunLogDriver)

	return nil
}

func runOTLPDriver(globalArgs *logger.GlobalArgs) error {
	dockerConfigs, err := getDockerConfigs()
	if err != nil {
		return fmt.Errorf("unable to get docker config arguments: %w", err)
	}

	loggerArgs := otlp.InitLogger(globalArgs, dockerConfigs, getOTLPArgs())
	logging.Run(loggerArgs.RunLogDriver)

	return nil
}

// containerLabelsOnly returns docker configs with only the container labels, for the
// drivers that did not read docker configs before. It does not fetch the container env,
// and a bad labels value is logged and ignored, so these drivers start as before.
func containerLabelsOnly() *logger.DockerConfigs {
	labels, err := getContainerLabels()
	if err != nil {
		debug.SendEventsToLog(logger.DaemonName, "Ignoring container labels: "+err.Error(), debug.ERROR, 0)
		labels = map[string]string{}
	}
	return &logger.DockerConfigs{ContainerLabels: labels}
}

// newTee builds the tee from the tee arguments. It returns nil if no tee is asked for, or
// if the tee arguments are invalid; then the log driver runs without the tee. The second
// output is created later in the tee goroutine, so nothing here dials or delays ready().
func newTee(globalArgs *logger.GlobalArgs) *logger.Tee {
	args, err := getTeeArgs()
	if err == nil && args.LogDriver == "" {
		return nil
	}
	var cfg logger.TeeConfig
	if err == nil {
		cfg, err = newTeeConfig(globalArgs, args, teeCloseTimeout(globalArgs))
	}
	if err != nil {
		debug.SendEventsToLog(logger.DaemonName, "Running without the tee: "+err.Error(), debug.ERROR, 0)
		return nil
	}
	debug.SendEventsToLog(logger.DaemonName, "Tee driver: "+args.LogDriver, debug.INFO, 0)
	return logger.NewTee(cfg)
}

// newTeeConfig checks the tee arguments and returns the tee config. Its NewOutput
// creates the second output.
func newTeeConfig(globalArgs *logger.GlobalArgs, args *teeArgs, closeTimeout time.Duration) (logger.TeeConfig, error) {
	cfg := logger.TeeConfig{MaxBufferBytes: args.MaxBufferSize, StatsFile: args.StatsFile}
	containerLabels, err := getContainerLabels()
	if err != nil {
		return cfg, fmt.Errorf("unable to parse container labels: %w", err)
	}
	labels := teeLabels(args.LabelKeys, containerLabels)

	switch args.LogDriver {
	case fluentd.DriverName:
		config := teeFluentdConfig(args, labels)
		if err := dockerlogger.ValidateLogOpts(fluentd.DriverName, config); err != nil {
			return cfg, fmt.Errorf("invalid tee fluentd options: %w", err)
		}
		info := logger.NewInfo(globalArgs.ContainerID, globalArgs.ContainerName, logger.WithConfig(config))
		info.ContainerLabels = containerLabels
		cfg.Async = args.FluentdAsync
		cfg.NewOutput = func() (logger.TeeOutput, error) {
			stream, err := dockerfluentd.New(*info)
			if err != nil {
				return nil, fmt.Errorf("unable to create tee fluentd output: %w", err)
			}
			return stream, nil
		}
	case otlp.DriverName:
		if args.OTLPEndpoint == "" {
			return cfg, errors.New(teeOTLPEndpointKey + " is required")
		}
		otlpConfig := otlp.Config{
			Endpoint:       args.OTLPEndpoint,
			ContainerID:    globalArgs.ContainerID,
			ContainerName:  globalArgs.ContainerName,
			Labels:         labels,
			MaxBufferBytes: args.MaxBufferSize,
			// Block in the tee goroutine, so the tee queue absorbs bursts and counts the drops.
			BlockWhenFull: true,
			// Leave the tee time to read the client counters after Close.
			CloseTimeout: closeTimeout * 4 / 5,
		}
		cfg.Async = true
		cfg.NewOutput = func() (logger.TeeOutput, error) {
			client, err := otlp.NewClient(otlpConfig)
			if err != nil {
				return nil, fmt.Errorf("unable to create tee otlp output: %w", err)
			}
			return otlpTeeOutput{client}, nil
		}
	default:
		return cfg, fmt.Errorf("unknown tee log driver: %s", args.LogDriver)
	}
	return cfg, nil
}

// teeFluentdConfig returns the moby fluentd options of the tee. In sync mode (the
// default) a dead or slow agent blocks only the tee goroutine for a short time per copy,
// so the tee queue fills and its drops are counted. In async mode fluent-logger keeps its
// own buffer, bounded here to a small number of records, and drops it on Close.
func teeFluentdConfig(args *teeArgs, labels map[string]string) map[string]string {
	config := map[string]string{
		fluentd.AddressKey:            args.FluentdAddress,
		fluentd.AsyncConnectKey:       strconv.FormatBool(args.FluentdAsync),
		fluentd.SubsecondPrecisionKey: "true",
		fluentd.WriteTimeoutKey:       teeFluentdWriteTimeout.String(),
		fluentdMaxRetriesOpt:          strconv.Itoa(teeFluentdMaxRetries),
		fluentdRetryWaitOpt:           teeFluentdRetryWait.String(),
	}
	if args.FluentdAsync {
		config[fluentd.BufferLimitKey] = strconv.Itoa(teeFluentdAsyncBufferLimit)
	}
	if len(labels) > 0 {
		config[dockerLabelsOpt] = strings.Join(slices.Sorted(maps.Keys(labels)), ",")
	}
	return config
}

// otlpTeeOutput adds the counters of the OTLP client to the tee stats.
type otlpTeeOutput struct {
	*otlp.Client
}

// SecondaryStats returns the counters of the OTLP client.
func (o otlpTeeOutput) SecondaryStats() logger.TeeSecondaryStats {
	s := o.Stats()
	return logger.TeeSecondaryStats{
		Received:      s.Received,
		Exported:      s.Exported,
		Dropped:       s.Dropped,
		FailedBatches: s.FailedBatches,
		Truncated:     s.Truncated,
	}
}

// teeLabels picks the labels copied into the tee output: the given keys, or by default
// every label whose key starts with com.amazonaws.ecs.
func teeLabels(keys []string, containerLabels map[string]string) map[string]string {
	labels := make(map[string]string)
	if len(keys) == 0 {
		for k, v := range containerLabels {
			if strings.HasPrefix(k, defaultTeeLabelPrefix) {
				labels[k] = v
			}
		}
		return labels
	}
	for _, k := range keys {
		if v, ok := containerLabels[k]; ok {
			labels[k] = v
		}
	}
	return labels
}

func teeCloseTimeout(globalArgs *logger.GlobalArgs) time.Duration {
	return logger.TeeCloseTimeout(globalArgs.CleanupTime, globalArgs.Mode == logger.NonBlockingMode)
}

// runWithTee runs the log driver and then closes the tee, if any. The driver returns
// only after Start has returned, and Start returns only after every line went to the
// stream: in blocking mode both pipe readers are done, in non-blocking mode the ring
// buffer has been flushed. logging.Run exits the process right after the driver
// returns, so this is the last point where the tee can flush.
func runWithTee(globalArgs *logger.GlobalArgs, fn logging.LoggerFunc) {
	tee := globalArgs.Tee
	if tee == nil {
		logging.Run(fn)
		return
	}
	timeout := teeCloseTimeout(globalArgs)
	logging.Run(func(ctx context.Context, config *logging.Config, ready func() error) error {
		err := fn(ctx, config, ready)
		tee.Close(timeout)
		return err
	})
}

// setWindowsEnv reads the Windows options and sets them up.
func setWindowsEnv(logDir, containerName, proxyEnvVar string) error {
	if logDir != "" {
		err := debug.SetLogFilePath(logDir, containerName)
		if err != nil {
			// Will include an error line if log-file-dir option is set for non-Windows in logs.
			// Will ignore and continue to log with journald.
			debug.SendEventsToLog(logger.DaemonName, err.Error(), debug.ERROR, 1)
			return err
		}
	}
	// proxyEnvVar will set the HTTP_PROXY and HTTPS_PROXY environment variables.
	if proxyEnvVar != "" {
		err := os.Setenv("HTTP_PROXY", proxyEnvVar)
		if err != nil {
			return err
		}
		err = os.Setenv("HTTPS_PROXY", proxyEnvVar)
		if err != nil {
			return err
		}
	}
	return nil
}

// cleanWindowsEnv flushes the file logs for Windows and unsets the proxy env variables.
func cleanWindowsEnv(proxyEnvVar string) {
	debug.FlushLog()
	if proxyEnvVar != "" {
		os.Unsetenv("HTTP_PROXY")  //nolint:errcheck // unset env
		os.Unsetenv("HTTPS_PROXY") //nolint:errcheck // unset env
	}
}
