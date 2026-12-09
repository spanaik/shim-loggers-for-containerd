// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"time"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"

	"github.com/aws/shim-loggers-for-containerd/logger/awslogs"
	"github.com/aws/shim-loggers-for-containerd/logger/fluentd"
	"github.com/aws/shim-loggers-for-containerd/logger/jsonfile"
	"github.com/aws/shim-loggers-for-containerd/logger/otlp"
	"github.com/aws/shim-loggers-for-containerd/logger/splunk"
)

const (
	// Container options.
	containerIDKey   = "container-id"
	containerNameKey = "container-name"

	// Mode and buffer size options.
	modeKey          = "mode"
	maxBufferSizeKey = "max-buffer-size"

	// LogDriver options.
	logDriverTypeKey = "log-driver"

	// Verbose mode option.
	verboseKey = "verbose"

	// UID/GID option.
	uidKey = "uid"
	gidKey = "gid"

	// cleanup time option.
	cleanupTimeKey = "cleanup-time"

	// docker config options.

	// ContainerImageIDKey represents the key for the container's image ID.
	ContainerImageIDKey = "container-image-id"
	// ContainerImageNameKey represents the key for the container's image name.
	ContainerImageNameKey = "container-image-name"
	// ContainerEnvKey represents the key for the container's environment variables.
	ContainerEnvKey = "container-env"

	// ContainerEnvEndpointKey denotes the endpoint URL to fetch container environment variables.
	ContainerEnvEndpointKey = "container-env-endpoint"
	// ContainerLabelsKey represents the key for the container's labels.
	ContainerLabelsKey = "container-labels"

	// Windows config options.

	// ProxyEnvVarKey represents the key for the proxy environment variable on Windows.
	ProxyEnvVarKey = "proxy-variable"
	// LogFileDirKey represents the key for the directory where log files are stored on Windows.
	LogFileDirKey = "log-file-dir"

	// Tee options. The tee sends a copy of every log line to a second output.
	teeLogDriverKey      = "tee-log-driver"
	teeFluentdAddressKey = "tee-fluentd-address"
	teeFluentdAsyncKey   = "tee-fluentd-async"
	teeOTLPEndpointKey   = "tee-otlp-endpoint"
	teeMaxBufferSizeKey  = "tee-max-buffer-size"
	teeLabelsKey         = "tee-labels"
	teeStatsFileKey      = "tee-stats-file"
)

// initCommonLogOpts initialize common options that get used by any log drivers.
func initCommonLogOpts() {
	// container info
	pflag.String(containerIDKey, "", "Id of the container")
	pflag.String(containerNameKey, "", "Name of the container")

	// log driver options
	pflag.String(logDriverTypeKey, "", "`awslogs`, `fluentd`, `json-file`, `otlp`, or `splunk`")

	// mode options
	pflag.String(modeKey, "", "Whether the writer is blocked or not blocked")
	pflag.String(maxBufferSizeKey, "", "The size of intermediate buffer for non-blocking mode")

	// verbose mode option
	pflag.Bool(verboseKey, false, "If set, then more logs will be printed for debugging")

	// set uid/gid option
	pflag.Int(uidKey, -1, "Customized uid for all the goroutines in shim logger process")
	pflag.Int(gidKey, -1, "Customized gid for all the goroutines in shim logger process")

	// cleanup time option
	pflag.String(cleanupTimeKey, "5s", "Cleanup time after pipes are closed, default to 5 seconds")
}

// initDockerConfigOpts initialize the docker configuration variables for the container.
func initDockerConfigOpts() {
	pflag.String(ContainerImageIDKey, "", "Image id of the container")
	pflag.String(ContainerImageNameKey, "", "Image name of the container")
	pflag.String(ContainerEnvKey, "", "Environment variables of the container")
	pflag.String(ContainerEnvEndpointKey, "", "Endpoint URL to fetch container environment variables.")
	pflag.String(ContainerLabelsKey, "", "Labels of the container")
}

// initWindowsOpts initialize the Windows specific options.
func initWindowsOpts() {
	// Optional proxy environment variable
	pflag.String(ProxyEnvVarKey, "", "Set `HTTP_PROXY` and `HTTPS_PROXY` environment variable")
	// Optional file log directory
	pflag.String(LogFileDirKey, "", "The log file dir will be used to set the path for debug log files for Windows")
}

// initTeeOpts initialize the options of the tee, which copies every log line to a second output.
func initTeeOpts() {
	pflag.String(teeLogDriverKey, "", "Second output that gets a copy of every log line: fluentd or otlp. Empty disables the tee")
	pflag.String(teeFluentdAddressKey, "", "The address of the tee Fluentd daemon, unix:///path or host:port")
	// A string, not a bool flag: containerd passes log URI values as separate args, so a bool flag cannot be set to false.
	pflag.String(teeFluentdAsyncKey, "false", "If the tee Fluentd output buffers in fluent-logger and sends in background (true or false). "+
		"Default false: the tee writes synchronously from its own goroutine, so drops are counted in the tee queue")
	pflag.String(teeOTLPEndpointKey, "", "The OTLP/HTTP logs URL of the tee, e.g. http://127.0.0.1:4318/v1/logs")
	pflag.String(teeMaxBufferSizeKey, defaultMaxBufferSize, "The size of the tee queue; copies are dropped when it is full")
	pflag.String(teeLabelsKey, "", "Comma-separated label keys copied into the tee output. "+
		"Default: every label whose key starts with "+defaultTeeLabelPrefix)
	pflag.String(teeStatsFileKey, "", "File where the tee writes its counters as JSON when it closes")
}

// initOTLPOpts initialize otlp driver specified options.
func initOTLPOpts() {
	pflag.String(otlp.EndpointKey, "", "The OTLP/HTTP logs URL, e.g. http://127.0.0.1:4318/v1/logs")
	pflag.String(otlp.TimeoutKey, "", "The timeout of one export request, e.g. 5s")
	pflag.String(otlp.MaxBatchRecordsKey, "", "The maximum number of log records in one export request")
	pflag.String(otlp.MaxBatchBytesKey, "", "The maximum size of one export request, e.g. 900k")
	pflag.String(otlp.FlushIntervalKey, "", "The maximum wait before a partial batch is sent, e.g. 1s")
	pflag.String(otlp.MaxRetriesKey, "", "The number of retries of a failed export request")
	pflag.String(otlp.StatsFileKey, "", "A file path; on exit the otlp driver writes its stats there as JSON")
}

// initAWSLogsOpts initialize awslogs driver specified options.
func initAWSLogsOpts() {
	pflag.String(awslogs.GroupKey, "", "The CloudWatch log group to use")
	pflag.String(awslogs.RegionKey, "", "The CloudWatch region to use")
	pflag.String(awslogs.StreamKey, "", "The CloudWatch log stream to use")
	pflag.String(awslogs.CreateGroupKey, "false", "Is this a new group that needs to be created?")
	pflag.String(awslogs.CreateStreamKey, "True", "Is this a new stream that needs to be created?")
	pflag.String(awslogs.CredentialsEndpointKey, "", "The endpoint for iam credentials")
	pflag.String(awslogs.MultilinePatternKey, "", "Support multiline pattern for debug")
	pflag.String(awslogs.DatetimeFormatKey, "", "Multiline pattern in strftime format")
	pflag.String(awslogs.EndpointKey, "", "The CloudWatch endpoint to use")
	pflag.String(awslogs.LogFormatKey, "", "Explicitly set the json/emf header for PutLogEvents")
}

// initFluentdOpts initialize fluentd driver specified options.
func initFluentdOpts() {
	pflag.String(fluentd.AddressKey, "", "The address connected to Fluentd daemon")
	pflag.Bool(fluentd.AsyncConnectKey, false, "If connecting Fluentd daemon in background")
	pflag.Bool(fluentd.SubsecondPrecisionKey, true, "Ensures event logs are generated in nanosecond resolution.")
	pflag.Int(fluentd.BufferLimitKey, -1, "The number of events buffered on the memory")
	pflag.String(fluentd.FluentdTagKey, "", "The tag used to identify log messages")
	pflag.Duration(fluentd.WriteTimeoutKey, 5*time.Second, "Write timeout value for Fluentd writes")
	pflag.String(fluentd.FluentdLabelsKey, "", "Comma-separated list of label keys to include in each Fluentd record.")
}

// initSplunkOpts initialize splunk driver specified options.
// Argument usage taken from https://docs.docker.com/config/containers/logging/splunk/.
func initSplunkOpts() {
	pflag.String(splunk.TokenKey, "", "Splunk HTTP Event Collector token.")
	pflag.String(splunk.TokenEndpointKey, "", "Endpoint URL to fetch Splunk token.")
	// Bind environment variable to the token flag for secure credential passing.
	// Error is discarded because BindEnv only fails when called with no arguments,
	// which will never happen here.
	_ = viper.BindEnv(splunk.TokenKey, splunk.TokenEnvKey)
	pflag.String(splunk.URLKey, "", "Path to your Splunk Enterprise, self-service Splunk Cloud instance, "+
		"or Splunk Cloud managed cluster (including port and scheme used by HTTP Event Collector).")
	pflag.String(splunk.SourceKey, "", "Event source.")
	pflag.String(splunk.SourcetypeKey, "", "Event source type.")
	pflag.String(splunk.IndexKey, "", "Event index.")
	pflag.String(splunk.CapathKey, "", "Path to root certificate.")
	pflag.String(splunk.CanameKey, "", "Name to use for validating server certificate; by default the hostname of the splunk-url is used.")
	pflag.String(splunk.InsecureskipverifyKey, "", "Ignore server certificate validation.")
	pflag.String(splunk.FormatKey, "", "Message format. Can be inline, json or raw. Defaults to inline.")
	pflag.String(splunk.VerifyConnectionKey, "", "Verify on start, that docker can connect to Splunk server. "+
		"Defaults to true.")
	pflag.String(splunk.GzipKey, "", "Enable/disable gzip compression to send events to Splunk Enterprise "+
		"or Splunk Cloud instance. Defaults to false.")
	pflag.String(splunk.GzipLevelKey, "", "Set compression level for gzip. Valid values are -1 (default), "+
		"0 (no compression), 1 (best speed) ... 9 (best compression). Defaults to DefaultCompression.")
	pflag.String(splunk.SplunkTagKey, "", "Specify tag for message, which interpret some markup.")
	pflag.String(splunk.LabelsKey, "", "Comma-separated list of keys of labels, which should be included "+
		"in message, if these labels are specified for container.")
	pflag.String(splunk.EnvKey, "", "Comma-separated list of keys of environment variables, which should be "+
		"included in message, if these variables are specified for container.")
	pflag.String(splunk.EnvRegexKey, "", "Similar to and compatible with env. A regular expression to "+
		"match logging-related environment variables. Used for advanced log tag options.")
}

// initJSONFileOpts initialize json-file driver specified options.
// Argument usage taken from https://docs.docker.com/engine/logging/drivers/json-file/.
func initJSONFileOpts() {
	pflag.String(jsonfile.LogPathKey, "", "Path to the per-container output file. The directory must already exist on the host.")
	pflag.String(jsonfile.MaxSizeKey, "", "Maximum size of the log file before it is rolled, e.g., \"10m\". Forwarded to moby as-is.")
	pflag.String(jsonfile.MaxFileKey, "", "Maximum number of log files that can be present, e.g., \"5\". Forwarded to moby as-is.")
	pflag.String(jsonfile.CompressKey, "",
		"Whether to gzip-compress rotated log files. Default false. Requires max-file>=2 and max-size set if true.")
	pflag.String(jsonfile.JSONFileLabelsKey, "", "Comma-separated list of label keys to include in the log envelope.")
	pflag.String(jsonfile.JSONFileLabelsRegexKey, "", "Regex matching label keys to include in the log envelope.")
	pflag.String(jsonfile.JSONFileEnvKey, "", "Comma-separated list of env var keys to include in the log envelope.")
	pflag.String(jsonfile.JSONFileEnvRegexKey, "", "Regex matching env var keys to include in the log envelope.")
	pflag.String(jsonfile.JSONFileTagKey, "", "Tag template for the log envelope (e.g., \"{{.ImageName}}/{{.ID}}\").")
}
