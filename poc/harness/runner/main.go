// Command runner runs one container through the local containerd with
// shim-loggers-for-containerd as its log output (binary:// log URI), and prints one
// JSON result line.
//
// It must run as root (the containerd socket is root-only). It only ever touches
// one containerd namespace, which must start with "shimtee" (Docker uses "moby",
// Kubernetes "k8s.io"; both are refused).
//
// Run lifecycle:
//
//	pull/unpack the image once -> create container + fresh snapshot -> create task
//	(containerd starts the shim logger here) -> start -> wait for exit -> wait until
//	the shim logger has drained the container pipes -> delete task (containerd
//	closes the pipes, sends SIGTERM to the shim logger and waits for it, up to 12 s)
//	-> delete container + snapshot.
//
// While the task exists, the shim logger process (found in /proc by its argv:
// argv[0] == --shim and "--container-id <id>") is sampled every --sample-interval
// for CPU time (utime+stime) and RSS (VmRSS/VmHWM).
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/containerd/containerd/v2/defaults"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/containerd/v2/pkg/oci"
	"github.com/containerd/errdefs"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"
)

const (
	defaultImage     = "public.ecr.aws/docker/library/ubuntu:latest"
	defaultNamespace = "shimtee-poc"
	nsPrefix         = "shimtee"
	snapshotSuffix   = "-snap"
	genMountPoint    = "/gen"
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,75}$`)

type kvList []string

func (k *kvList) String() string     { return strings.Join(*k, ",") }
func (k *kvList) Set(v string) error { *k = append(*k, v); return nil }

type options struct {
	address        string
	namespace      string
	image          string
	snapshotter    string
	shim           string
	shimArgs       kvList
	labels         string
	id             string
	name           string
	gen            string
	genArgs        string
	timeout        time.Duration
	drainTimeout   time.Duration
	sampleInterval time.Duration
	startedFile    string
	printURI       bool
	cleanup        bool
	removeImage    bool
}

// result is the one JSON line printed on stdout.
type result struct {
	ID            string  `json:"id"`
	Name          string  `json:"name"`
	DurationMS    float64 `json:"duration_ms"`
	ExitCode      int64   `json:"exit_code"`
	ShimCPUMS     float64 `json:"shim_cpu_ms"`
	ShimMaxRSSKB  int64   `json:"shim_max_rss_kb"`
	ShimPID       int     `json:"shim_pid"`
	ShimSamples   int     `json:"shim_samples"`
	ShimUserMS    float64 `json:"shim_user_ms"`
	ShimSysMS     float64 `json:"shim_sys_ms"`
	ShimThreads   int     `json:"shim_max_threads"`
	DrainMS       float64 `json:"drain_ms"`
	DrainMethod   string  `json:"drain_method"`
	DeleteMS      float64 `json:"delete_ms"`
	StartedAt     string  `json:"started_at,omitempty"`
	ExitedAt      string  `json:"exited_at,omitempty"`
	Shim          string  `json:"shim"`
	LogURI        string  `json:"log_uri,omitempty"`
	GenArgs       string  `json:"gen_args"`
	Error         string  `json:"error,omitempty"`
	CleanupErrors string  `json:"cleanup_errors,omitempty"`
}

func main() {
	var o options
	flag.StringVar(&o.address, "address", defaults.DefaultAddress, "containerd socket")
	flag.StringVar(&o.namespace, "namespace", defaultNamespace, "containerd namespace; must start with \""+nsPrefix+"\"")
	flag.StringVar(&o.image, "image", defaultImage, "image to run (pulled and unpacked once)")
	flag.StringVar(&o.snapshotter, "snapshotter", defaults.DefaultSnapshotter, "snapshotter")
	flag.StringVar(&o.shim, "shim", "", "absolute path of the shim-loggers-for-containerd binary")
	flag.Var(&o.shimArgs, "shim-arg", "shim argument key=value (repeatable); becomes --key=value in the log URI query")
	flag.StringVar(&o.labels, "labels", "", "container labels as a JSON object; passed as --container-labels")
	flag.StringVar(&o.id, "id", "", "container id (default shimtee-<time>); passed as --container-id")
	flag.StringVar(&o.name, "name", "", "container name (default = id); passed as --container-name")
	flag.StringVar(&o.gen, "gen", "", "path of the static gen binary, bind-mounted read-only at /gen")
	flag.StringVar(&o.genArgs, "gen-args", "", "arguments for /gen, split on spaces")
	flag.DurationVar(&o.timeout, "timeout", 15*time.Minute, "kill the container after this long")
	flag.DurationVar(&o.drainTimeout, "drain-timeout", 30*time.Second,
		"after exit, wait at most this long for the shim logger to read the container pipes empty")
	flag.DurationVar(&o.sampleInterval, "sample-interval", 200*time.Millisecond, "shim logger sampling interval")
	flag.StringVar(&o.startedFile, "started-file", "", "write the start time (unix ns) to this file after task start")
	flag.BoolVar(&o.printURI, "print-uri", false, "print the log URI on stderr")
	flag.BoolVar(&o.cleanup, "cleanup", false, "delete all tasks, containers and container snapshots in --namespace, then exit")
	flag.BoolVar(&o.removeImage, "remove-image", false, "with --cleanup: also delete --image from --namespace")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: %s [flags]\n\n"+
			"Runs /gen in a container whose stdout/stderr go to the shim logger, prints one JSON line.\n"+
			"Example:\n  sudo %s --shim /abs/shim-loggers-for-containerd --gen /abs/gen \\\n"+
			"    --gen-args '--lines 1000 --size 100' --shim-arg log-driver=json-file \\\n"+
			"    --shim-arg log-path=/abs/run/out/x/main.log --id t1\n\nFlags:\n", os.Args[0], os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 0 {
		fatalf("unexpected arguments: %v", flag.Args())
	}
	if !strings.HasPrefix(o.namespace, nsPrefix) {
		fatalf("refusing namespace %q: it must start with %q (never moby, k8s.io or default)", o.namespace, nsPrefix)
	}

	if o.cleanup {
		if err := cleanup(o); err != nil {
			fatalf("cleanup: %v", err)
		}
		return
	}

	res, err := run(o)
	if err != nil && res.Error == "" {
		res.Error = err.Error()
	}
	line, _ := json.Marshal(res)
	fmt.Println(string(line))
	switch {
	case res.Error != "":
		os.Exit(1)
	case res.ExitCode != 0:
		os.Exit(2)
	}
}

func fatalf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "runner: "+format+"\n", a...)
	os.Exit(1)
}

func logf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "runner: %s "+format+"\n", append([]any{time.Now().Format("15:04:05.000")}, a...)...)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// buildShimArgs turns --shim-arg key=value into the BinaryIO args map ("--key" -> value)
// and adds --container-id, --container-name and --container-labels.
func buildShimArgs(o options) (map[string]string, error) {
	args := map[string]string{}
	for _, kv := range o.shimArgs {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("--shim-arg %q: want key=value", kv)
		}
		k = "--" + strings.TrimLeft(k, "-")
		switch k {
		case "--container-id", "--container-name", "--container-labels":
			return nil, fmt.Errorf("--shim-arg %s: use --id, --name or --labels", k)
		}
		args[k] = v
	}
	args["--container-id"] = o.id
	args["--container-name"] = o.name
	if o.labels != "" {
		var m map[string]string
		if err := json.Unmarshal([]byte(o.labels), &m); err != nil {
			return nil, fmt.Errorf("--labels must be a JSON object of strings: %w", err)
		}
		// Re-encode compactly; url.Values.Encode in cio.LogURIGenerator escapes it.
		b, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		args["--container-labels"] = string(b)
	}
	return args, nil
}

func ensureImage(ctx context.Context, client *containerd.Client, o options) (containerd.Image, error) {
	img, err := client.GetImage(ctx, o.image)
	switch {
	case err == nil:
	case errdefs.IsNotFound(err):
		logf("pulling %s", o.image)
		img, err = client.Pull(ctx, o.image, containerd.WithPullUnpack, containerd.WithPullSnapshotter(o.snapshotter))
		if err != nil {
			return nil, fmt.Errorf("pull %s: %w", o.image, err)
		}
		return img, nil
	default:
		return nil, fmt.Errorf("get image %s: %w", o.image, err)
	}
	unpacked, err := img.IsUnpacked(ctx, o.snapshotter)
	if err != nil {
		return nil, fmt.Errorf("check unpacked: %w", err)
	}
	if !unpacked {
		logf("unpacking %s", o.image)
		if err := img.Unpack(ctx, o.snapshotter); err != nil {
			return nil, fmt.Errorf("unpack: %w", err)
		}
	}
	return img, nil
}

func run(o options) (res result, err error) {
	res.ExitCode = -1
	if o.shim == "" || o.gen == "" {
		return res, errors.New("--shim and --gen are required")
	}
	if o.id == "" {
		o.id = fmt.Sprintf("shimtee-%d", time.Now().UnixNano())
	}
	if !idPattern.MatchString(o.id) {
		return res, fmt.Errorf("--id %q: use letters, digits, '_', '.', '-' (max 76)", o.id)
	}
	if o.name == "" {
		o.name = o.id
	}
	res.ID, res.Name, res.GenArgs = o.id, o.name, o.genArgs
	if o.shim, err = filepath.Abs(o.shim); err != nil {
		return res, err
	}
	res.Shim = o.shim
	if o.gen, err = filepath.Abs(o.gen); err != nil {
		return res, err
	}
	for _, p := range []string{o.shim, o.gen} {
		st, err := os.Stat(p)
		if err != nil {
			return res, err
		}
		if !st.Mode().IsRegular() || st.Mode().Perm()&0o111 == 0 {
			return res, fmt.Errorf("%s is not an executable file", p)
		}
	}
	shimArgs, err := buildShimArgs(o)
	if err != nil {
		return res, err
	}
	uri, err := cio.LogURIGenerator("binary", o.shim, shimArgs)
	if err != nil {
		return res, err
	}
	res.LogURI = uri.String()
	if o.printURI {
		logf("log URI: %s", res.LogURI)
	}

	// runCtx ends on --timeout or SIGINT/SIGTERM; cleanup uses its own context.
	base := namespaces.WithNamespace(context.Background(), o.namespace)
	runCtx, stop := signal.NotifyContext(base, os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancel := context.WithTimeout(runCtx, o.timeout)
	defer cancel()
	cleanupCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(base, 60*time.Second)
	}
	var cleanupErrs []string
	defer func() { res.CleanupErrors = strings.Join(cleanupErrs, "; ") }()

	client, err := containerd.New(o.address, containerd.WithDefaultNamespace(o.namespace))
	if err != nil {
		return res, fmt.Errorf("connect %s: %w", o.address, err)
	}
	defer client.Close() //nolint:errcheck

	img, err := ensureImage(runCtx, client, o)
	if err != nil {
		return res, err
	}

	procArgs := append([]string{genMountPoint}, strings.Fields(o.genArgs)...)
	container, err := client.NewContainer(runCtx, o.id,
		containerd.WithImage(img),
		containerd.WithSnapshotter(o.snapshotter),
		containerd.WithNewSnapshot(o.id+snapshotSuffix, img),
		containerd.WithNewSpec(
			oci.WithImageConfig(img),
			oci.WithProcessArgs(procArgs...),
			oci.WithMounts([]specs.Mount{{
				Destination: genMountPoint,
				Type:        "bind",
				Source:      o.gen,
				Options:     []string{"rbind", "ro"},
			}}),
		),
	)
	if err != nil {
		return res, fmt.Errorf("create container: %w", err)
	}
	defer func() {
		ctx, c := cleanupCtx()
		defer c()
		if derr := container.Delete(ctx, containerd.WithSnapshotCleanup); derr != nil && !errdefs.IsNotFound(derr) {
			cleanupErrs = append(cleanupErrs, "delete container: "+derr.Error())
		}
	}()

	// Start sampling before the task exists: containerd starts the shim logger while
	// it creates the task. This defer runs after the task delete below (LIFO), when
	// the shim logger has exited.
	sampler := newSampler(o.shim, o.id, o.sampleInterval)
	go sampler.loop()
	defer func() {
		st := sampler.finish(15 * time.Second)
		res.ShimPID, res.ShimSamples, res.ShimThreads = st.pid, st.samples, st.maxThreads
		res.ShimUserMS, res.ShimSysMS = st.userMS, st.sysMS
		res.ShimCPUMS = st.userMS + st.sysMS
		res.ShimMaxRSSKB = st.maxRSSKB
		if st.pid == 0 && res.Error == "" {
			res.Error = "shim logger process not found in /proc"
		}
	}()

	// containerd starts the shim logger while it creates the task.
	task, err := container.NewTask(runCtx, cio.BinaryIO(o.shim, shimArgs))
	if err != nil {
		return res, fmt.Errorf("create task: %w", err)
	}
	taskDeleted := false
	defer func() {
		if taskDeleted {
			return
		}
		ctx, c := cleanupCtx()
		defer c()
		if _, derr := task.Delete(ctx, containerd.WithProcessKill); derr != nil && !errdefs.IsNotFound(derr) {
			cleanupErrs = append(cleanupErrs, "delete task: "+derr.Error())
		}
	}()

	statusC, err := task.Wait(runCtx)
	if err != nil {
		return res, fmt.Errorf("wait: %w", err)
	}
	t0 := time.Now()
	if err := task.Start(runCtx); err != nil {
		return res, fmt.Errorf("start task: %w", err)
	}
	res.StartedAt = t0.UTC().Format(time.RFC3339Nano)
	if o.startedFile != "" {
		if werr := os.WriteFile(o.startedFile, []byte(strconv.FormatInt(t0.UnixNano(), 10)+"\n"), 0o644); werr != nil {
			logf("write --started-file: %v", werr)
		}
	}

	var status containerd.ExitStatus
	select {
	case status = <-statusC:
	case <-runCtx.Done():
		logf("%v: killing the container", runCtx.Err())
		ctx, c := cleanupCtx()
		_ = task.Kill(ctx, syscall.SIGKILL)
		select {
		case status = <-statusC:
		case <-ctx.Done():
		}
		c()
		res.Error = "run interrupted: " + runCtx.Err().Error()
	}
	t1 := time.Now()
	res.DurationMS = ms(t1.Sub(t0))
	code, exitedAt, serr := status.Result()
	if serr != nil {
		res.Error = strings.TrimPrefix(res.Error+"; exit status: "+serr.Error(), "; ")
	} else {
		res.ExitCode = int64(code)
		res.ExitedAt = exitedAt.UTC().Format(time.RFC3339Nano)
	}

	// The runc shim keeps the pipe write ends open until the task is deleted, and the
	// shim logger stops reading as soon as it gets SIGTERM. Deleting too early would
	// drop what is still in the pipes, so wait until the pipes are empty.
	res.DrainMethod, res.DrainMS = waitDrained(sampler, o.drainTimeout)

	td := time.Now()
	ctx, c := cleanupCtx()
	_, derr := task.Delete(ctx, containerd.WithProcessKill)
	c()
	res.DeleteMS = ms(time.Since(td))
	if derr != nil && !errdefs.IsNotFound(derr) {
		cleanupErrs = append(cleanupErrs, "delete task: "+derr.Error())
	}
	taskDeleted = true
	return res, nil
}

// waitDrained waits until both container pipes of the shim logger are empty
// (FIONREAD on /proc/<pid>/fd/3 and /fd/4, needs root), checked twice 50 ms apart.
// Without access to the fds it waits until the shim logger CPU time stops growing
// for 1 s.
func waitDrained(s *sampler, timeout time.Duration) (string, float64) {
	start := time.Now()
	deadline := start.Add(timeout)
	pid := s.waitPID(minDuration(timeout, 5*time.Second))
	if pid == 0 {
		return "no-shim-pid", ms(time.Since(start))
	}
	empty := 0
	for time.Now().Before(deadline) {
		n, err := pipeBytes(pid)
		if err != nil {
			break
		}
		if n == 0 {
			empty++
			if empty >= 2 {
				return "fionread", ms(time.Since(start))
			}
		} else {
			empty = 0
		}
		time.Sleep(50 * time.Millisecond)
	}
	if time.Now().After(deadline) {
		return "timeout", ms(time.Since(start))
	}
	// Fallback: CPU idle.
	last, idleSince := -1.0, time.Now()
	for time.Now().Before(deadline) {
		cpu, ok := readCPU(pid)
		if !ok {
			return "shim-exited", ms(time.Since(start))
		}
		if cpu != last {
			last, idleSince = cpu, time.Now()
		} else if time.Since(idleSince) >= time.Second {
			return "cpu-idle", ms(time.Since(start))
		}
		time.Sleep(100 * time.Millisecond)
	}
	return "timeout", ms(time.Since(start))
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

// pipeBytes returns the unread bytes in the shim logger's stdout+stderr pipes
// (fds 3 and 4, see containerd core/runtime/v2/logging). It opens the pipes through
// /proc without reading from them.
func pipeBytes(pid int) (int, error) {
	total := 0
	for _, fd := range []int{3, 4} {
		p := fmt.Sprintf("/proc/%d/fd/%d", pid, fd)
		target, err := os.Readlink(p)
		if err != nil {
			return 0, err
		}
		if !strings.HasPrefix(target, "pipe:") {
			return 0, fmt.Errorf("%s is %s, not a pipe", p, target)
		}
		f, err := unix.Open(p, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if err != nil {
			return 0, err
		}
		n, err := unix.IoctlGetInt(f, unix.TIOCINQ) // TIOCINQ == FIONREAD on Linux
		_ = unix.Close(f)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

// ---------------------------------------------------------------------------
// Shim logger sampling

type sampleStats struct {
	pid        int
	samples    int
	userMS     float64
	sysMS      float64
	maxRSSKB   int64
	maxThreads int
}

type sampler struct {
	shim, id string
	interval time.Duration
	stop     chan struct{}
	done     chan struct{}
	pidKnown chan struct{}
	once     sync.Once

	mu sync.Mutex
	st sampleStats
}

func newSampler(shim, id string, interval time.Duration) *sampler {
	return &sampler{
		shim: shim, id: id, interval: interval,
		stop: make(chan struct{}), done: make(chan struct{}), pidKnown: make(chan struct{}),
	}
}

var clockTicks = func() float64 {
	// AT_CLKTCK (17) from the aux vector; USER_HZ is 100 on Linux x86_64.
	b, err := os.ReadFile("/proc/self/auxv")
	if err == nil {
		for i := 0; i+16 <= len(b); i += 16 {
			k := binary.LittleEndian.Uint64(b[i:])
			v := binary.LittleEndian.Uint64(b[i+8:])
			if k == 17 && v > 0 {
				return float64(v)
			}
		}
	}
	return 100
}()

func (s *sampler) loop() {
	defer close(s.done)
	t := time.NewTicker(s.interval)
	defer t.Stop()
	pid := 0
	for {
		if pid == 0 {
			pid = findShim(s.shim, s.id)
			if pid != 0 {
				s.mu.Lock()
				s.st.pid = pid
				s.mu.Unlock()
				close(s.pidKnown)
			}
		}
		if pid != 0 && !s.sample(pid) {
			return // process gone; keep the last sample
		}
		select {
		case <-s.stop:
			if pid != 0 {
				s.sample(pid)
			}
			return
		case <-t.C:
		}
	}
}

// sample reads /proc/<pid>/stat and /status. It returns false when the process is gone.
func (s *sampler) sample(pid int) bool {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	// Fields after the last ')' start at field 3 (state); utime=14, stime=15.
	rest := string(stat)
	if i := strings.LastIndexByte(rest, ')'); i >= 0 {
		rest = rest[i+1:]
	}
	f := strings.Fields(rest)
	if len(f) < 13 {
		return false
	}
	if f[0] == "Z" || f[0] == "X" {
		return false
	}
	ut, _ := strconv.ParseFloat(f[11], 64)
	stt, _ := strconv.ParseFloat(f[12], 64)
	var rss, hwm int64
	threads := 0
	if status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid)); err == nil {
		for _, line := range strings.Split(string(status), "\n") {
			k, v, ok := strings.Cut(line, ":")
			if !ok {
				continue
			}
			fields := strings.Fields(v)
			if len(fields) == 0 {
				continue
			}
			n, _ := strconv.ParseInt(fields[0], 10, 64)
			switch k {
			case "VmRSS":
				rss = n
			case "VmHWM":
				hwm = n
			case "Threads":
				threads = int(n)
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.samples++
	s.st.userMS = ut * 1000 / clockTicks
	s.st.sysMS = stt * 1000 / clockTicks
	if hwm > s.st.maxRSSKB {
		s.st.maxRSSKB = hwm
	}
	if rss > s.st.maxRSSKB {
		s.st.maxRSSKB = rss
	}
	if threads > s.st.maxThreads {
		s.st.maxThreads = threads
	}
	return true
}

func (s *sampler) waitPID(timeout time.Duration) int {
	select {
	case <-s.pidKnown:
	case <-s.done:
	case <-time.After(timeout):
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.pid
}

// finish waits for the shim logger to exit (it should be gone after task delete),
// then stops the sampler and returns the stats.
func (s *sampler) finish(timeout time.Duration) sampleStats {
	select {
	case <-s.pidKnown:
	default:
		timeout = 0 // never found: do not wait for it to exit
	}
	select {
	case <-s.done:
	case <-time.After(timeout):
		s.once.Do(func() { close(s.stop) })
		<-s.done
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st
}

func readCPU(pid int) (float64, bool) {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, false
	}
	rest := string(stat)
	if i := strings.LastIndexByte(rest, ')'); i >= 0 {
		rest = rest[i+1:]
	}
	f := strings.Fields(rest)
	if len(f) < 13 || f[0] == "Z" {
		return 0, false
	}
	ut, _ := strconv.ParseFloat(f[11], 64)
	stt, _ := strconv.ParseFloat(f[12], 64)
	return ut + stt, true
}

// findShim returns the pid whose argv[0] is the shim path and whose argv has
// "--container-id <id>", or 0.
func findShim(shim, id string) int {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/cmdline")
		if err != nil || len(b) == 0 {
			continue
		}
		argv := strings.Split(strings.TrimRight(string(b), "\x00"), "\x00")
		if argv[0] != shim {
			continue
		}
		for i := 1; i < len(argv); i++ {
			if (argv[i] == "--container-id" && i+1 < len(argv) && argv[i+1] == id) ||
				argv[i] == "--container-id="+id {
				return pid
			}
		}
	}
	return 0
}

// ---------------------------------------------------------------------------
// --cleanup

func cleanup(o options) error {
	ctx, cancel := context.WithTimeout(namespaces.WithNamespace(context.Background(), o.namespace), 5*time.Minute)
	defer cancel()
	client, err := containerd.New(o.address, containerd.WithDefaultNamespace(o.namespace))
	if err != nil {
		return fmt.Errorf("connect %s: %w", o.address, err)
	}
	defer client.Close() //nolint:errcheck

	var errs []error
	containers, err := client.Containers(ctx)
	if err != nil {
		return fmt.Errorf("list containers: %w", err)
	}
	for _, c := range containers {
		if task, terr := c.Task(ctx, nil); terr == nil {
			_ = task.Kill(ctx, syscall.SIGKILL)
			if _, derr := task.Delete(ctx, containerd.WithProcessKill); derr != nil && !errdefs.IsNotFound(derr) {
				errs = append(errs, fmt.Errorf("delete task %s: %w", c.ID(), derr))
			}
		}
		if derr := c.Delete(ctx, containerd.WithSnapshotCleanup); derr != nil && !errdefs.IsNotFound(derr) {
			errs = append(errs, fmt.Errorf("delete container %s: %w", c.ID(), derr))
			continue
		}
		logf("deleted container %s", c.ID())
	}

	// Container snapshots left behind by a crashed runner (active, key ends in -snap).
	sn := client.SnapshotService(o.snapshotter)
	var keys []string
	werr := sn.Walk(ctx, func(_ context.Context, info snapshots.Info) error {
		if info.Kind == snapshots.KindActive && strings.HasSuffix(info.Name, snapshotSuffix) {
			keys = append(keys, info.Name)
		}
		return nil
	})
	if werr != nil {
		errs = append(errs, fmt.Errorf("walk snapshots: %w", werr))
	}
	sort.Strings(keys)
	for _, k := range keys {
		if rerr := sn.Remove(ctx, k); rerr != nil && !errdefs.IsNotFound(rerr) {
			errs = append(errs, fmt.Errorf("remove snapshot %s: %w", k, rerr))
			continue
		}
		logf("removed snapshot %s", k)
	}

	if o.removeImage {
		if ierr := client.ImageService().Delete(ctx, o.image); ierr != nil && !errdefs.IsNotFound(ierr) {
			errs = append(errs, fmt.Errorf("delete image: %w", ierr))
		} else {
			logf("deleted image %s", o.image)
		}
	}
	logf("cleanup of namespace %s done (%d containers, %d snapshots)", o.namespace, len(containers), len(keys))
	return errors.Join(errs...)
}
