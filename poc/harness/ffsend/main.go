// Command ffsend sends gen-format lines as Fluent Forward events with
// github.com/fluent/fluent-logger-golang, shaped like the records of Docker's
// fluentd log driver (container_id, container_name, source, log, and
// partial_message/partial_id/partial_ordinal/partial_last for split lines).
// It is a test sender for the collector configs and check.py; it needs no root.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/fluent/fluent-logger-golang/fluent"
)

const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"

// line builds the same text as harness/gen (without the newline).
func line(seq, size, stderrEvery int) (string, string) {
	tag, src := "OUT", "stdout"
	if stderrEvery > 0 && seq%stderrEvery == 0 {
		tag, src = "ERR", "stderr"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%010d %s ", seq, tag)
	for i := 0; b.Len() < size; i++ {
		b.WriteByte(alphabet[(seq+i)%len(alphabet)])
	}
	return b.String(), src
}

func main() {
	address := flag.String("address", "", "unix:///path/to.sock or tcp://127.0.0.1:24224")
	lines := flag.Int("lines", 10, "number of lines")
	size := flag.Int("size", 100, "bytes per line (min 16)")
	stderrEvery := flag.Int("stderr-every", 0, "every K-th line is a stderr line")
	start := flag.Int("start", 1, "first sequence number")
	split := flag.Int("split", 16384, "split lines longer than this into partial records like the shim (0 = never)")
	skip := flag.String("skip", "", "comma-separated sequence numbers to leave out (to test loss detection)")
	swap := flag.String("swap", "", "comma-separated sequence numbers N: send N+1 before N (to test order checks)")
	tag := flag.String("tag", "shimtee.ffsend", "Fluent tag")
	containerID := flag.String("container-id", "ffsend-0001", "container_id field")
	containerName := flag.String("container-name", "ffsend", "container_name field")
	labels := flag.String("labels", "", "JSON object of extra string fields (like the fluentd driver's labels option)")
	flag.Parse()

	u, err := url.Parse(*address)
	if err != nil || (u.Scheme != "unix" && u.Scheme != "tcp") {
		fatal("--address must be unix:///path or tcp://host:port")
	}
	cfg := fluent.Config{
		TagPrefix:          "",
		SubSecondPrecision: true,
		Timeout:            5 * time.Second,
		WriteTimeout:       5 * time.Second,
		MaxRetry:           3,
	}
	if u.Scheme == "unix" {
		cfg.FluentNetwork, cfg.FluentSocketPath = "unix", u.Path
	} else {
		host, portStr, ok := strings.Cut(u.Host, ":")
		port, perr := strconv.Atoi(portStr)
		if !ok || perr != nil {
			fatal("tcp address needs host:port")
		}
		if host != "127.0.0.1" && host != "localhost" && host != "::1" {
			fatal("ffsend only sends to loopback")
		}
		cfg.FluentNetwork, cfg.FluentHost, cfg.FluentPort = "tcp", host, port
	}
	extra := map[string]string{}
	if *labels != "" {
		if err := json.Unmarshal([]byte(*labels), &extra); err != nil {
			fatal("--labels: " + err.Error())
		}
	}
	skipSet, swapSet := intSet(*skip), intSet(*swap)

	f, err := fluent.New(cfg)
	if err != nil {
		fatal(err.Error())
	}
	defer f.Close() //nolint:errcheck

	order := make([]int, 0, *lines)
	for i := 0; i < *lines; i++ {
		order = append(order, *start+i)
	}
	for i := 0; i+1 < len(order); i++ {
		if swapSet[order[i]] {
			order[i], order[i+1] = order[i+1], order[i]
			i++
		}
	}
	sent := 0
	for _, seq := range order {
		if skipSet[seq] {
			continue
		}
		text, src := line(seq, *size, *stderrEvery)
		ts := time.Now()
		parts := []string{text}
		if *split > 0 && len(text) > *split {
			parts = nil
			for off := 0; off < len(text); off += *split {
				parts = append(parts, text[off:min(off+*split, len(text))])
			}
		}
		pid := ""
		if len(parts) > 1 {
			b := make([]byte, 32)
			_, _ = rand.Read(b)
			pid = hex.EncodeToString(b)
		}
		for i, p := range parts {
			rec := map[string]string{
				"container_id":   *containerID,
				"container_name": *containerName,
				"source":         src,
				"log":            p,
			}
			for k, v := range extra {
				rec[k] = v
			}
			if pid != "" {
				rec["partial_message"] = "true"
				rec["partial_id"] = pid
				rec["partial_ordinal"] = strconv.Itoa(i + 1)
				rec["partial_last"] = strconv.FormatBool(i == len(parts)-1)
			}
			if err := f.PostWithTime(*tag, ts, rec); err != nil {
				fatal(fmt.Sprintf("post seq %d: %v", seq, err))
			}
			sent++
		}
	}
	fmt.Fprintf(os.Stderr, "ffsend: sent %d records to %s\n", sent, *address)
}

func intSet(s string) map[int]bool {
	m := map[int]bool{}
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			fatal("bad number " + p)
		}
		m[n] = true
	}
	return m
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, "ffsend: "+msg)
	os.Exit(1)
}
