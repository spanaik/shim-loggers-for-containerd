// Command gen writes numbered, deterministic log lines to stdout and stderr so a
// checker can find lost, duplicated, reordered or corrupted lines.
//
// Line format (size bytes, then '\n'):
//
//	SSSSSSSSSS TAG PPPP...
//
//	SSSSSSSSSS  sequence number, 10 digits, zero padded (first = --start)
//	TAG         OUT (stdout) or ERR (stderr)
//	PPPP...     padding: byte i is alphabet[(seq+i) % 62], alphabet = a-z 0-9 A-Z
//
// The header is 15 bytes, so --size must be at least 16. harness/check.py
// rebuilds the same lines from (seq, size, stderr-every).
//
// gen writes nothing else to stdout or stderr. On a write error it exits 3.
package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"
)

const (
	alphabet  = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	headerLen = 15
)

func main() {
	lines := flag.Int("lines", 1000, "number of lines to write")
	size := flag.Int("size", 100, "bytes per line, without the trailing newline (min 16)")
	rate := flag.Float64("rate", 0, "lines per second; 0 = as fast as possible")
	stderrEvery := flag.Int("stderr-every", 0, "write every K-th line (seq % K == 0) to stderr; 0 = never")
	start := flag.Int("start", 1, "first sequence number")
	hold := flag.Duration("hold", 0, "sleep this long after the last line before exiting")
	flag.Parse()

	if *size < headerLen+1 {
		fmt.Fprintf(os.Stderr, "gen: --size must be >= %d\n", headerLen+1)
		os.Exit(2)
	}
	if *lines < 0 || *start < 0 || *stderrEvery < 0 || *rate < 0 {
		fmt.Fprintln(os.Stderr, "gen: negative values are not allowed")
		os.Exit(2)
	}
	if int64(*start)+int64(*lines) > 9_999_999_999 {
		fmt.Fprintln(os.Stderr, "gen: sequence numbers do not fit in 10 digits")
		os.Exit(2)
	}

	// rep holds the alphabet repeated so that padding for any seq is one slice.
	padLen := *size - headerLen
	rep := make([]byte, 0, padLen+len(alphabet))
	for len(rep) < padLen+len(alphabet) {
		rep = append(rep, alphabet...)
	}
	buf := make([]byte, *size+1)

	var interval time.Duration
	if *rate > 0 {
		interval = time.Duration(float64(time.Second) / *rate)
	}
	t0 := time.Now()

	for i := 0; i < *lines; i++ {
		seq := *start + i
		out, tag := os.Stdout, "OUT"
		if *stderrEvery > 0 && seq%*stderrEvery == 0 {
			out, tag = os.Stderr, "ERR"
		}
		b := buf[:0]
		s := strconv.Itoa(seq)
		for j := len(s); j < 10; j++ {
			b = append(b, '0')
		}
		b = append(b, s...)
		b = append(b, ' ')
		b = append(b, tag...)
		b = append(b, ' ')
		off := seq % len(alphabet)
		b = append(b, rep[off:off+padLen]...)
		b = append(b, '\n')

		if interval > 0 {
			// Schedule against the start time so short sleeps do not drift.
			if wait := time.Until(t0.Add(time.Duration(i) * interval)); wait > 0 {
				time.Sleep(wait)
			}
		}
		// One write per line, like an application that logs line by line.
		if _, err := out.Write(b); err != nil {
			os.Exit(3)
		}
	}
	if *hold > 0 {
		time.Sleep(*hold)
	}
}
