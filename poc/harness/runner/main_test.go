package main

import (
	"encoding/json"
	"net/url"
	"testing"

	"github.com/containerd/containerd/v2/pkg/cio"
)

// shimArgv decodes a binary:// log URI the way containerd-shim-runc-v2 does
// (process.NewBinaryCmd): every query key, then its first value.
func shimArgv(t *testing.T, uri string) map[string]string {
	t.Helper()
	u, err := url.Parse(uri)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{"argv0": u.Path}
	for k, vs := range u.Query() {
		out[k] = vs[0]
	}
	return out
}

func TestLogURIRoundTrip(t *testing.T) {
	labels := `{"com.amazonaws.ecs.task-arn":"arn:aws:ecs:us-west-2:111122223333:task/c/0123","custom":"a&b=c d+e%f/\"q\""}`
	o := options{
		shim:   "/opt/shim dir/shim-loggers-for-containerd",
		id:     "t6-a",
		name:   "app",
		labels: labels,
		shimArgs: kvList{
			"log-driver=json-file",
			"--log-path=/x/main.log",
			"tee-fluentd-address=unix:///workplace/spanaik/shim-tee-poc/run/ff.sock",
			"tee-labels=com.amazonaws.ecs.task-arn,custom",
		},
	}
	args, err := buildShimArgs(o)
	if err != nil {
		t.Fatal(err)
	}
	u, err := cio.LogURIGenerator("binary", o.shim, args)
	if err != nil {
		t.Fatal(err)
	}
	got := shimArgv(t, u.String())
	want := map[string]string{
		"argv0":                 o.shim,
		"--log-driver":          "json-file",
		"--log-path":            "/x/main.log",
		"--tee-fluentd-address": "unix:///workplace/spanaik/shim-tee-poc/run/ff.sock",
		"--tee-labels":          "com.amazonaws.ecs.task-arn,custom",
		"--container-id":        "t6-a",
		"--container-name":      "app",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q (uri %s)", k, got[k], v, u.String())
		}
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(got["--container-labels"]), &m); err != nil {
		t.Fatalf("labels do not survive the URI: %v (%q)", err, got["--container-labels"])
	}
	if m["custom"] != `a&b=c d+e%f/"q"` || m["com.amazonaws.ecs.task-arn"] != "arn:aws:ecs:us-west-2:111122223333:task/c/0123" {
		t.Errorf("labels = %v", m)
	}
	if len(got) != len(want)+1 {
		t.Errorf("unexpected keys: %v", got)
	}
}

func TestBuildShimArgsRejects(t *testing.T) {
	for _, tc := range []options{
		{id: "x", name: "x", shimArgs: kvList{"novalue"}},
		{id: "x", name: "x", shimArgs: kvList{"container-id=y"}},
		{id: "x", name: "x", labels: `["not","an","object"]`},
	} {
		if _, err := buildShimArgs(tc); err == nil {
			t.Errorf("%+v: want error", tc)
		}
	}
}
