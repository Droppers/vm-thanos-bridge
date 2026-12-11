package logging

import (
	"bytes"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestFormat(t *testing.T) {
	var b bytes.Buffer
	l := New(&b, ParseLevel("info")).With("component", "shipper")
	l.Debug("hidden")
	l.Info("built block", "window", time.Date(2026, 1, 15, 10, 0, 0, 0, time.FixedZone("CET", 3600)), "ingest", 81*time.Second, "err", errors.New("a b"))
	l.Warn("slow")

	lines := strings.Split(strings.TrimSpace(b.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("want 2 lines (debug filtered), got %q", b.String())
	}
	want := regexp.MustCompile(`^ts=\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z level=info caller=logging_test\.go:\d+ msg="built block" ` +
		`component=shipper window=2026-01-15T09:00:00Z ingest=1m21s err="a b"$`)
	if !want.MatchString(lines[0]) {
		t.Errorf("got  %s\nwant %s", lines[0], want)
	}
	if !strings.Contains(lines[1], " level=warn ") {
		t.Errorf("got %s", lines[1])
	}
}

func TestGoKit(t *testing.T) {
	var b bytes.Buffer
	g := GoKit(New(&b, ParseLevel("warn")).With("component", "objstore"))
	type levelValue string // like go-kit's level.Value: a Stringer-like value
	_ = g.Log("level", levelValue("debug"), "msg", "hidden")
	_ = g.Log("level", levelValue("warn"), "msg", "upload failed", "bucket", "b", "odd")

	got := strings.TrimSpace(b.String())
	want := regexp.MustCompile(`^ts=\S+ level=warn msg="upload failed" component=objstore bucket=b !BADKEY=odd$`)
	if !want.MatchString(got) {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
