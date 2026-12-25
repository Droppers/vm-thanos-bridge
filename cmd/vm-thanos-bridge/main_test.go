package main

import (
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/Droppers/vm-thanos-bridge/pkg/shipper"
)

func TestRunReturnsHTTPListenError(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	addr := lis.Addr().String()
	err = cmdRun([]string{"--label=cluster=test", "--grpc.address=127.0.0.1:0", "--http.address=" + addr, "--store.tmp-dir=" + t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), addr) {
		t.Fatalf("expected the HTTP listen error, got %v", err)
	}
}

func TestShipperRestartAfterObjectStoreYAMLEdit(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	bucketDir := t.TempDir()
	opts := shipper.Options{BlockDuration: 2 * time.Hour, Dir: t.TempDir(), ExternalLabels: labels.FromStrings("cluster", "test")}
	for _, config := range []string{
		fmt.Sprintf("type: FILESYSTEM\nconfig:\n  directory: %q\n", bucketDir),
		fmt.Sprintf("# Same destination, different YAML\nconfig: {directory: %q}\ntype: FILESYSTEM\n", bucketDir),
	} {
		bkt, err := loadBucket(logger, "", config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = bkt.Close() })
		s, err := shipper.New(logger, nil, bkt, opts, prometheus.NewRegistry())
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Prepare(t.Context()); err != nil {
			t.Fatalf("same destination should accept the same state directory: %v", err)
		}
	}
}

func TestStrayArgumentsAreRejected(t *testing.T) {
	args := []string{"--shipper.scan-bucket", "false", "--objstore.config-file=/etc/thanos/bucket.yaml"}
	for name, cmd := range map[string]func([]string) error{"run": cmdRun, "build-block": cmdBuildBlock, "promconfig-sync": cmdPromConfigSync, "verify": cmdVerify} {
		a := args
		if name != "run" {
			a = []string{"stray"}
		}
		if err := cmd(a); err == nil || !strings.Contains(err.Error(), "unexpected argument") {
			t.Errorf("%s: flags after a stray argument would be ignored silently, got %v", name, err)
		}
	}
}

func TestRedactURL(t *testing.T) {
	if got := redactURL("http://user:secret@vm:8428/x"); strings.Contains(got, "secret") || !strings.Contains(got, "vm:8428/x") {
		t.Fatal(got)
	}
}
