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
