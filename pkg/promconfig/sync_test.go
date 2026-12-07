package promconfig

import (
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const operatorConfig = `global:
  scrape_interval: 30s
  scrape_timeout: 10s
  evaluation_interval: 30s
  external_labels:
    prometheus_replica: $(POD_NAME)
  scrape_native_histograms: true
rule_files:
- /etc/prometheus/rules/x/*.yaml
scrape_configs:
- job_name: serviceMonitor/ns/app/0
  honor_labels: true
  relabel_configs:
  - source_labels: [__meta_kubernetes_pod_name]
    target_label: pod
  - target_label: shard
    replacement: $(SHARD)
storage:
  tsdb:
    out_of_order_time_window: 0s
otlp:
  translation_strategy: UnderscoreEscapingWithSuffixes
runtime:
  gogc: 75
`

func TestRenderStripsAndSubstitutes(t *testing.T) {
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, _ = w.Write([]byte(operatorConfig))
	_ = w.Close()

	out, err := Render(gz.Bytes(), map[string]string{"POD_NAME": "vmx-0", "SHARD": "0"})
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	for _, gone := range []string{"external_labels", "evaluation_interval", "scrape_native_histograms", "rule_files", "storage:", "otlp:", "runtime:", "$(POD_NAME)"} {
		if strings.Contains(s, gone) {
			t.Errorf("%q should have been removed:\n%s", gone, s)
		}
	}
	for _, kept := range []string{"scrape_interval: 30s", "scrape_timeout: 10s", "job_name: serviceMonitor/ns/app/0", "honor_labels: true", "replacement: 0", "target_label: pod"} {
		if !strings.Contains(s, kept) {
			t.Errorf("%q missing:\n%s", kept, s)
		}
	}
}

func TestSyncOnceWritesOnlyOnChange(t *testing.T) {
	dir := t.TempDir()
	in, out := filepath.Join(dir, "in.yaml"), filepath.Join(dir, "out", "scrape.yaml")
	_ = os.WriteFile(in, []byte(operatorConfig), 0o644)
	opts := Options{In: in, Out: out, Env: map[string]string{"SHARD": "0"}}
	if changed, err := SyncOnce(opts); err != nil || !changed {
		t.Fatalf("first sync: changed=%v err=%v", changed, err)
	}
	if changed, err := SyncOnce(opts); err != nil || changed {
		t.Fatalf("second sync should be a no-op: changed=%v err=%v", changed, err)
	}
	if _, err := os.Stat(out + ".tmp"); !os.IsNotExist(err) {
		t.Fatal("temporary file left behind")
	}
	_ = os.WriteFile(in, []byte("{not: [yaml"), 0o644)
	if _, err := SyncOnce(opts); err == nil {
		t.Fatal("invalid input must fail and keep the previous output")
	}
	if b, _ := os.ReadFile(out); !strings.Contains(string(b), "serviceMonitor/ns/app/0") {
		t.Fatal("previous output must be kept on errors")
	}
}
