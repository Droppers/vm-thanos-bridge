package promconfig

import (
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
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

	out, err := Render(gz.Bytes(), map[string]string{"POD_NAME": "vm-0", "SHARD": "0"})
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
	if changed, _, err := SyncOnce(opts); err != nil || !changed {
		t.Fatalf("first sync: changed=%v err=%v", changed, err)
	}
	if changed, _, err := SyncOnce(opts); err != nil || changed {
		t.Fatalf("second sync should be a no-op: changed=%v err=%v", changed, err)
	}
	if _, err := os.Stat(out + ".tmp"); !os.IsNotExist(err) {
		t.Fatal("temporary file left behind")
	}
	_ = os.WriteFile(in, []byte("{not: [yaml"), 0o644)
	if _, _, err := SyncOnce(opts); err == nil {
		t.Fatal("invalid input must fail and keep the previous output")
	}
	if b, _ := os.ReadFile(out); !strings.Contains(string(b), "serviceMonitor/ns/app/0") {
		t.Fatal("previous output must be kept on errors")
	}
}

func TestGlobalScrapeDefaultsArePreserved(t *testing.T) {
	in := `global:
  scrape_interval: 30s
  sample_limit: 50000
  label_limit: 64
  body_size_limit: 10MB
  target_limit: 100
  scrape_native_histograms: true
  external_labels: {a: b}
scrape_configs:
- job_name: inherits
  static_configs: [{targets: [a:1]}]
- job_name: overrides
  sample_limit: 10
  body_size_limit: 1KB
  track_timestamps_staleness: true
  enable_compression: false
  static_configs: [{targets: [b:1]}]
`
	out, notes, err := RenderReport([]byte(in), nil)
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct {
		Global        map[string]any   `yaml:"global"`
		ScrapeConfigs []map[string]any `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal(out, &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Global) != 1 || cfg.Global["scrape_interval"] != "30s" {
		t.Fatalf("global must only keep scrape settings vmagent supports there: %v", cfg.Global)
	}
	inh, ovr := cfg.ScrapeConfigs[0], cfg.ScrapeConfigs[1]
	if inh["sample_limit"] != 50000 || inh["label_limit"] != 64 || inh["max_scrape_size"] != 10485760 {
		t.Fatalf("global defaults must be pushed into jobs (body_size_limit is base 2): %v", inh)
	}
	if ovr["sample_limit"] != 10 || ovr["max_scrape_size"] != 1024 || ovr["label_limit"] != 64 || ovr["disable_compression"] != true {
		t.Fatalf("job settings must win over global defaults: %v", ovr)
	}
	if _, ok := ovr["track_timestamps_staleness"]; ok {
		t.Fatal("unsupported job setting should be removed")
	}
	joined := strings.Join(notes, "\n")
	for _, want := range []string{"global.target_limit", "global.scrape_native_histograms", "track_timestamps_staleness"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing note about %s:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "external_labels") {
		t.Error("external_labels are dropped on purpose and must not be reported")
	}
}
