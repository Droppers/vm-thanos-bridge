package sidecarapi

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/labelpb"
)

// Shapes as returned by vmalert v1.157 (snake case keep_firing_for, extra fields)
// and vmsingle (no discovered labels with -promscrape.dropOriginalLabels).
const rulesJSON = `{"status":"success","data":{"groups":[
 {"name":"general.rules","file":"/etc/rules/general.yaml","interval":30,"lastEvaluation":"2026-12-08T21:39:34.655227376Z","type":"prometheus","id":"1","concurrency":1,"states":{},
  "rules":[
   {"state":"firing","name":"TargetDown","query":"up == 0","duration":600,"keep_firing_for":120,"labels":{"severity":"warning"},
    "annotations":{"summary":"down"},"lastError":"","evaluationTime":0.0073,"lastEvaluation":"2026-12-08T21:39:32.744150763Z","health":"ok","type":"alerting",
    "datasourceType":"prometheus","lastSamples":3,"id":"2","group_id":"1",
    "alerts":[{"state":"firing","name":"TargetDown","value":"26.6","labels":{"alertname":"TargetDown","job":"kubelet"},"annotations":{"summary":"down"},
               "activeAt":"2026-12-07T14:25:30Z","id":"3","restored":true}]},
   {"state":"","name":"job:up:sum","query":"sum by (job) (up)","duration":0,"keep_firing_for":0,"labels":{},"lastError":"",
    "evaluationTime":0.06,"lastEvaluation":"2026-12-08T21:39:44Z","health":"ok","type":"recording"}]},
 {"name":"records.only","file":"/etc/rules/records.yaml","interval":60,"rules":[
   {"name":"a:b","query":"sum(a)","health":"err","lastError":"boom","type":"recording"}]}]}}`

const targetsJSON = `{"status":"success","data":{"activeTargets":[
 {"discoveredLabels":{},"labels":{"job":"kubelet","instance":"10.0.0.1:10250"},"scrapePool":"serviceMonitor/kubelet/1","scrapeUrl":"https://10.0.0.1:10250/metrics/cadvisor",
  "lastError":"timeout","lastScrape":"2026-12-08T21:39:41.403Z","lastScrapeDuration":11.367,"lastSamplesScraped":0,"health":"down"},
 {"discoveredLabels":{"__address__":"10.0.0.2:9100"},"labels":{"job":"node"},"scrapePool":"node","scrapeUrl":"http://10.0.0.2:9100/metrics","lastError":"",
  "lastScrape":"2026-12-08T21:39:40Z","lastScrapeDuration":0.02,"health":"up"}],
 "droppedTargets":[{"discoveredLabels":{"__address__":"10.0.0.3:80"}}]}}`

const metadataJSON = `{"status":"success","data":{"up_time_seconds":[{"type":"gauge","help":"Uptime.","unit":"seconds"}],"http_requests_total":[{"type":"counter","help":"Requests."}]}}`

type fake struct {
	mu      sync.Mutex
	queries map[string]string // path -> raw query of the last call
	fail    bool
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.queries[r.URL.Path] = r.URL.RawQuery
	f.mu.Unlock()
	if f.fail {
		http.Error(w, `{"status":"error","error":"overloaded"}`, http.StatusServiceUnavailable)
		return
	}
	switch r.URL.Path {
	case "/api/v1/rules":
		_, _ = io.WriteString(w, rulesJSON)
	case "/api/v1/targets":
		_, _ = io.WriteString(w, targetsJSON)
	case "/api/v1/metadata":
		_, _ = io.WriteString(w, metadataJSON)
	default:
		http.NotFound(w, r)
	}
}

func (f *fake) query(path string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.queries[path]
}

var ext = labels.FromStrings("prometheus_replica", "vm-0")

func setup(t *testing.T, opts func(base string) Options) (*fake, *grpc.ClientConn, *Server) {
	t.Helper()
	f := &fake{queries: map[string]string{}}
	hs := httptest.NewServer(f)
	t.Cleanup(hs.Close)
	s := New(opts(hs.URL), slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	s.Register(gs)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return f, conn, s
}

func all(base string) Options {
	return Options{ExternalLabels: ext, RulesURL: base, TargetsURL: base, MetadataURL: base}
}

func str(ls *labelpb.ZLabelSet) string {
	var parts []string
	for _, l := range ls.GetLabels() {
		parts = append(parts, l.GetName()+"="+l.GetValue())
	}
	return strings.Join(parts, ",")
}

func rules(t *testing.T, c thanospb.RulesClient, typ thanospb.RulesRequest_Type) []*thanospb.RuleGroup {
	t.Helper()
	stream, err := c.Rules(context.Background(), &thanospb.RulesRequest{Type: typ})
	if err != nil {
		t.Fatal(err)
	}
	var out []*thanospb.RuleGroup
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, resp.GetGroup())
	}
}

func TestRules(t *testing.T) {
	f, conn, _ := setup(t, all)
	c := thanospb.NewRulesClient(conn)

	gs := rules(t, c, thanospb.RulesRequest_ALL)
	if len(gs) != 2 || gs[0].GetName() != "general.rules" || gs[0].GetFile() != "/etc/rules/general.yaml" || gs[0].GetInterval() != 30 ||
		gs[0].GetLastEvaluation().AsTime().Nanosecond() != 655227376 || len(gs[0].GetRules()) != 2 {
		t.Fatalf("groups: %v", gs)
	}
	if f.query("/api/v1/rules") != "" {
		t.Errorf("type sent for ALL: %q", f.query("/api/v1/rules"))
	}
	a := gs[0].GetRules()[0].GetAlert()
	if a == nil || a.GetName() != "TargetDown" || a.GetState() != thanospb.AlertState_FIRING || a.GetDurationSeconds() != 600 ||
		a.GetKeepFiringForSeconds() != 120 || a.GetHealth() != "ok" || a.GetEvaluationDurationSeconds() != 0.0073 {
		t.Fatalf("alert: %v", a)
	}
	// External labels on the rule (Thanos Query deduplicates replicas with them), not on the instances.
	if str(a.GetLabels()) != "prometheus_replica=vm-0,severity=warning" || str(a.GetAnnotations()) != "summary=down" {
		t.Errorf("rule labels %s annotations %s", str(a.GetLabels()), str(a.GetAnnotations()))
	}
	in := a.GetAlerts()
	if len(in) != 1 || str(in[0].GetLabels()) != "alertname=TargetDown,job=kubelet" || in[0].GetState() != thanospb.AlertState_FIRING ||
		in[0].GetValue() != "26.6" || in[0].GetActiveAt().AsTime().Hour() != 14 {
		t.Errorf("alert instances: %v", in)
	}
	rec := gs[0].GetRules()[1].GetRecording()
	if rec == nil || rec.GetName() != "job:up:sum" || str(rec.GetLabels()) != "prometheus_replica=vm-0" {
		t.Fatalf("recording rule: %v", rec)
	}
	if r := gs[1].GetRules()[0].GetRecording(); r.GetHealth() != "err" || r.GetLastError() != "boom" || r.GetLastEvaluation() != nil {
		t.Errorf("unevaluated rule: %v", r)
	}

	// Type filter: passed on like the sidecar, and applied locally as well.
	gs = rules(t, c, thanospb.RulesRequest_ALERT)
	if f.query("/api/v1/rules") != "type=alert" || len(gs) != 1 || len(gs[0].GetRules()) != 1 || gs[0].GetRules()[0].GetAlert() == nil {
		t.Errorf("alerts only: %q %v", f.query("/api/v1/rules"), gs)
	}
	gs = rules(t, c, thanospb.RulesRequest_RECORD)
	if f.query("/api/v1/rules") != "type=record" || len(gs) != 2 || len(gs[0].GetRules()) != 1 || gs[0].GetRules()[0].GetRecording() == nil {
		t.Errorf("records only: %q %v", f.query("/api/v1/rules"), gs)
	}
}

func targets(t *testing.T, c thanospb.TargetsClient, st thanospb.TargetsRequest_State) *thanospb.TargetDiscovery {
	t.Helper()
	stream, err := c.Targets(context.Background(), &thanospb.TargetsRequest{State: st})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	return resp.GetTargets()
}

func TestTargets(t *testing.T) {
	f, conn, _ := setup(t, all)
	c := thanospb.NewTargetsClient(conn)
	td := targets(t, c, thanospb.TargetsRequest_ANY)
	if len(td.GetActiveTargets()) != 2 || len(td.GetDroppedTargets()) != 1 {
		t.Fatalf("targets: %v", td)
	}
	a := td.GetActiveTargets()[0]
	if a.GetHealth() != thanospb.TargetHealth_DOWN || a.GetScrapePool() != "serviceMonitor/kubelet/1" || a.GetLastError() != "timeout" ||
		a.GetLastScrapeDuration() != 11.367 || a.GetLastScrape().AsTime().Second() != 41 ||
		str(a.GetLabels()) != "instance=10.0.0.1:10250,job=kubelet,prometheus_replica=vm-0" || str(a.GetDiscoveredLabels()) != "prometheus_replica=vm-0" {
		t.Errorf("active target: %v", a)
	}
	if td.GetActiveTargets()[1].GetHealth() != thanospb.TargetHealth_UP {
		t.Errorf("health up: %v", td.GetActiveTargets()[1])
	}
	if d := td.GetDroppedTargets()[0]; str(d.GetDiscoveredLabels()) != "__address__=10.0.0.3:80,prometheus_replica=vm-0" {
		t.Errorf("dropped target: %v", d)
	}
	td = targets(t, c, thanospb.TargetsRequest_ACTIVE)
	if f.query("/api/v1/targets") != "state=active" || len(td.GetActiveTargets()) != 2 || len(td.GetDroppedTargets()) != 0 {
		t.Errorf("active only: %q %v", f.query("/api/v1/targets"), td)
	}
	td = targets(t, c, thanospb.TargetsRequest_DROPPED)
	if f.query("/api/v1/targets") != "state=dropped" || len(td.GetActiveTargets()) != 0 || len(td.GetDroppedTargets()) != 1 {
		t.Errorf("dropped only: %q %v", f.query("/api/v1/targets"), td)
	}
}

func TestMetadata(t *testing.T) {
	f, conn, _ := setup(t, all)
	c := thanospb.NewMetadataClient(conn)
	for _, tc := range []struct {
		req   *thanospb.MetricMetadataRequest
		query string
	}{
		{&thanospb.MetricMetadataRequest{Limit: -1}, "deny_partial_response=1"},
		{&thanospb.MetricMetadataRequest{Metric: "up_time_seconds", Limit: 5}, "deny_partial_response=1&limit=5&metric=up_time_seconds"},
	} {
		stream, err := c.MetricMetadata(context.Background(), tc.req)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if f.query("/api/v1/metadata") != tc.query {
			t.Errorf("query %q, want %q", f.query("/api/v1/metadata"), tc.query)
		}
		md := resp.GetMetadata().GetMetadata()
		if m := md["up_time_seconds"].GetMetas(); len(md) != 2 || len(m) != 1 || m[0].GetType() != "gauge" || m[0].GetHelp() != "Uptime." || m[0].GetUnit() != "seconds" {
			t.Errorf("metadata: %v", md)
		}
	}
}

func TestErrorsAreUnavailable(t *testing.T) {
	f, conn, _ := setup(t, all)
	f.fail = true
	stream, err := thanospb.NewRulesClient(conn).Rules(context.Background(), &thanospb.RulesRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
}

func TestPartialVMSelectResponseIsAnError(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"status":"success","isPartial":true,"data":{}}`)
	}))
	defer hs.Close()
	s := New(Options{MetadataURL: hs.URL}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	var data map[string]any
	if err := s.get(context.Background(), hs.URL, "/api/v1/metadata", nil, &data); status.Code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
}

func TestOnlyEnabledAPIsAreServedAndAdvertised(t *testing.T) {
	_, conn, s := setup(t, func(base string) Options { return Options{ExternalLabels: ext, RulesURL: base} })
	info := &thanospb.InfoResponse{}
	s.ExtendInfo(info)
	if info.GetRules() == nil || info.GetTargets() != nil || info.GetMetricMetadata() != nil {
		t.Fatalf("info: %v", info)
	}
	stream, err := thanospb.NewTargetsClient(conn).Targets(context.Background(), &thanospb.TargetsRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("disabled API: want Unimplemented, got %v", err)
	}
}
