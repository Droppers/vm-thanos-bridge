// Package sidecarapi serves the Thanos APIs the Thanos sidecar proxies from
// Prometheus besides the StoreAPI: Rules (incl. alerts), Targets and metric
// Metadata. Like the sidecar, it calls the Prometheus-compatible HTTP APIs of
// the components that hold the data (vmalert for rules, vmsingle or vmagent for
// targets, vmsingle for metadata) and converts the JSON to Thanos' protobufs,
// adding the external labels to rule and target labels (Thanos Query
// deduplicates replicas with them).
package sidecarapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/labelpb"
)

// Options configures the APIs; an empty URL disables that API.
type Options struct {
	ExternalLabels labels.Labels
	RulesURL       string // vmalert
	TargetsURL     string // vmsingle (scraping itself) or vmagent
	MetadataURL    string // vmsingle
	Timeout        time.Duration
}

// Server implements thanos.Rules, thanos.Targets and thanos.Metadata.
type Server struct {
	thanospb.UnimplementedRulesServer
	thanospb.UnimplementedTargetsServer
	thanospb.UnimplementedMetadataServer

	opts     Options
	hc       *http.Client
	logger   log.Logger
	requests *prometheus.CounterVec
}

// New creates a Server.
func New(opts Options, logger log.Logger, reg prometheus.Registerer) *Server {
	if opts.Timeout <= 0 {
		opts.Timeout = 30 * time.Second
	}
	return &Server{
		opts: opts, hc: &http.Client{Timeout: opts.Timeout}, logger: logger,
		requests: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name: "vmbridge_sidecar_api_requests_total", Help: "Rules/Targets/Metadata API requests by API and result.",
		}, []string{"api", "result"}),
	}
}

// Register registers the enabled APIs on the gRPC server.
func (s *Server) Register(g *grpc.Server) {
	if s.opts.RulesURL != "" {
		thanospb.RegisterRulesServer(g, s)
	}
	if s.opts.TargetsURL != "" {
		thanospb.RegisterTargetsServer(g, s)
	}
	if s.opts.MetadataURL != "" {
		thanospb.RegisterMetadataServer(g, s)
	}
}

// ExtendInfo advertises the enabled APIs in an InfoAPI response (Thanos Query
// only calls APIs an endpoint advertises).
func (s *Server) ExtendInfo(r *thanospb.InfoResponse) {
	if s.opts.RulesURL != "" {
		r.Rules = &thanospb.RulesInfo{}
	}
	if s.opts.TargetsURL != "" {
		r.Targets = &thanospb.TargetsInfo{}
	}
	if s.opts.MetadataURL != "" {
		r.MetricMetadata = &thanospb.MetricMetadataInfo{}
	}
}

func (s *Server) observe(api string, err error) {
	result := "success"
	if err != nil {
		result = "error"
		level.Warn(s.logger).Log("msg", "sidecar API request failed", "api", api, "err", err)
	}
	s.requests.WithLabelValues(api, result).Inc()
}

// get fetches a Prometheus API response and decodes its data into v.
func (s *Server) get(ctx context.Context, base, path string, q url.Values, v any) error {
	u := strings.TrimRight(base, "/") + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "vm-thanos-bridge")
	resp, err := s.hc.Do(req)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	var env struct {
		Status    string          `json:"status"`
		Error     string          `json:"error"`
		IsPartial bool            `json:"isPartial"` // vmselect with unavailable vmstorage nodes
		Data      json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return status.Errorf(codes.Unavailable, "%s: %s: %.200s", path, resp.Status, body)
	}
	if env.Status != "success" {
		return status.Errorf(codes.Unavailable, "%s: %s: %s", path, resp.Status, env.Error)
	}
	if env.IsPartial {
		return status.Errorf(codes.Unavailable, "%s: partial response (some vmstorage nodes are unavailable)", path)
	}
	if err := json.Unmarshal(env.Data, v); err != nil {
		return status.Errorf(codes.Internal, "%s: decode: %v", path, err)
	}
	return nil
}

// zlabels converts a label map, adding the external labels (they win, like
// labelpb.ExtendSortedLabels in Thanos).
func zlabels(m map[string]string, ext labels.Labels) *labelpb.ZLabelSet {
	b := labels.NewBuilder(labels.FromMap(m))
	ext.Range(func(l labels.Label) { b.Set(l.Name, l.Value) })
	return plain(b.Labels())
}

func plain(ls labels.Labels) *labelpb.ZLabelSet {
	out := &labelpb.ZLabelSet{}
	ls.Range(func(l labels.Label) { out.Labels = append(out.Labels, &labelpb.Label{Name: l.Name, Value: l.Value}) })
	return out
}

func ts(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// ---------------------------------------------------------------------------
// Rules

type promGroup struct {
	Name           string     `json:"name"`
	File           string     `json:"file"`
	Rules          []promRule `json:"rules"`
	Interval       float64    `json:"interval"`
	EvaluationTime float64    `json:"evaluationTime"`
	LastEvaluation *time.Time `json:"lastEvaluation"`
	Limit          int64      `json:"limit"`
}

type promRule struct {
	Type           string            `json:"type"`
	Name           string            `json:"name"`
	Query          string            `json:"query"`
	State          string            `json:"state"`
	Duration       float64           `json:"duration"`
	KeepFiringFor  *float64          `json:"keepFiringFor"`   // Prometheus
	KeepFiringFor2 *float64          `json:"keep_firing_for"` // vmalert
	Labels         map[string]string `json:"labels"`
	Annotations    map[string]string `json:"annotations"`
	Alerts         []promAlert       `json:"alerts"`
	Health         string            `json:"health"`
	LastError      string            `json:"lastError"`
	EvaluationTime float64           `json:"evaluationTime"`
	LastEvaluation *time.Time        `json:"lastEvaluation"`
}

type promAlert struct {
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	State       string            `json:"state"`
	ActiveAt    *time.Time        `json:"activeAt"`
	Value       string            `json:"value"`
}

func alertState(s string) thanospb.AlertState {
	if v, ok := thanospb.AlertState_value[strings.ToUpper(s)]; ok {
		return thanospb.AlertState(v)
	}
	return thanospb.AlertState_UNKNOWN
}

// convertRule converts one rule; nil for unknown types.
func convertRule(r promRule, ext labels.Labels) *thanospb.Rule {
	switch strings.ToLower(r.Type) {
	case "recording":
		return &thanospb.Rule{Result: &thanospb.Rule_Recording{Recording: &thanospb.RecordingRule{
			Name: r.Name, Query: r.Query, Labels: zlabels(r.Labels, ext), Health: r.Health, LastError: r.LastError,
			EvaluationDurationSeconds: r.EvaluationTime, LastEvaluation: ts(r.LastEvaluation),
		}}}
	case "alerting":
		a := &thanospb.Alert{
			State: alertState(r.State), Name: r.Name, Query: r.Query, DurationSeconds: r.Duration,
			Labels: zlabels(r.Labels, ext), Annotations: zlabels(r.Annotations, labels.EmptyLabels()),
			Health: r.Health, LastError: r.LastError, EvaluationDurationSeconds: r.EvaluationTime, LastEvaluation: ts(r.LastEvaluation),
			Alerts: make([]*thanospb.AlertInstance, 0, len(r.Alerts)),
		}
		switch {
		case r.KeepFiringFor != nil:
			a.KeepFiringForSeconds = *r.KeepFiringFor
		case r.KeepFiringFor2 != nil:
			a.KeepFiringForSeconds = *r.KeepFiringFor2
		}
		// Like the sidecar: external labels on the rule, alert instances as reported.
		for _, al := range r.Alerts {
			a.Alerts = append(a.Alerts, &thanospb.AlertInstance{
				Labels: zlabels(al.Labels, labels.EmptyLabels()), Annotations: zlabels(al.Annotations, labels.EmptyLabels()),
				State: alertState(al.State), ActiveAt: ts(al.ActiveAt), Value: al.Value,
			})
		}
		return &thanospb.Rule{Result: &thanospb.Rule_Alert{Alert: a}}
	}
	return nil
}

// Rules implements thanos.Rules: all rule groups of vmalert.
func (s *Server) Rules(r *thanospb.RulesRequest, srv thanospb.Rules_RulesServer) (err error) {
	defer func() { s.observe("rules", err) }()
	q := url.Values{}
	want := ""
	switch r.GetType() {
	case thanospb.RulesRequest_ALERT:
		want = "alerting"
		q.Set("type", "alert")
	case thanospb.RulesRequest_RECORD:
		want = "recording"
		q.Set("type", "record")
	}
	var data struct {
		Groups []promGroup `json:"groups"`
	}
	if err := s.get(srv.Context(), s.opts.RulesURL, "/api/v1/rules", q, &data); err != nil {
		return err
	}
	for _, g := range data.Groups {
		out := &thanospb.RuleGroup{Name: g.Name, File: g.File, Interval: g.Interval, EvaluationDurationSeconds: g.EvaluationTime,
			LastEvaluation: ts(g.LastEvaluation), Limit: g.Limit}
		for _, pr := range g.Rules {
			if want != "" && !strings.EqualFold(pr.Type, want) {
				continue // in case the type filter is not supported
			}
			if rule := convertRule(pr, s.opts.ExternalLabels); rule != nil {
				out.Rules = append(out.Rules, rule)
			}
		}
		if want != "" && len(out.Rules) == 0 {
			continue
		}
		if err := srv.Send(&thanospb.RulesResponse{Result: &thanospb.RulesResponse_Group{Group: out}}); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Targets

type promTarget struct {
	DiscoveredLabels   map[string]string `json:"discoveredLabels"`
	Labels             map[string]string `json:"labels"`
	ScrapePool         string            `json:"scrapePool"`
	ScrapeURL          string            `json:"scrapeUrl"`
	GlobalURL          string            `json:"globalUrl"`
	LastError          string            `json:"lastError"`
	LastScrape         *time.Time        `json:"lastScrape"`
	LastScrapeDuration float64           `json:"lastScrapeDuration"`
	Health             string            `json:"health"`
}

func health(h string) thanospb.TargetHealth {
	switch strings.ToLower(h) {
	case "up":
		return thanospb.TargetHealth_UP
	case "down":
		return thanospb.TargetHealth_DOWN
	}
	return thanospb.TargetHealth_HEALTH_UNKNOWN
}

// Targets implements thanos.Targets: the scrape targets of vmsingle or vmagent.
func (s *Server) Targets(r *thanospb.TargetsRequest, srv thanospb.Targets_TargetsServer) (err error) {
	defer func() { s.observe("targets", err) }()
	q := url.Values{}
	switch r.GetState() {
	case thanospb.TargetsRequest_ACTIVE:
		q.Set("state", "active")
	case thanospb.TargetsRequest_DROPPED:
		q.Set("state", "dropped")
	}
	var data struct {
		Active  []promTarget `json:"activeTargets"`
		Dropped []promTarget `json:"droppedTargets"`
	}
	if err := s.get(srv.Context(), s.opts.TargetsURL, "/api/v1/targets", q, &data); err != nil {
		return err
	}
	ext := s.opts.ExternalLabels
	out := &thanospb.TargetDiscovery{}
	if r.GetState() != thanospb.TargetsRequest_DROPPED {
		for _, t := range data.Active {
			out.ActiveTargets = append(out.ActiveTargets, &thanospb.ActiveTarget{
				DiscoveredLabels: zlabels(t.DiscoveredLabels, ext), Labels: zlabels(t.Labels, ext),
				ScrapePool: t.ScrapePool, ScrapeUrl: t.ScrapeURL, GlobalUrl: t.GlobalURL, LastError: t.LastError,
				LastScrape: ts(t.LastScrape), LastScrapeDuration: t.LastScrapeDuration, Health: health(t.Health),
			})
		}
	}
	if r.GetState() != thanospb.TargetsRequest_ACTIVE {
		for _, t := range data.Dropped {
			out.DroppedTargets = append(out.DroppedTargets, &thanospb.DroppedTarget{DiscoveredLabels: zlabels(t.DiscoveredLabels, ext)})
		}
	}
	return srv.Send(&thanospb.TargetsResponse{Result: &thanospb.TargetsResponse_Targets{Targets: out}})
}

// ---------------------------------------------------------------------------
// Metadata

// MetricMetadata implements thanos.Metadata: HELP/TYPE/UNIT per metric name.
func (s *Server) MetricMetadata(r *thanospb.MetricMetadataRequest, srv thanospb.Metadata_MetricMetadataServer) (err error) {
	defer func() { s.observe("metadata", err) }()
	q := url.Values{"deny_partial_response": {"1"}} // vmselect; ignored elsewhere
	if r.GetMetric() != "" {
		q.Set("metric", r.GetMetric())
	}
	if r.GetLimit() >= 0 { // like Thanos' Prometheus client: -1 = no limit
		q.Set("limit", strconv.Itoa(int(r.GetLimit())))
	}
	var data map[string][]struct {
		Type string `json:"type"`
		Help string `json:"help"`
		Unit string `json:"unit"`
	}
	if err := s.get(srv.Context(), s.opts.MetadataURL, "/api/v1/metadata", q, &data); err != nil {
		return err
	}
	out := &thanospb.MetricMetadata{Metadata: make(map[string]*thanospb.MetricMetadataEntry, len(data))}
	names := make([]string, 0, len(data))
	for n := range data {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		e := &thanospb.MetricMetadataEntry{}
		for _, m := range data[n] {
			e.Metas = append(e.Metas, &thanospb.Meta{Type: m.Type, Help: m.Help, Unit: m.Unit})
		}
		out.Metadata[n] = e
	}
	return srv.Send(&thanospb.MetricMetadataResponse{Result: &thanospb.MetricMetadataResponse_Metadata{Metadata: out}})
}
