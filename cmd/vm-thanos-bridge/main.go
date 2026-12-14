// Command vm-thanos-bridge exposes VictoriaMetrics to Thanos: a StoreAPI for
// recent data and a shipper that uploads 2h TSDB blocks to object storage.
// It is a drop-in replacement for the Thanos sidecar next to vmsingle.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	httppprof "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"

	"github.com/Droppers/vm-thanos-bridge/internal/logging"
	"github.com/Droppers/vm-thanos-bridge/pkg/blockbuilder"
	"github.com/Droppers/vm-thanos-bridge/pkg/nativehist"
	"github.com/Droppers/vm-thanos-bridge/pkg/promconfig"
	"github.com/Droppers/vm-thanos-bridge/pkg/shipper"
	"github.com/Droppers/vm-thanos-bridge/pkg/sidecarapi"
	"github.com/Droppers/vm-thanos-bridge/pkg/store"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/tlsconfig"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

func parseLabels(kvs []string) (labels.Labels, error) {
	b := labels.NewBuilder(labels.EmptyLabels())
	for _, kv := range kvs {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			return labels.EmptyLabels(), fmt.Errorf("invalid label %q, want name=value", kv)
		}
		b.Set(k, strings.Trim(v, `"`))
	}
	return b.Labels(), nil
}

func parseTime(s string) (int64, error) {
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
		return ms, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return 0, fmt.Errorf("time %q: want unix ms or RFC3339", s)
	}
	return t.UnixMilli(), nil
}

func newLogger(lvl string) *slog.Logger {
	return logging.New(os.Stderr, logging.ParseLevel(lvl))
}

func loadBucket(logger *slog.Logger, file, inline string) (objstore.Bucket, error) {
	conf := []byte(inline)
	if file != "" {
		var err error
		if conf, err = os.ReadFile(file); err != nil {
			return nil, err
		}
	}
	if len(strings.TrimSpace(string(conf))) == 0 {
		return nil, nil
	}
	return client.NewBucket(logging.GoKit(logger), conf, "vm-thanos-bridge", nil)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: vm-thanos-bridge <run|promconfig-sync|build-block|verify|version> [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = cmdRun(os.Args[2:])
	case "promconfig-sync":
		err = cmdPromConfigSync(os.Args[2:])
	case "build-block":
		err = cmdBuildBlock(os.Args[2:])
	case "verify":
		err = cmdVerify(os.Args[2:])
	case "version", "--version", "-version":
		fmt.Printf("vm-thanos-bridge %s (revision %s, %s)\n", version, revision(), runtime.Version())
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// replicaOrdinal returns the StatefulSet ordinal (trailing "-N") of $POD_NAME or
// the hostname, or 0.
func replicaOrdinal() int {
	name := os.Getenv("POD_NAME")
	if name == "" {
		name, _ = os.Hostname()
	}
	i := strings.LastIndexByte(name, '-')
	if i < 0 {
		return 0
	}
	n, err := strconv.Atoi(name[i+1:])
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// ---------------------------------------------------------------------------

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	var (
		extLabels      multiFlag
		logLevel       = fs.String("log.level", "info", "debug|info|warn")
		vmURL          = fs.String("vm.url", "http://localhost:8428", "VictoriaMetrics URL: single-node, or vmselect with tenant, e.g. http://vmselect:8481/select/0/prometheus")
		vmTimeout      = fs.Duration("vm.timeout", 30*time.Minute, "HTTP timeout for VictoriaMetrics requests (window exports can be long)")
		grpcAddr       = fs.String("grpc.address", ":10901", "StoreAPI/InfoAPI listen address")
		grpcTLSCert    = fs.String("grpc.tls-cert", "", "TLS certificate for the gRPC server (PEM; empty = plaintext gRPC); reloaded when the file changes")
		grpcTLSKey     = fs.String("grpc.tls-key", "", "TLS key for the gRPC server (PEM)")
		grpcTLSCA      = fs.String("grpc.tls-client-ca", "", "CA to verify client certificates against (PEM): enables mutual TLS, clients without a valid certificate are rejected")
		grpcTLSMin     = fs.String("grpc.tls-min-version", "1.3", "minimum TLS version of the gRPC server: 1.0, 1.1, 1.2 or 1.3")
		httpAddr       = fs.String("http.address", ":10902", "metrics/health listen address")
		enablePprof    = fs.Bool("http.enable-pprof", false, "serve /debug/pprof on the HTTP address (unauthenticated)")
		objFile        = fs.String("objstore.config-file", "", "Thanos objstore config file (empty disables shipping)")
		objInline      = fs.String("objstore.config", "", "Thanos objstore config (inline YAML)")
		retention      = fs.Duration("store.retention", 48*time.Hour, "VictoriaMetrics retention; the StoreAPI never serves older data")
		storeWindow    = fs.Duration("store.window", 6*time.Hour, "serve at least this far back, plus everything not yet in the bucket (0 = full retention)")
		maxSamples     = fs.Int64("store.max-samples", 50_000_000, "max samples per Series() call (0 = unlimited)")
		storeTmpDir    = fs.String("store.tmp-dir", "", "spill dir for sorting large Series() results (default <shipper.dir>/store-tmp)")
		sortBufferMB   = fs.Int("store.sort-buffer-mb", 64, "in-memory sort budget per Series() call before spilling (MiB)")
		exportReduce   = fs.Bool("store.export-reduce-mem", false, "with --store.export-format=json: use reduce_mem_usage exports for every Series() call (flat VM memory, ~6x more data for live series)")
		storeFormat    = fs.String("store.export-format", "native", "export used by Series(): native (/api/v1/export/native; falls back to json if it can't be decoded) or json (/api/v1/export)")
		maxConcurrent  = fs.Int("store.max-concurrent-series", 4, "max concurrent Series() exports from VictoriaMetrics")
		coalesceWait   = fs.Duration("store.coalesce-wait", 100*time.Millisecond, "how long the shards of a sharded query wait for each other to share one export")
		handoffGrace   = fs.Duration("shipper.handoff-grace", 30*time.Minute, "keep serving a window via StoreAPI this long after its upload (Store Gateway sync + Query endpoint refresh)")
		shipDir        = fs.String("shipper.dir", "/data/vmbridge", "working dir for block builds and shipper state (use a PVC)")
		blockDuration  = fs.Duration("shipper.block-duration", 2*time.Hour, "block window size")
		uploadDelay    = fs.Duration("shipper.upload-delay", 30*time.Minute, "wait after a window closes before building it")
		stagger        = fs.Duration("shipper.stagger-per-ordinal", 0, "extra upload delay per replica ordinal (trailing -N of $POD_NAME or the hostname), so replicas don't build blocks at the same time")
		maxBackoff     = fs.Duration("shipper.max-backoff", 30*time.Minute, "maximum retry backoff after failed windows or object storage errors")
		backfill       = fs.Duration("shipper.initial-backfill", 0, "on first start, also ship windows this far back")
		maxCatchUp     = fs.Duration("shipper.max-catch-up", 44*time.Hour, "never build windows older than this (keep below VM retention)")
		shipInterval   = fs.Duration("shipper.interval", time.Minute, "how often to look for closed windows")
		runBufferMB    = fs.Int("shipper.run-buffer-mb", 64, "in-memory buffer before spilling a sorted run (MiB)")
		scanBucket     = fs.Bool("shipper.scan-bucket", true, "scan the bucket on startup for existing coverage and overlapping blocks")
		coalesce       = fs.Int("shipper.coalesce-samples", 0, "samples kept to join a series' fragments before encoding (0 = default 2Mi, about 64MiB; negative = off); more helps when VictoriaMetrics has many CPUs")
		shutdownUpload = fs.Duration("shipper.shutdown-upload-timeout", 5*time.Minute, "on shutdown, let an upload in progress finish for up to this long (0 = abort it; a second signal aborts right away); set the pod's terminationGracePeriodSeconds above it")
		exportFormat   = fs.String("shipper.export-format", "native", "export used to build blocks: native (/api/v1/export/native, VictoriaMetrics' storage blocks: about a third of the CPU of json on both sides; falls back to json if it can't be decoded) or json (/api/v1/export)")
		rulesURL       = fs.String("rules.url", "", "vmalert URL for the Thanos Rules API (rules and alerts; empty disables it)")
		targetsURL     = fs.String("targets.url", "", "URL serving /api/v1/targets for the Thanos Targets API (default --vm.url, or disabled if that is vmselect; \"none\" disables it), e.g. vmagent")
		metadataURL    = fs.String("metadata.url", "", "URL serving /api/v1/metadata for the Thanos Metadata API (default --vm.url; \"none\" disables it)")
		nativeHist     = fs.String("native-histograms", "none", "also serve and ship VictoriaMetrics' vmrange histograms as native histograms: exponential (Prometheus/OpenTelemetry native histograms, rebuilt with their schema), victoriametrics (VictoriaMetrics' own histograms, as native histograms with custom buckets), all, or none; the vmrange series stay as they are")
	)
	var replicaLabels multiFlag
	fs.Var(&extLabels, "label", "external label name=value (repeatable), e.g. prometheus_replica=$(POD_NAME)")
	fs.Var(&replicaLabels, "replica-label", "external label Thanos deduplicates on (repeatable, default prometheus_replica)")
	_ = fs.Parse(args)
	if len(replicaLabels) == 0 {
		replicaLabels = multiFlag{"prometheus_replica"}
	}

	logger := newLogger(*logLevel)
	ext, err := parseLabels(extLabels)
	if err != nil {
		return err
	}
	if ext.IsEmpty() {
		return errors.New("at least one --label is required (Thanos needs external labels)")
	}
	layouts, err := nativehist.ParseLayouts(*nativeHist)
	if err != nil {
		return fmt.Errorf("--native-histograms: %w", err)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registerBuildInfo(reg)
	var histMetrics *nativehist.Metrics
	if layouts != 0 {
		histMetrics = nativehist.NewMetrics(reg)
		logger.Info("serving vmrange histograms as native histograms", "layouts", layouts.String())
	}

	vmc, err := vm.New(*vmURL, *vmTimeout)
	if err != nil {
		return err
	}
	extraDelay := time.Duration(replicaOrdinal()) * *stagger
	if *storeTmpDir == "" {
		*storeTmpDir = filepath.Join(*shipDir, "store-tmp")
	}
	storeExportFormat, err := vm.ParseExportFormat(*storeFormat)
	if err != nil {
		return err
	}
	storeOpts := store.Options{ExportFormat: storeExportFormat, ExternalLabels: ext, ReplicaLabels: replicaLabels, Retention: *retention, Window: *storeWindow, MaxSamplesPerRequest: *maxSamples,
		TmpDir: *storeTmpDir, SortBufferBytes: *sortBufferMB << 20, ExportReduceMem: *exportReduce, MaxConcurrentSeries: *maxConcurrent,
		CoalesceWait: *coalesceWait, NativeHistograms: layouts, HistogramMetrics: histMetrics}

	// Shipper (created first: the store's MinTime depends on what is shipped).
	bkt, err := loadBucket(logger.With("component", "objstore"), *objFile, *objInline)
	if err != nil {
		return fmt.Errorf("objstore: %w", err)
	}
	var sh *shipper.Shipper
	if bkt == nil {
		logger.Warn("no objstore config, shipping disabled (StoreAPI serves full retention)")
		storeOpts.Window = 0
	} else {
		defer bkt.Close()
		// A window must be built while VictoriaMetrics still has all of it.
		if need := *maxCatchUp + *blockDuration + *uploadDelay + extraDelay; *maxCatchUp > 0 && need >= *retention {
			return fmt.Errorf("--shipper.max-catch-up (%s) + block duration + upload delay (incl. stagger) = %s must stay below --store.retention (%s)",
				*maxCatchUp, need, *retention)
		}
		format, err := vm.ParseExportFormat(*exportFormat)
		if err != nil {
			return err
		}
		sh, err = shipper.New(logger.With("component", "shipper"), vmc, bkt, shipper.Options{
			BlockDuration:    *blockDuration,
			UploadDelay:      *uploadDelay,
			ExtraUploadDelay: extraDelay,
			MaxBackoff:       *maxBackoff,
			InitialBackfill:  *backfill,
			MaxCatchUp:       *maxCatchUp,
			Retention:        *retention,
			HandoffGrace:     *handoffGrace,
			ReplicaLabels:    replicaLabels,
			Interval:         *shipInterval,
			Dir:              *shipDir,
			RunBufferBytes:   *runBufferMB << 20,
			ExternalLabels:   ext,
			ScanBucket:       *scanBucket,
			ExportFormat:     format,
			CoalesceSamples:  *coalesce,
			NativeHistograms: layouts,
			HistogramMetrics: histMetrics,

			ShutdownUploadTimeout: *shutdownUpload,
		}, reg)
		if err != nil {
			return err
		}
		storeOpts.OldestUnshipped = sh.OldestUnshipped
		storeOpts.ChunkWindow = blockDuration.Milliseconds()
		storeOpts.InBucket = sh.UploadedWindow
	}
	st := store.New(vmc, storeOpts, logger.With("component", "store"), reg)

	tlsOpts := tlsconfig.ServerOptions{CertFile: *grpcTLSCert, KeyFile: *grpcTLSKey, ClientCAFile: *grpcTLSCA, MinVersion: *grpcTLSMin}
	tlsCfg, err := tlsconfig.Server(tlsOpts)
	if err != nil {
		return fmt.Errorf("gRPC TLS: %w", err)
	}

	ctx, cancel := signalContext()
	defer cancel()
	errc := make(chan error, 3)

	// gRPC.
	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		return err
	}
	grpcOpts := []grpc.ServerOption{
		grpc.MaxSendMsgSize(1<<31 - 1),
		grpc.MaxRecvMsgSize(16 << 20),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	}
	if tlsCfg != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	srv := grpc.NewServer(grpcOpts...)
	thanospb.RegisterStoreServer(srv, st)
	orDefault := func(u string) string {
		switch u {
		case "none":
			return ""
		case "":
			return *vmURL
		}
		return u
	}
	targets := orDefault(*targetsURL)
	if *targetsURL == "" && vmc.IsCluster() {
		targets = "" // vmselect has no targets API: in a cluster, vmagent scrapes
		logger.Info("Targets API disabled: --vm.url is vmselect; set --targets.url to vmagent to enable it")
	}
	api := sidecarapi.New(sidecarapi.Options{ExternalLabels: ext, RulesURL: *rulesURL, TargetsURL: targets,
		MetadataURL: orDefault(*metadataURL)}, logger.With("component", "sidecar-api"), reg)
	api.Register(srv)
	thanospb.RegisterInfoServer(srv, &infoServer{st: st, api: api})
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	go func() { errc <- srv.Serve(lis) }()
	grpcSecurity := "plaintext"
	switch {
	case tlsCfg != nil && tlsOpts.ClientCAFile != "":
		grpcSecurity = "mutual TLS"
	case tlsCfg != nil:
		grpcSecurity = "TLS"
	}
	logger.Info("StoreAPI listening", "version", version, "addr", *grpcAddr, "security", grpcSecurity,
		"external_labels", ext.String(), "extra_upload_delay", extraDelay)

	// HTTP.
	mux := http.NewServeMux()
	if *enablePprof {
		mux.HandleFunc("/debug/pprof/", httppprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", httppprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", httppprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", httppprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", httppprof.Trace)
	}
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/-/healthy", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("OK\n")) })
	mux.HandleFunc("/-/ready", func(w http.ResponseWriter, r *http.Request) {
		cctx, c := context.WithTimeout(r.Context(), 3*time.Second)
		defer c()
		if err := vmc.Healthy(cctx); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("OK\n"))
	})
	hsrv := &http.Server{Addr: *httpAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { errc <- hsrv.ListenAndServe() }()

	shipperDone := make(chan struct{})
	if sh != nil {
		go func() {
			defer close(shipperDone)
			if err := sh.Run(ctx); err != nil {
				errc <- err
			}
		}()
	} else {
		close(shipperDone)
	}

	var componentErr error
	select {
	case <-ctx.Done():
	case componentErr = <-errc:
		if componentErr != nil {
			logger.Error("component failed", "err", componentErr)
		}
	}
	// Also restores the default signal handling: a second signal stops the
	// process right away.
	cancel()
	// Let the shipper finish an upload in progress (bounded by
	// --shipper.shutdown-upload-timeout) while the StoreAPI keeps serving.
	select {
	case <-shipperDone:
	case <-time.After(time.Second):
		logger.Info("waiting for the shipper to stop (a second signal stops right away)")
		<-shipperDone
	}
	hs.Shutdown()
	stopGRPC(srv, 5*time.Second)
	sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	_ = hsrv.Shutdown(sctx)
	return componentErr
}

func stopGRPC(srv *grpc.Server, grace time.Duration) {
	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		srv.Stop()
	}
}

// infoServer advertises the StoreAPI and the enabled Rules/Targets/Metadata APIs.
type infoServer struct {
	thanospb.UnimplementedInfoServer
	st  *store.Store
	api *sidecarapi.Server
}

func (i *infoServer) Info(ctx context.Context, r *thanospb.InfoRequest) (*thanospb.InfoResponse, error) {
	resp, err := i.st.Info(ctx, r)
	if err != nil {
		return nil, err
	}
	i.api.ExtendInfo(resp)
	return resp, nil
}

// ---------------------------------------------------------------------------

func cmdPromConfigSync(args []string) error {
	fs := flag.NewFlagSet("promconfig-sync", flag.ExitOnError)
	var env multiFlag
	in := fs.String("in", "/etc/prometheus/config/prometheus.yaml.gz", "operator-generated Prometheus config (gzip or plain)")
	out := fs.String("out", "/etc/vmagent/config_out/scrape.yaml", "output scrape config for vmagent")
	interval := fs.Duration("interval", 30*time.Second, "sync interval")
	once := fs.Bool("once", false, "render once and exit (use as init container)")
	logLevel := fs.String("log.level", "info", "debug|info|warn")
	fs.Var(&env, "env", "NAME=VALUE substituted for $(NAME) (repeatable)")
	_ = fs.Parse(args)

	envs := map[string]string{"SHARD": "0"}
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		envs[k] = v
	}
	opts := promconfig.Options{In: *in, Out: *out, Env: envs, Interval: *interval}
	logger := newLogger(*logLevel)
	if *once {
		// Retry for a while: the operator may not have written the secret yet.
		var err error
		for i := 0; i < 60; i++ {
			var notes []string
			if _, notes, err = promconfig.SyncOnce(opts); err == nil {
				logger.Info("scrape config rendered", "out", *out)
				for _, n := range notes {
					logger.Warn("scrape setting differs from Prometheus", "detail", n)
				}
				return nil
			}
			time.Sleep(2 * time.Second)
		}
		return err
	}
	ctx, cancel := signalContext()
	defer cancel()
	return promconfig.Run(ctx, logger, opts)
}

// ---------------------------------------------------------------------------

func cmdBuildBlock(args []string) error {
	fs := flag.NewFlagSet("build-block", flag.ExitOnError)
	var extLabels multiFlag
	vmURL := fs.String("vm.url", "http://localhost:8428", "VictoriaMetrics URL")
	dir := fs.String("dir", "./blocks", "output dir")
	mintS := fs.String("mint", "", "window start (unix ms or RFC3339)")
	maxtS := fs.String("maxt", "", "window end, exclusive (unix ms or RFC3339)")
	runBufferMB := fs.Int("run-buffer-mb", 64, "run buffer (MiB)")
	objFile := fs.String("objstore.config-file", "", "if set, upload the block")
	keep := fs.Bool("keep", true, "keep the local block after upload")
	heapProfile := fs.String("heap-profile", "", "write a heap profile at peak heap usage to this file")
	cpuProfile := fs.String("cpu-profile", "", "write a CPU profile of the build (export, encoding, writing, upload) to this file")
	format := fs.String("format", "native", "export format: native or json")
	coalesce := fs.Int("coalesce-samples", 0, "sample budget for joining a series' fragments before encoding (0 = default, negative = off)")
	nativeHist := fs.String("native-histograms", "none", "also write vmrange histograms as native histograms: exponential, victoriametrics, all or none (use the same as the running bridges)")
	fs.Var(&extLabels, "label", "external label name=value (repeatable)")
	_ = fs.Parse(args)
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			return err
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			return err
		}
		defer func() { pprof.StopCPUProfile(); f.Close() }()
	}

	logger := newLogger("info")
	ext, err := parseLabels(extLabels)
	if err != nil {
		return err
	}
	mint, err := parseTime(*mintS)
	if err != nil {
		return err
	}
	maxt, err := parseTime(*maxtS)
	if err != nil {
		return err
	}
	vmc, err := vm.New(*vmURL, 2*time.Hour)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return err
	}
	ctx, cancel := signalContext()
	defer cancel()

	// Sample heap usage while building.
	var peakHeap uint64
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				runtime.ReadMemStats(&ms)
				if ms.HeapInuse > peakHeap && *heapProfile != "" && ms.HeapInuse > peakHeap+16<<20 {
					if f, err := os.Create(*heapProfile); err == nil {
						_ = pprof.WriteHeapProfile(f)
						_ = f.Close()
					}
				}
				peakHeap = max(peakHeap, ms.HeapInuse)
			}
		}
	}()

	exportFormat, err := vm.ParseExportFormat(*format)
	if err != nil {
		return err
	}
	layouts, err := nativehist.ParseLayouts(*nativeHist)
	if err != nil {
		return fmt.Errorf("--native-histograms: %w", err)
	}
	start := time.Now()
	st, err := blockbuilder.Build(ctx, logger, blockbuilder.Options{Dir: *dir, RunBufferBytes: *runBufferMB << 20, ExternalLabels: ext, CoalesceSamples: *coalesce,
		NativeHistograms: layouts, HistogramBases: func(ctx context.Context, mint, maxt int64) (map[string]struct{}, error) {
			return nativehist.FetchBases(ctx, vmc, layouts, mint, maxt)
		}}, mint, maxt,
		func(ctx context.Context, fn func(*vm.Series) error) error {
			return vmc.ExportWindow(ctx, mint, maxt-1, exportFormat, fn)
		})
	close(stop)
	if err != nil {
		return err
	}
	if *objFile != "" {
		bkt, err := loadBucket(logger, *objFile, "")
		if err != nil {
			return err
		}
		if bkt == nil {
			return errors.New("empty object store configuration")
		}
		defer bkt.Close()
		if _, err := blockbuilder.Upload(ctx, logger, bkt, st.Dir); err != nil {
			return err
		}
		if !*keep {
			_ = os.RemoveAll(st.Dir)
		}
	}
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	maxRSS := uint64(ru.Maxrss) // bytes on darwin, KiB on linux
	if runtime.GOOS == "linux" {
		maxRSS *= 1024
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"ulid": st.ULID.String(), "dir": st.Dir, "series": st.Series, "chunks": st.Chunks, "samples": st.Samples,
		"histogram_series": st.HistogramSeries, "histogram_samples": st.HistogramSamples,
		"runs": st.Runs, "fragmented": st.FragmentedSeries, "coalesced": st.Coalesced,
		"ingest_seconds": st.IngestDuration.Seconds(), "write_seconds": st.WriteDuration.Seconds(), "total_seconds": time.Since(start).Seconds(),
		"peak_heap_inuse_mib": peakHeap >> 20, "max_rss_mib": maxRSS >> 20,
	})
}
