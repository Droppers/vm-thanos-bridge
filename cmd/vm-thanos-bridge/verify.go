package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Droppers/vm-thanos-bridge/pkg/store"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/verify"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

// cmdVerify runs the battle tests continuously and exposes the results as metrics:
//   - differential fuzzer: random StoreAPI requests answered by Thanos Store Gateway
//     (from the blocks a replica uploaded) and by the bridge code in-process (from the
//     same replica's VictoriaMetrics) must match sample for sample;
//   - query checks: Thanos Query vs Query Frontend (exact) and vs a reference stack
//     (Prometheus + sidecar, per-query tolerance).
func cmdVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	var (
		extLabels  multiFlag
		dropLabels multiFlag
		logLevel   = fs.String("log.level", "info", "debug|info|warn")
		httpAddr   = fs.String("http.address", ":10902", "metrics and results (/mismatches, /queries) listen address")

		vmURL       = fs.String("vm.url", "", "VictoriaMetrics of the replica under test (empty disables the fuzzer)")
		storeAddr   = fs.String("store.address", "", "Thanos Store Gateway gRPC address (reference for the fuzzer)")
		retention   = fs.Duration("store.retention", 48*time.Hour, "VictoriaMetrics retention")
		chunkWindow = fs.Duration("fuzz.chunk-window", 2*time.Hour, "block duration of the shipper")
		fuzzPause   = fs.Duration("fuzz.interval", 5*time.Second, "pause between fuzz cases")
		maxSeries   = fs.Int("fuzz.max-series", 5000, "re-roll requests selecting more series")
		maxSamples  = fs.Int64("fuzz.max-samples", 2_000_000, "shrink the time range above this sample estimate")
		maxAge      = fs.Duration("fuzz.max-age", 40*time.Hour, "never request older data (stay inside VictoriaMetrics' retention)")
		timeout     = fs.Duration("fuzz.timeout", 2*time.Minute, "timeout per request")
		seed        = fs.Int64("fuzz.seed", 0, "random seed (0 = time based)")
		recheck     = fs.Duration("fuzz.recheck-delay", 30*time.Second, "run cases with differences again after this delay to tell transient from persistent ones (negative disables)")
		replay      = fs.String("replay", "", "replay the cases in this file (JSON from the /mismatches page) once, print the results and exit")
		tmpDir      = fs.String("tmp-dir", os.TempDir()+"/vmverify", "spill dir of the in-process bridge")
		storeFormat = fs.String("store.export-format", "native", "export used by the in-process bridge: native or json")

		queryURL      = fs.String("query.url", "", "Thanos Query of the stack under test (empty disables the query checks)")
		frontendURL   = fs.String("query.frontend-url", "", "its Query Frontend (exact comparison with Query, both without dedup)")
		frontendSplit = fs.Duration("query.frontend-split-interval", 4*time.Hour, "the frontend's --query-range.split-interval (Query is split the same way)")
		referenceURL  = fs.String("query.reference-url", "", "Thanos Query of the reference stack (comparison with tolerance)")
		queriesFile   = fs.String("query.file", "", "queries, one per line; '# tol=x' sets the tolerance of the next one")
		defaultTol    = fs.Float64("query.default-tolerance", 0.02, "relative tolerance without '# tol='")
		queryInterval = fs.Duration("query.interval", 10*time.Minute, "time between query rounds")
		queryRange    = fs.Duration("query.range", 6*time.Hour, "range of each query")
		queryStep     = fs.Duration("query.step", time.Minute, "step of each query")
		queryOffset   = fs.Duration("query.offset", 2*time.Minute, "queries end this long before now")
	)
	fs.Var(&extLabels, "label", "external label of the replica under test, name=value (repeatable)")
	fs.Var(&dropLabels, "query.drop-label", "label ignored when matching series with the reference (repeatable, default prometheus_replica, prometheus)")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if len(dropLabels) == 0 {
		dropLabels = multiFlag{"prometheus_replica", "prometheus"}
	}
	logger := newLogger(*logLevel)
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registerBuildInfo(reg)
	ctx, cancel := signalContext()
	defer cancel()
	mux := http.NewServeMux()
	writeJSON := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(v)
	}
	started := 0

	if *vmURL != "" {
		if *storeAddr == "" {
			return errors.New("--store.address is required with --vm.url")
		}
		ext, err := parseLabels(extLabels)
		if err != nil {
			return err
		}
		if ext.IsEmpty() {
			return errors.New("--label is required: the replica's external labels")
		}
		conn, err := grpc.NewClient(*storeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<20)))
		if err != nil {
			return err
		}
		defer conn.Close()
		fz := verify.NewFuzzer(thanospb.NewStoreClient(conn), thanospb.NewInfoClient(conn), nil, verify.FuzzOptions{
			ExternalLabels: ext, MaxSeries: *maxSeries, MaxSamples: *maxSamples, MaxAge: *maxAge, ChunkWindow: *chunkWindow,
			Timeout: *timeout, Seed: *seed, RecheckDelay: *recheck,
		}, logger.With("component", "fuzzer"), reg)

		// The bridge code under test, in-process: serves the full retention and cuts
		// chunks per block window like the shipper (byte-identical chunks).
		vmc, err := vm.New(*vmURL, *timeout)
		if err != nil {
			return err
		}
		format, err := vm.ParseExportFormat(*storeFormat)
		if err != nil {
			return err
		}
		st := store.New(vmc, store.Options{ExportFormat: format, ExternalLabels: ext, Retention: *retention, ChunkWindow: chunkWindow.Milliseconds(),
			InBucket: fz.InBucket, TmpDir: *tmpDir, SortBufferBytes: 64 << 20},
			logger.With("component", "store"), prometheus.WrapRegistererWithPrefix("vmverify_", reg))
		lis := bufconn.Listen(1 << 20)
		srv := grpc.NewServer(grpc.MaxSendMsgSize(1<<31 - 1))
		thanospb.RegisterStoreServer(srv, st)
		go func() { _ = srv.Serve(lis) }()
		defer srv.Stop()
		bconn, err := grpc.NewClient("passthrough:///bridge", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<20)))
		if err != nil {
			return err
		}
		defer bconn.Close()
		fz.SetCandidate(thanospb.NewStoreClient(bconn))
		if *replay != "" {
			return replayReports(ctx, fz, *replay)
		}
		mux.HandleFunc("/mismatches", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, fz.Reports()) })
		go fz.Run(ctx, *fuzzPause)
		started++
		logger.Info("fuzzer started", "vm", redactURL(*vmURL), "store", *storeAddr, "labels", ext.String())
	}

	if *queryURL != "" {
		if *queriesFile == "" {
			return errors.New("--query.file is required with --query.url")
		}
		f, err := os.Open(*queriesFile)
		if err != nil {
			return err
		}
		qs, err := verify.ParseQueries(f, *defaultTol)
		f.Close()
		if err != nil {
			return err
		}
		qc := verify.NewQueryChecker(verify.QueryOptions{QueryURL: *queryURL, FrontendURL: *frontendURL, FrontendSplitInterval: *frontendSplit, ReferenceURL: *referenceURL,
			Queries: qs, Range: *queryRange, Step: *queryStep, Offset: *queryOffset, DropLabels: dropLabels},
			logger.With("component", "queries"), reg)
		mux.HandleFunc("/queries", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, qc.Last()) })
		go qc.Run(ctx, *queryInterval)
		started++
		logger.Info("query checks started", "queries", len(qs), "query", redactURL(*queryURL), "frontend", redactURL(*frontendURL), "reference", redactURL(*referenceURL))
	}
	if started == 0 {
		return fmt.Errorf("nothing to do: set --vm.url/--store.address and/or --query.url")
	}

	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/-/healthy", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("OK\n")) })
	hsrv := &http.Server{Addr: *httpAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- hsrv.ListenAndServe() }()
	select {
	case <-ctx.Done():
	case err := <-errc:
		return err
	}
	sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	return hsrv.Shutdown(sctx)
}

// replayReports runs the cases of a /mismatches dump again and prints the results.
func replayReports(ctx context.Context, fz *verify.Fuzzer, file string) error {
	b, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	var reports []verify.Report
	if err := json.Unmarshal(b, &reports); err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	if err := fz.RefreshCoverage(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "warning:", err)
	}
	clean := 0
	for _, r := range reports {
		if r.Result == nil {
			r.Result = &verify.Result{}
		}
		res, err := fz.Replay(ctx, r)
		switch {
		case err != nil:
			fmt.Printf("ERROR     %s %s %s: %v\n", r.Time.Format(time.RFC3339), r.API, r.Request, err)
		case res.OK():
			clean++
			fmt.Printf("CLEAN     %s %s %s (was %v)\n", r.Time.Format(time.RFC3339), r.API, r.Request, r.Result.Mismatches)
		default:
			ex := ""
			if len(res.Examples) > 0 {
				ex = fmt.Sprintf(" e.g. %s %s: %s", res.Examples[0].Kind, res.Examples[0].Series, res.Examples[0].Detail)
			}
			fmt.Printf("DIFFERS   %s %s %s: %v (was %v)%s\n", r.Time.Format(time.RFC3339), r.API, r.Request, res.Mismatches, r.Result.Mismatches, ex)
		}
	}
	fmt.Printf("%d of %d cases clean now\n", clean, len(reports))
	return nil
}

// redactURL hides the password of a URL for logging.
func redactURL(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return "(invalid URL)"
	}
	return u.Redacted()
}
