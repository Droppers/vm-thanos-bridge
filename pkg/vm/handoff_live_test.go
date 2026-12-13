package vm

import (
	"bytes"
	"math"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/value"
	"google.golang.org/protobuf/proto"

	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/labelpb"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/promcopypb"
)

// TestHandoffStaleMarkerLive adds a stale marker at the exact start of the
// shipped window. JSON import drops NaNs, so use Prometheus remote write.
func TestHandoffStaleMarkerLive(t *testing.T) {
	vmURL, writeURL := os.Getenv("VMBRIDGE_TEST_VM_URL"), os.Getenv("VMBRIDGE_TEST_WRITE_URL")
	if vmURL == "" || writeURL == "" {
		t.Skip("requires the VictoriaMetrics handoff smoke fixture")
	}
	start, err := strconv.ParseInt(os.Getenv("VMBRIDGE_TEST_HANDOFF_START"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	// This generated Thanos request uses the remote-write wire layout for
	// Timeseries. Its extra fields are left unset.
	w := &thanospb.WriteRequest{Timeseries: []*promcopypb.TimeSeries{{
		Labels:  []*labelpb.Label{{Name: "__name__", Value: "vmbridge_ci_smoke"}, {Name: "instance", Value: "a"}},
		Samples: []*promcopypb.Sample{{Timestamp: start, Value: math.Float64frombits(value.StaleNaN)}},
	}}}
	payload, err := proto.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, writeURL, bytes.NewReader(snappy.Encode(nil, payload)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatal(resp.Status)
	}
	if flush := os.Getenv("VMBRIDGE_TEST_FLUSH_URL"); flush != "" {
		resp, err := http.Post(flush, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			t.Fatal(resp.Status)
		}
	}
	c, err := New(vmURL, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		found := false
		err := c.ExportNative(t.Context(), []string{`{__name__="vmbridge_ci_smoke",instance="a"}`}, start, start+2000, func(s *Series) error {
			for i, ts := range s.Timestamps {
				found = found || ts == start && value.IsStaleNaN(s.Values[i])
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if found {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("native export did not expose the stale marker")
		}
		time.Sleep(time.Second)
	}
}
