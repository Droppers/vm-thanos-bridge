#!/usr/bin/env python3
"""Compares native histograms rebuilt by vm-thanos-bridge (through Thanos Query)
with a reference Prometheus that received the same native histograms, and
with VictoriaMetrics' raw vmrange buckets. Used by test/e2e-native-histograms.sh.

Thanos queriers: --store-only (Store Gateway: bridge-built blocks, raw and 5m
downsampled), --bridge-only (the live StoreAPI), --thanos (both, deduplicated).
"""
import argparse
import glob
import json
import math
import os
import sys
import time
import urllib.parse
import urllib.request

failures = []


def get(base, path, **params):
    url = base + path + "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=300) as r:
        body = json.load(r)
    if body.get("status") != "success":
        raise RuntimeError(f"{url}: {body}")
    if body.get("warnings"):
        failures.append(f"warnings from {url}: {body['warnings']}")
    return body["data"]


def thanos_params(res):
    return {"dedup": "true", "partial_response": "false", "max_source_resolution": res}


def key(metric):
    return tuple(sorted((k, v) for k, v in metric.items() if k != "prometheus_replica"))


def hist_of(h):
    """{count, sum, buckets: {outer bound: count}} of a histogram in API format."""
    buckets = {}
    for _, lo, hi, c in h.get("buckets", []):
        lo, hi, c = float(lo), float(hi), float(c)
        if c == 0:
            continue
        if lo < 0 < hi:
            k = ("zero",)
        elif hi > 0:
            k = ("+", hi)  # the lower bound of the lowest bucket depends on the zero threshold
        else:
            k = ("-", lo)
        buckets[k] = buckets.get(k, 0) + c
    return {"count": float(h["count"]), "sum": float(h["sum"]), "buckets": buckets}


def close(a, b, rel, abs_=1e-12):
    if math.isnan(a) or math.isnan(b):
        return math.isnan(a) and math.isnan(b)
    return abs(a - b) <= max(abs_, rel * max(abs(a), abs(b)))


def check(name, ok, detail):
    if not ok:
        failures.append(f"{name}: {detail}")
    return ok


def compare_instant_histograms(label, base, params, ref, expr, times):
    n = 0
    for t in times:
        got = {key(r["metric"]): hist_of(r["histogram"][1]) for r in get(base, "/api/v1/query", query=expr, time=t, **params)["result"] if "histogram" in r}
        want = {key(r["metric"]): hist_of(r["histogram"][1]) for r in get(ref, "/api/v1/query", query=expr, time=t)["result"] if "histogram" in r}
        if not check(f"{label} {expr} @{t}", got.keys() == want.keys() and got, f"series {sorted(got)} vs {sorted(want)}"):
            continue
        for k, w in want.items():
            g = got[k]
            ok = g["count"] == w["count"] and close(g["sum"], w["sum"], 1e-9) and g["buckets"] == w["buckets"]
            if check(f"{label} {expr}{dict(k)} @{t}", ok, f"\n   got  {g}\n   want {w}"):
                n += 1
    return n


def matrix(base, expr, start, end, step, params=None):
    out = {}
    for r in get(base, "/api/v1/query_range", query=expr, start=start, end=end, step=step, **(params or {}))["result"]:
        out[key(r["metric"])] = {t: float(v) for t, v in r.get("values", [])}
    return out


def compare_range(label, base, params, ref, ref_params, expr, start, end, step, rel, skip=lambda t: False):
    got = matrix(base, expr, start, end, step, params)
    want = matrix(ref, expr, start, end, step, ref_params)
    for m in (got, want):
        for k in m:
            m[k] = {t: v for t, v in m[k].items() if not skip(t)}
    if not check(f"{label} {expr}", got.keys() == want.keys() and got, f"series {sorted(got)} vs {sorted(want)}"):
        return 0
    n = bad = 0
    worst = (0, None)
    for k, w in want.items():
        g = got[k]
        if g.keys() != w.keys():
            check(f"{label} {expr}{dict(k)}", False, f"{len(g)} points vs {len(w)} (missing {sorted(set(w) - set(g))[:3]}, extra {sorted(set(g) - set(w))[:3]})")
            continue
        for t, wv in w.items():
            n += 1
            if not close(g[t], wv, rel):
                bad += 1
                d = abs(g[t] - wv) / max(abs(wv), 1e-300)
                if d > worst[0]:
                    worst = (d, f"{dict(k)} @{t}: {g[t]} vs {wv}")
    check(f"{label} {expr}", bad == 0, f"{bad}/{n} points differ by more than {rel}; worst {worst[1]}")
    return n


def compare_vm_layout(label, base, params, vm, name, times, selector=""):
    """Native histograms with custom buckets vs VictoriaMetrics' raw buckets."""
    n = 0
    for t in times:
        got = {}
        for r in get(base, "/api/v1/query", query=name + selector, time=t, **params)["result"]:
            if "histogram" in r:
                h = r["histogram"][1]
                got[key(r["metric"])] = (float(h["count"]), float(h["sum"]),
                                         {float(b[2]): float(b[3]) for b in h.get("buckets", []) if float(b[3]) != 0})
        want = {}
        for suffix in ("_bucket", "_count", "_sum"):
            for r in get(vm, "/api/v1/query", query=name + suffix + selector, time=t)["result"]:
                m = dict(r["metric"])
                vr = m.pop("vmrange", None)
                m["__name__"] = name
                k = key(m)
                c, s, b = want.get(k, (None, None, {}))
                v = float(r["value"][1])
                if suffix == "_count":
                    c = v
                elif suffix == "_sum":
                    s = v
                elif v != 0:
                    b[float(vr.split("...")[1])] = v
                want[k] = (c, s, b)
        want = {k: v for k, v in want.items() if v[2]}
        if not check(f"{label} {name}{selector} @{t}", got.keys() == want.keys() and got, f"series {sorted(got)} vs {sorted(want)}"):
            continue
        for k, w in want.items():
            if check(f"{label} {name}{dict(k)} @{t}", got[k] == w, f"\n   got  {got[k]}\n   want {w}"):
                n += 1
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--thanos", required=True)
    ap.add_argument("--store-only", required=True)
    ap.add_argument("--bridge-only", required=True)
    ap.add_argument("--prometheus", required=True)
    ap.add_argument("--vm", required=True)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--start", type=int, required=True)
    ap.add_argument("--end", type=int, required=True)
    ap.add_argument("--blocks-end", type=int, required=True)
    ap.add_argument("--schema-change", type=int, required=True, help="when e2e_payload_bytes went from schema 5 to 2")
    a = ap.parse_args()
    raw = thanos_params("0s")
    exprs = ["e2e_request_duration_seconds", "e2e_payload_bytes"]
    span = lambda lo, hi, every: [t for t in range(lo, hi, every)]
    in_blocks = span(a.start + 600, a.blocks_end - 600, 3 * 3600 + 450)
    everywhere = span(a.start + 600, a.end - 60, 3 * 3600 + 450) + [a.end - 60]

    print("== raw native histograms vs the reference Prometheus")
    for label, base, times in (("store", a.store_only, in_blocks), ("bridge", a.bridge_only, everywhere), ("both", a.thanos, everywhere)):
        n = sum(compare_instant_histograms(label, base, raw, a.prometheus, e, times) for e in exprs)
        print(f"   {label:7s} {n} histogram samples equal")

    print("== PromQL over native histograms vs the reference Prometheus")
    queries = [
        ("histogram_quantile(0.9, rate(e2e_request_duration_seconds[10m]))", 1e-9),
        ("histogram_count(rate(e2e_payload_bytes[10m]))", 1e-9),
        ('histogram_sum(rate(e2e_request_duration_seconds{service="api"}[30m]))', 1e-9),
        ('histogram_fraction(0, 0.05, rate(e2e_request_duration_seconds{service="api"}[10m]))', 1e-9),
        ("histogram_quantile(0.5, sum(rate(e2e_payload_bytes[10m])))", 1e-9),
    ]
    for label, base, end in (("store", a.store_only, a.blocks_end - 1), ("bridge", a.bridge_only, a.end), ("both", a.thanos, a.end)):
        n = sum(compare_range(label, base, raw, a.prometheus, None, q, a.start + 3600, end, 900, rel) for q, rel in queries)
        print(f"   {label:7s} {n} points equal")

    print("== VictoriaMetrics-layout histograms (custom buckets) vs VictoriaMetrics' vmrange buckets")
    n = compare_vm_layout("store", a.store_only, raw, a.vm, "e2e_vm_duration_seconds", in_blocks)
    n += compare_vm_layout("bridge", a.bridge_only, raw, a.vm, "e2e_vm_duration_seconds", everywhere)
    print(f"   {n} histogram samples equal")
    # VictoriaMetrics' own histograms, scraped by itself every 10s: live from the bridge.
    t = int(time.time()) - 20
    names = [x[:-len("_bucket")] for x in get(a.vm, "/api/v1/label/__name__/values", start=t - 60, end=t,
                                                **{"match[]": '{vmrange!="",__name__=~"vm_.*"}'})]
    check("live VictoriaMetrics histograms", names, "VictoriaMetrics has none")
    n = sum(compare_vm_layout("bridge", a.bridge_only, raw, a.vm, name, [t]) for name in names)
    print(f"   {n} live samples of VictoriaMetrics' own histograms equal ({', '.join(names)})")

    print("== 5m downsampled blocks (Thanos Compactor) vs raw data")
    down = []
    for meta in glob.glob(os.path.join(a.bucket, "*", "meta.json")):
        with open(meta) as f:
            m = json.load(f)
        if m["thanos"]["downsample"]["resolution"] == 300000:
            down.append((m["minTime"] // 1000, m["maxTime"] // 1000, m["stats"].get("numHistogramSamples", 0)))
    check("downsampling", down, "no 5m blocks")
    # Thanos v0.42.5's downsampler compares each sample with the previous one
    # already reduced to the batch's lowest schema, so after a schema reduction
    # every finer sample of the batch (about one raw chunk) counts as a counter
    # reset (Histogram.DetectReset: higher schema). Not a bridge issue; checked
    # separately below.
    near_change = lambda t: a.schema_change - 6 * 3600 <= t <= a.schema_change + 3 * 3600  # the batch with the change
    for lo, hi, hs in sorted(down):
        check("downsampling", hs > 0, f"5m block {lo}..{hi} has no histogram samples")
        five = thanos_params("5m")
        n = compare_range("5m", a.store_only, five, a.prometheus, None,
                          'histogram_count(rate(e2e_request_duration_seconds{service="api"}[1h]))', lo + 3600, hi - 1, 1800, 0.02)
        n += compare_range("5m", a.store_only, five, a.prometheus, None,
                           'histogram_quantile(0.9, rate(e2e_request_duration_seconds{service="api"}[1h]))', lo + 3600, hi - 1, 1800, 0.05)
        n += compare_range("5m", a.store_only, five, a.prometheus, None,
                           "histogram_count(rate(e2e_payload_bytes[1h]))", lo + 3600, hi - 1, 1800, 0.02, skip=near_change)
        n += compare_range("5m", a.store_only, five, a.store_only, raw,
                           "histogram_count(rate(e2e_vm_duration_seconds[1h]))", lo + 3600, hi - 1, 1800, 0.02)
        n += compare_range("5m", a.store_only, five, a.store_only, raw,
                           "histogram_quantile(0.9, rate(e2e_vm_duration_seconds[1h]))", lo + 3600, hi - 1, 1800, 0.05)
        print(f"   block {lo}..{hi} ({hs} histogram samples): {n} points within tolerance")
        # Known Thanos downsampler issues, reproduced with Prometheus' own
        # blocks of the same data: spurious counter resets after a schema
        # reduction, and wrong counters around some counter resets. Reported,
        # not asserted.
        for what, expr, s, e in (("schema reduction", "histogram_count(rate(e2e_payload_bytes[1h]))", a.schema_change - 6 * 3600, a.schema_change + 3 * 3600),
                                 ("counter resets every 6h", 'histogram_count(rate(e2e_request_duration_seconds{service="worker"}[1h]))', lo + 3600, hi - 1)):
            s, e = max(s, lo + 3600), min(e, hi - 1)
            if s >= e:
                continue
            g, w = matrix(a.store_only, expr, s, e, 1800, five), matrix(a.prometheus, expr, s, e, 1800)
            ratios = [g[k][t] / w[k][t] for k in w if k in g for t in w[k] if t in g[k] and w[k][t]]
            off = [r for r in ratios if abs(r - 1) > 0.02]
            print(f"   known Thanos issue ({what}): {len(off)} of {len(ratios)} 5m points off, up to {max(off, default=1):.1f}x the raw rate")

    if failures:
        print(f"\n{len(failures)} FAILURES:", file=sys.stderr)
        for f in failures[:20]:
            print(" -", f, file=sys.stderr)
        sys.exit(1)
    print("all comparisons passed")


if __name__ == "__main__":
    main()
