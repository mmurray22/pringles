#!/usr/bin/env python3
"""
make_cluster_dashboard.py -- host-side results of cluster_orchestration.py -> ONE html dashboard.

    python3 make_cluster_dashboard.py <results dir>                 # writes <results dir>/cluster_dashboard.html
    python3 make_cluster_dashboard.py <dir> --errbars ci95 --offline --out x.html

Reads every run_summary.json under <dir> (cluster_orchestration.py writes one per run, and --parse-only rewrites them).
Same page layout, tabs, (0, 0) checkboxes and error-bar options as make_dashboard.py, which must sit in the same folder.
The switch-side telemetry of the same runs still goes through make_dashboard.py, unchanged.

TABS
  Overview      one row per run: throughput, avg/p50/p99/p999 latency, storage/client ratio, flag count; then every flag
  Payload <P>   (one per payload size) throughput vs clients, p50 / p99 vs clients, latency vs throughput, p50/p99 vs ring size
  Runs          one panel per run: latency CDF (pooled + per client thread) and the storage / host counter tables
"""
import argparse
import glob
import html
import json
import os
import sys

import plotly.graph_objects as go

import make_dashboard as md

PALETTE = ["#636efa", "#EF553B", "#00cc96", "#ab63fa", "#FFA15A", "#19d3f3", "#FF6692", "#B6E880", "#FF97FF", "#FECB52"]


def load(directory):
    runs, skipped = [], []
    for p in sorted(glob.glob(os.path.join(directory, "**", "run_summary.json"), recursive=True)):
        try:
            with open(p) as f:
                s = json.load(f)
            if s.get("schema") != "cluster_run_v1":
                skipped.append((p, "not a cluster_run_v1 summary"))
                continue
            s["_path"] = p
            runs.append(s)
        except (OSError, ValueError) as e:
            skipped.append((p, str(e)))
    return runs, skipped


def stats_by(runs, xkey, ykey, scale=1.0):
    """{ring: {x: (mean, err, n)}} over repeats, error bars from make_dashboard.spread (--errbars)."""
    acc = {}
    for r in runs:
        if r.get("total_ops", 0) == 0:
            continue
        acc.setdefault(r["ring_size"], {}).setdefault(r[xkey], []).append(r[ykey] * scale)
    return {ring: {x: md.spread(v) + (len(v),) for x, v in xs.items()} for ring, xs in acc.items()}


def fig_vs(runs, xkey, ykey, title, xlabel, ylabel, scale=1.0):
    fig = go.Figure()
    fig.update_layout(title=title, xaxis_title=xlabel, yaxis_title=ylabel, width=md.FIG_WIDTH, height=md.FIG_HEIGHT,
                      margin=dict(l=60, r=20, t=60, b=40))
    for i, (ring, xs) in enumerate(sorted(stats_by(runs, xkey, ykey, scale).items())):
        x = sorted(xs)
        errs = [xs[k][1] for k in x]
        fig.add_trace(go.Scatter(x=x, y=[xs[k][0] for k in x], mode="lines+markers", name="ring %d" % ring,
                                 line=dict(color=PALETTE[i % 10]),
                                 error_y=dict(type="data", array=errs, visible=any(e > 0 for e in errs))))
    return fig


def fig_lat_vs_thr(runs):
    """The latency-throughput curve: one line per ring size, one point per client count (mean over repeats)."""
    fig = go.Figure()
    fig.update_layout(title="Latency vs throughput (points = client counts, mean over repeats)", xaxis_title="throughput (K ops / s)",
                      yaxis_title="latency (us)", width=md.FIG_WIDTH, height=md.FIG_HEIGHT, margin=dict(l=60, r=20, t=60, b=40))
    thr = stats_by(runs, "clients", "throughput_ops", 1e-3)
    for i, (key, label, dash) in enumerate([("p50_us", "p50", "solid"), ("p99_us", "p99", "dash")]):
        lat = stats_by(runs, "clients", key)
        for j, ring in enumerate(sorted(thr)):
            cs = sorted(set(thr[ring]) & set(lat.get(ring, {})))
            fig.add_trace(go.Scatter(x=[thr[ring][c][0] for c in cs], y=[lat[ring][c][0] for c in cs], mode="lines+markers",
                                     name="ring %d %s" % (ring, label), text=["%d clients" % c for c in cs],
                                     line=dict(color=PALETTE[j % 10], dash=dash)))
    return fig


def fig_ring_bars(runs):
    """p50 / p99 vs ring size at each client count (the 'cost of ring size' view)."""
    fig = go.Figure()
    fig.update_layout(title="Latency vs ring size (mean over repeats)", xaxis_title="ring size", yaxis_title="latency (us)",
                      barmode="group", width=md.FIG_WIDTH, height=md.FIG_HEIGHT, xaxis=dict(dtick=1),
                      margin=dict(l=60, r=20, t=60, b=40))
    for key, label in (("p50_us", "p50"), ("p99_us", "p99")):
        by_cli = {}
        for r in runs:
            if r.get("total_ops", 0):
                by_cli.setdefault(r["clients"], {}).setdefault(r["ring_size"], []).append(r[key])
        for c, rings in sorted(by_cli.items()):
            x = sorted(rings)
            st = [md.spread(rings[k]) for k in x]
            fig.add_trace(go.Bar(x=x, y=[m for m, _ in st], name="%s, %d clients" % (label, c),
                                 error_y=dict(type="data", array=[e for _, e in st], visible=any(e > 0 for _, e in st))))
    return fig


def fig_cdf(run):
    fig = go.Figure()
    fig.update_layout(title="Latency CDF: %s" % run.get("run_name", ""), xaxis_title="latency (us)", yaxis_title="fraction",
                      width=md.FIG_WIDTH, height=md.FIG_HEIGHT, margin=dict(l=60, r=20, t=60, b=40))
    for cl in run.get("client_files", []):
        q = cl.get("lat_quantiles_us") or []
        if q:
            fig.add_trace(go.Scatter(x=q, y=[i / (len(q) - 1) for i in range(len(q))], mode="lines", opacity=0.35,
                                     name="%s t%s" % (cl.get("_host"), cl.get("thread_id")), line=dict(width=1)))
    if run.get("cdf"):
        fig.add_trace(go.Scatter(x=[v for v, _ in run["cdf"]], y=[c for _, c in run["cdf"]], mode="lines", name="pooled",
                                 line=dict(width=3, color="black")))
    return fig


def table(head, rows):
    out = ["<table><tr>" + "".join("<th>%s</th>" % html.escape(str(h)) for h in head) + "</tr>"]
    for row in rows:
        out.append("<tr>" + "".join("<td>%s</td>" % html.escape(str(c)) for c in row) + "</tr>")
    return "\n".join(out + ["</table>"])


def overview(runs, skipped):
    rows = []
    for r in runs:
        rows.append([r.get("topology", "default"), r.get("mode", "client"), r["ring_size"], r["payload"], r.get("nsperpkt", ""),
                     r["clients"], r["repeat"], "%.1f" % (r["throughput_ops"] / 1e3),
                     "%.1f" % r["avg_latency_us"], "%.1f" % r["p50_us"], "%.1f" % r["p99_us"], "%.1f" % r["p999_us"],
                     r["total_ops"], "%.3f" % r["storage_over_client_ops"], len(r["flags"])])
    out = [table(["topology", "mode", "ring", "payload", "ns/pkt", "clients", "repeat", "throughput (K ops/s)", "avg (us)", "p50 (us)", "p99 (us)",
                  "p999 (us)", "client ops", "storage / client ops", "flags"], rows)]
    out.append("<p class='note'>Throughput = sum of the client threads' Stats throughput; percentiles pool every thread's "
               "101-point quantiles weighted by its sample count. storage / client ops should be about the number of replicas "
               "(each replica stores every append; in-flight appends make it slightly larger).</p>")
    out.append("<h3>Flags</h3>")
    flagged = [r for r in runs if r["flags"]]
    if not flagged:
        out.append("<p>No sanity flags in any run.</p>")
    for r in flagged:
        out.append("<p><b>%s</b></p><ul>%s</ul>" % (html.escape(r.get("run_name", "")),
                                                   "".join("<li>%s</li>" % html.escape(f) for f in r["flags"])))
    if skipped:
        out.append("<h3>Skipped files</h3><ul>%s</ul>" % "".join("<li><code>%s</code> &mdash; %s</li>" % (html.escape(p), html.escape(w))
                                                                for p, w in skipped))
    return "\n".join(out)


def pktgen_table(runs):
    """PKTGEN runs (the switch is the client): host-side view only. Throughput and latency come from the switch
    telemetry of the same run folders (make_dashboard.py)."""
    rows = []
    for r in runs:
        st = [s for s in r["storage"] if s["exit_counters_found"]]
        appends = [s["appends"] for s in st]
        gap = (100.0 * (max(appends) - min(appends)) / max(appends)) if appends and max(appends) else 0.0
        drops = sum(hc["nstat"].get("UdpRcvbufErrors", 0) + hc["nstat"].get("UdpInErrors", 0) for hc in r["host_counters"].values())
        nic = sum(sum(v for v in hc["ethtool_drops"].values() if v > 0) for hc in r["host_counters"].values())
        rows.append([r.get("run_name", ""), r["ring_size"], r.get("nsperpkt", ""), r["payload"],
                     ", ".join("%s@%s %d" % (s["label"], s["host"], s["appends"]) for s in r["storage"]),
                     "%.2f" % gap, drops, nic, sum(s["unsent_acks"] for s in r["storage"]), len(r["flags"])])
    return (table(["run", "ring", "ns/pkt", "payload", "appends stored per replica", "replica gap (%)",
                   "socket drops (UdpRcvbuf+UdpIn)", "NIC drop counters", "unsent acks", "flags"], rows) +
            "<p class='note'>Each replica receives every multicast copy, so the per-replica counts should match (gap ~0%). "
            "Socket or NIC drops mean the offered load (ns/pkt) is above what storage absorbs. Committed throughput and "
            "latency for these runs: make_dashboard.py on the same folder (switch telemetry).</p>")


def run_details(r):
    parts = ["<h3>%s</h3>" % html.escape(r.get("run_name", ""))]
    if r["flags"]:
        parts.append("<ul>%s</ul>" % "".join("<li>%s</li>" % html.escape(f) for f in r["flags"]))
    parts.append("<h4>Storage processes</h4>")
    parts.append(table(["process", "host", "appends", "per thread", "bad pkts", "unsent acks", "reads", "read misses",
                        "unsent resps", "exit counters"],
                       [[s["label"], s["host"], s["appends"], s["append_per_thread"], s["bad_pkts"], s["unsent_acks"],
                         s["reads"], s["read_misses"], s["unsent_resps"], s["exit_counters_found"]] for s in r["storage"]]))
    parts.append("<h4>Client threads</h4>")
    parts.append(table(["file", "throughput (ops/s)", "ops", "avg (ms)", "p50 (us)", "p99 (us)", "p999 (us)", "samples"],
                       [[c["_file"], "%.0f" % (c["throughput"] or 0), c["num_ops"], c["avg_latency"], c["p50_latency_us"],
                         c["p99_latency_us"], c["p999_latency_us"], c["lat_samples"]] for c in r["client_files"]]))
    parts.append("<h4>Host counters (deltas over the run)</h4>")
    for host, hc in sorted(r["host_counters"].items()):
        nz = {k: v for k, v in hc["nstat"].items()}
        parts.append("<p><b>%s</b> nstat: %s<br>ethtool drop/error counters that moved: %s</p>"
                     % (html.escape(host), html.escape(", ".join("%s %+d" % kv for kv in nz.items())),
                        html.escape(", ".join("%s %+d" % kv for kv in hc["ethtool_drops"].items()) or "none")))
    parts.append("<p class='note'>switch JSONs in this run folder: %s</p>" % html.escape(", ".join(r["switch_json_files"]) or "none"))
    return "\n".join(parts)


def main():
    ap = argparse.ArgumentParser(description="cluster run_summary.json files -> one html dashboard")
    ap.add_argument("directory")
    ap.add_argument("--out")
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--errbars", choices=["std", "sem", "ci95"], default="std")
    args = ap.parse_args()
    md.ERRBARS = args.errbars

    runs, skipped = load(args.directory)
    if not runs:
        sys.exit("no run_summary.json under %s" % args.directory)
    runs.sort(key=lambda r: (r["payload"], r["ring_size"], r["clients"], r["repeat"]))
    sections = [("overview", "Overview", [("Runs", overview(runs, skipped))])]
    client_runs = [r for r in runs if r.get("mode", "client") == "client"]
    pktgen_runs = [r for r in runs if r.get("mode") == "pktgen"]
    if pktgen_runs:
        sections.append(("pktgen", "Pktgen runs", [("Storage side", pktgen_table(pktgen_runs))]))
    for pay in sorted({r["payload"] for r in client_runs}):
        rs = [r for r in client_runs if r["payload"] == pay]
        sections.append(("pay%d" % pay, "Payload %d B" % pay, [
            ("Throughput vs clients", fig_vs(rs, "clients", "throughput_ops", "Throughput vs client processes", "client processes", "K ops / s", 1e-3)),
            ("p50 vs clients", fig_vs(rs, "clients", "p50_us", "p50 latency vs client processes", "client processes", "us")),
            ("p99 vs clients", fig_vs(rs, "clients", "p99_us", "p99 latency vs client processes", "client processes", "us")),
            ("Latency vs throughput", fig_lat_vs_thr(rs)),
            ("Latency vs ring size", fig_ring_bars(rs)),
        ]))
    panels = []
    for r in runs:
        panels.append((r.get("run_name", "run") + " CDF", fig_cdf(r)))
        panels.append((r.get("run_name", "run") + " counters", run_details(r)))
    sections.append(("runs", "Runs", panels))
    out = args.out or os.path.join(args.directory, "cluster_dashboard.html")
    md.build_dashboard(sections, out, args.offline)
    print("%d runs plotted, %d skipped -> %s" % (len(runs), len(skipped), out))


if __name__ == "__main__":
    main()
