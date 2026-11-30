#!/usr/bin/env python3
"""
make_dashboard.py -- turn a DIRECTORY of pringles JSON files into ONE html dashboard.

    python3 make_dashboard.py <json_dir>                      # writes <json_dir>/dashboard.html
    python3 make_dashboard.py <json_dir> --out my.html --warmup 2.0 --offline --zero
    python3 make_dashboard.py <json_dir> --errbars ci95 --payload 100     # (CHANGE Nov 24th: repeats / payload options)

Needs only:  python3 + plotly   (pip install plotly).  No pandas.

WHAT IT EXPECTS
  * The RAW json schema (global_timestamps, personal_timestamps, committed_pkts_timeseries, ...).
    Old files that hold precomputed rates are skipped and listed on the Overview tab.
  * File names like  ringsize_4_switch_1_pipe0_1_nsperpkt.json  (what orchestration.py writes):
        ringsize_<ring>_switch_<switch>_pipe<pipe>_<nsperpkt>_nsperpkt.json
    Any other name still loads: it goes under "ring 0" and the pipe number comes from the JSON.
  * (CHANGE Nov 24th) REPEATS: <json_dir> may contain sub-folders  payload_<P>/repeat_<N>/  (what orchestration.py writes
    when num_repeats > 1 or several payloads are swept). They are found recursively. Every repeat gets its own tabs and
    its own sequence-check row; the Aggregate graphs average the repeats and draw error bars (--errbars std|sem|ci95).
    Payload sizes are never mixed: with several payloads one dashboard_payload<P>.html is written per payload.

WHAT YOU GET (tabs, two levels like graphs.py)
  Overview   -> one table with every file's totals + the list of skipped files
  Aggregate  -> totals vs ring size, plus throughput vs latency (total and per pipe)
  Ring N ... -> one tab per (ring size, nsperpkt): Throughput, Generation, Latency, Queue, Recirculations
                (every graph has one line per (switch, pipe))
  Every graph has a checkbox "start both axes at (0, 0)" above it   (Nov 23 Dashboard updates)
  View change-> ONE tab with everything about the view change: tables (per ring size + per repeat), view change time vs ring size,  #CHANGE Nov 28
                detection vs ring size, a stacked phase breakdown, and one throughput timeline per (ring, repeat) with the outage shaded.  #CHANGE Nov 28
                Needs the view_change_breakdown field of the control plane. Error bars = spread across repeats (--errbars).  #CHANGE Nov 28

FILE LAYOUT (read top to bottom; every section is independent and can be edited alone)
  1. SETTINGS            constants you may want to change
  2. FIND + LOAD         directory -> list of "run" dicts (one per JSON file)
  3. MATH HELPERS        tiny pure functions
  4. METRICS             raw counters -> rates / latency / recirculations / totals   (NO plotting here)
  5. FIGURES             metrics -> plotly figures                                   (NO math here)
  6. TABLES              metrics -> html tables
  7. DASHBOARD           figures/tables -> one html page with tabs
  8. MAIN                glue
"""
import argparse
import glob
import html
import json
import math
import os
import re
import subprocess  # CHANGE Nov 24th: used to build one dashboard per payload size when several payloads are found
import sys

import plotly.graph_objects as go


# =====================================================================================
# 1. SETTINGS
# =====================================================================================
WARMUP_S = 2.0          # seconds after the experiment start that are EXCLUDED from every "total"
GEN_WINDOW = 4          # generation line: rate over the last 4 intervals (smoother, ~1.2 s resolution)
RECIRC_WINDOW = 8       # recirculation line: rate over the last 8 intervals (the register is read late -> noisy)
CELLS_PER_PACKET = 2    # ASSUMPTION used only to label the queue graph (80 B cells, ~104 B frames)
Q = 2 ** 31             # the latency sum is built from two register reads -> errors come in multiples of 2^31 ns
ALIGN_TOLERANCE_S = 60  # if the switches' first samples are more than this many seconds apart, their clocks
                        # (or start times) disagree: the x axis is then aligned PER SWITCH instead of globally

FIG_WIDTH, FIG_HEIGHT = 900, 600  # CHANGE Nov 25th: size of EVERY graph in pixels (3:2). Both are set explicitly because a figure with only a height stretches to the window width, which ruins the aspect ratio; with width AND height set, Plotly no longer resizes it
ERRBARS = "std"  # CHANGE Nov 24th: what the error bars across repeats show: std | sem | ci95 (set by --errbars)
T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228}  # CHANGE Nov 24th: two-sided 95% t value by degrees of freedom (n - 1), 1.96 beyond 10

# Fields a file must contain to be plotted (the raw schema).
RAW_KEYS = ["global_timestamps", "personal_timestamps", "committed_pkts_timeseries",
            "pktgen_pkts_timeseries", "agg_lat_timeseries", "queue_count_timeseries", "queue_timestamps"]
# Those of them that must have exactly one entry per sample:
PER_SAMPLE_KEYS = ["personal_timestamps", "committed_pkts_timeseries", "pktgen_pkts_timeseries", "agg_lat_timeseries"]

# Same convention as json_parsing.py (plus the nsperpkt number, so different loads never get mixed).
# A trailing suffix after _nsperpkt (e.g. _5dbc71 or _1, added when files are copied or uploaded) is accepted.
FILENAME_RE = re.compile(r"ringsize_(\d+)_switch_(\d+)_pipe(\d+)_(\d+)_nsperpkt(?:_\w+)?\.json$")   # optional trailing _<hash> or _<n> (upload/copy suffixes)


# =====================================================================================
# 2. FIND + LOAD
# =====================================================================================
def find_json_files(directory):
    """Every *.json inside `directory` AND its sub-folders (payload_<P>/repeat_<N>/), sorted so the output order is stable."""  # CHANGE Nov 24th: was non-recursive
    return sorted(glob.glob(os.path.join(directory, "**", "*.json"), recursive=True))  # CHANGE Nov 24th: look inside the repeat folders too


def identify(path, data):
    """Who produced this file?  ->  (ring_size, switch_id, pipe_id, nsperpkt)."""
    m = FILENAME_RE.search(os.path.basename(path))
    if m:
        return tuple(int(g) for g in m.groups())
    # Unknown file name: fall back to what the JSON itself says. Ring 0 = "unknown".
    return 0, 0, int(data.get("pipe_id", 0)), int(data.get("nsperpkt", 0))


def load_run(path):
    """Read one file. Returns (run, None) on success or (None, "why it was skipped")."""
    try:
        with open(path) as f:
            data = json.load(f)
    except (OSError, ValueError) as e:
        return None, "cannot read as JSON (%s)" % e

    missing = [k for k in RAW_KEYS if k not in data]
    if missing:
        return None, "not the raw schema (missing %s)" % ", ".join(missing[:3])

    n = len(data["global_timestamps"])
    bad = [k for k in PER_SAMPLE_KEYS if len(data[k]) != n]
    if bad:
        # A failed BFRT read on one pipe makes the per-pipe lists shorter than the global one.
        return None, "series lengths differ from global_timestamps (%d): %s" % (n, ", ".join(bad))
    if n < 6:
        return None, "only %d samples" % n

    ring, switch, pipe, ns = identify(path, data)
    rep = re.findall(r"repeat_(\d+)", os.path.dirname(path))  # CHANGE Nov 24th: orchestration.py puts repeat N in a folder called repeat_<N> (no folder = repeat 1)
    pay = re.findall(r"payload_(\d+)", os.path.dirname(path))  # CHANGE Nov 24th: payload folder name, only used if the JSON has no payload_size
    run = {"path": path, "data": data, "ring": ring, "switch": switch, "pipe": pipe, "ns": ns,
           "label": "S%d P%d" % (switch, pipe),  # CHANGE Nov 24th: (line split to add the two keys below)
           "repeat": int(rep[-1]) if rep else 1, "payload": int(data.get("payload_size", pay[-1] if pay else 0))}  # CHANGE Nov 24th: remember which repeat / payload this file belongs to
    return run, None


# =====================================================================================
# 3. MATH HELPERS
# =====================================================================================
def theil_sen(x, y):
    """Robust slope: the MEDIAN of the slope between every pair of points.
    A few badly-timed samples cannot move it (a least-squares fit or last-minus-first could)."""
    slopes = sorted((y[j] - y[i]) / (x[j] - x[i])
                    for i in range(len(x)) for j in range(i + 1, len(x)) if x[j] != x[i])
    return slopes[len(slopes) // 2] if slopes else float("nan")


def ratio(a, b):
    """a / b, but NaN instead of a crash when b is 0 (idle intervals)."""
    return a / b if b else float("nan")


def interval_rates(counts, times, step=1):
    """rate between sample k-step and sample k, for k = step .. n-1.
    (counts[k] - counts[k-step]) / (times[k] - times[k-step])
    step=1 is the per-interval rate; step=4 is the 4-interval "window" rate."""
    return [ratio(counts[k] - counts[k - step], times[k] - times[k - step]) for k in range(step, len(counts))]


def unwrap32(series):  # Nov 23 Dashboard updates
    """Undo the 2^32 wrap of a cumulative 32-bit register (add 2^32 after every drop; valid if it wraps at most once per interval)."""  # Nov 23 Dashboard updates
    out, wraps, prev = [], 0, None  # Nov 23 Dashboard updates
    for v in series:  # Nov 23 Dashboard updates
        if prev is not None and v < prev:  # Nov 23 Dashboard updates
            wraps += 1  # Nov 23 Dashboard updates
        out.append(v + wraps * 2 ** 32)  # Nov 23 Dashboard updates
        prev = v  # Nov 23 Dashboard updates
    return out  # Nov 23 Dashboard updates


# =====================================================================================
# 4. METRICS   (raw counters in, plain python lists out. Fills run["m"].)
# =====================================================================================
def clean_latency_totals(A, Cp):
    """Remove the 2^31-ns wrap errors from the latency totals.

    WHY: the P4 keeps the latency sum as TWO registers (low 31 bits, high bits) that the control plane
    reads in two separate calls. The low half wraps every ~25 ms, so the pair is often inconsistent by a
    whole number of 2^31 ns. Between two samples, the true increase is roughly
        (mean latency) * (packets added)
    so whatever is left over, rounded to a multiple of 2^31, is the wrap error and is removed.
    A = raw latency totals [ns], Cp = packet counts aligned to the moment the latency registers were read.
    Returns (cleaned totals, worst leftover). The worst leftover must stay < 0.5 or the snapping is ambiguous."""
    n = len(A)
    if not Cp[-1] or Cp[-1] == Cp[0]:
        return list(A), 0.0                                  # no traffic: nothing to clean
    L0 = A[-1] / Cp[-1]                                      # first guess of the mean latency (ns/packet)
    cleaned, worst = list(A), 0.0
    for _ in range(3):                                       # 3 passes: each one refines L0
        cleaned, worst = [A[0] - round((A[0] - L0 * Cp[0]) / Q) * Q], 0.0
        for k in range(1, n):
            step = A[k] - A[k - 1]                           # raw increase of the total
            dev = step - L0 * (Cp[k] - Cp[k - 1])            # minus the expected increase = wrap error (+noise)
            wraps = round(dev / Q)                           # whole number of 2^31 to remove
            worst = max(worst, abs(dev / Q - wraps))
            cleaned.append(cleaned[-1] + step - wraps * Q)
        L0 = (cleaned[-1] - cleaned[0]) / (Cp[-1] - Cp[0])
    return cleaned, worst


def derive(run, warmup):
    """Compute every series and total for one run and store it in run["m"].
    All TIMES below are absolute epoch seconds; the figures subtract the ring's start time later."""
    d = run["data"]
    G = d["global_timestamps"]                 # top of each sampler round (shared by both pipes) -> x position ONLY
    P = d["personal_timestamps"]               # taken right AFTER this pipe's counter call returned
    C = d["committed_pkts_timeseries"]         # appends committed (ack_ready == 1)
    N = d["pktgen_pkts_timeseries"]            # packets generated by the pktgen
    A = d["agg_lat_timeseries"]                # raw latency sum [ns]
    S = d.get("agg_seq_recirc_timeseries")     # optional: sum of seq_recirc over committed appends
    if S is not None:  # Nov 23 Dashboard updates: unwrap the 32-bit register BEFORE any window/slope maths
        S = unwrap32(S)  # Nov 23 Dashboard updates
    n = len(G)

    # --- sample time -------------------------------------------------------------------------
    # The counter is latched at the START of its call, i.e. (personal stamp) - (call duration).
    # Dividing by the global stamp instead adds tens of ms of error (measured: 0.18% vs 1.5-5% noise).
    Jc = d.get("tput_jitter")                  # duration of the counter call
    have_jc = Jc is not None and len(Jc) == n
    if not have_jc:
        Jc = [0.0] * n                         # old file without the field: falls back to the personal stamp
    t = [P[k] - Jc[k] for k in range(n)]

    # --- which samples count towards the totals (warm-up) ------------------------------------
    kept = [k for k in range(n) if t[k] - G[0] >= warmup]
    warmup_used = warmup
    if len(kept) < 5:                          # run shorter than the warm-up: use everything
        kept, warmup_used = list(range(n)), 0.0
    tk = [t[k] for k in kept]

    # --- totals (robust slopes over the kept samples) ----------------------------------------
    thr = theil_sen(tk, [C[k] for k in kept])                 # committed packets per second
    gen = theil_sen(tk, [N[k] for k in kept])                 # generated packets per second

    # --- latency -----------------------------------------------------------------------------
    # The latency registers are read about one counter-call AFTER the counter was latched, so they
    # contain (rate * call duration) extra packets. Add them to the packet count before dividing.
    Cp = [C[k] + thr * Jc[k] for k in range(n)]
    Ac, worst = clean_latency_totals(A, Cp)
    k0 = kept[0]
    lat_total = ratio(Ac[-1] - Ac[k0], Cp[-1] - Cp[k0]) / 1000.0        # us per committed append, after warm-up
    lat_series = [ratio(Ac[k] - Ac[k - 1], Cp[k] - Cp[k - 1]) / 1000.0 for k in range(1, n)]

    # --- recirculations per committed append -------------------------------------------------
    have_recirc = S is not None and len(S) == n
    m = {
        "n": n, "n_kept": len(kept), "warmup_used": warmup_used, "have_jc": have_jc,
        "x": G[1:],                                           # x positions of the per-interval series
        "tput": interval_rates(C, t),                         # pps per interval
        "gen": interval_rates(N, t),
        "gen_win": interval_rates(N, t, GEN_WINDOW),          # pps over the last GEN_WINDOW intervals
        "x_gen_win": G[GEN_WINDOW:],
        "lat": lat_series,                                    # us per interval
        "lat_worst": worst,
        "have_recirc": have_recirc,
        "thr": thr, "gen_rate": gen, "lat_total": lat_total,
        "gap": 1 - ratio(thr, gen),
        "final_commits": d.get("final_committed_pkts", C[-1]),
    }
    if have_recirc:
        m["recirc_win"] = [ratio(S[k] - S[k - RECIRC_WINDOW], C[k] - C[k - RECIRC_WINDOW])
                           for k in range(RECIRC_WINDOW, n)]
        m["x_recirc_win"] = G[RECIRC_WINDOW:]
        m["recirc_total"] = theil_sen([C[k] for k in kept], [S[k] for k in kept])   # slope of S against C
    else:
        m["recirc_total"] = float("nan")

    # --- queue depth: one series per port, own timestamps; ports that are always 0 are dropped -----
    q = d["queue_count_timeseries"]
    qt = d["queue_timestamps"]
    m["queue"], m["idle_ports"] = {}, []
    if isinstance(q, dict):
        for port, series in q.items():
            if not series or max(series) == 0:
                m["idle_ports"].append(port)
            else:
                m["queue"][port] = (qt[:len(series)], series)
    # Nov 23 Dashboard updates: mean queue size of this pipe = mean over its non-idle ports of the in-run (after warm-up) samples
    lo, hi = G[0] + warmup_used, G[-1]  # Nov 23 Dashboard updates
    port_means = []  # Nov 23 Dashboard updates
    for xs, ys in m["queue"].values():  # Nov 23 Dashboard updates
        vals = [y for x, y in zip(xs, ys) if lo <= x <= hi]  # Nov 23 Dashboard updates
        if vals:  # Nov 23 Dashboard updates
            port_means.append(sum(vals) / len(vals))  # Nov 23 Dashboard updates
    m["queue_mean"] = sum(port_means) / len(port_means) if port_means else float("nan")  # Nov 23 Dashboard updates
    # Nov 23 Dashboard updates: pipeline time (ns) per sample; 0 = register not written yet -> NaN (a gap)
    PT = d.get("pipeline_time_timeseries")  # Nov 23 Dashboard updates
    have_pt = PT is not None and len(PT) == n  # Nov 23 Dashboard updates
    m["x_all"] = G  # Nov 23 Dashboard updates
    m["pipe_time"] = [v if v > 0 else float("nan") for v in PT] if have_pt else []  # Nov 23 Dashboard updates
    pt_vals = [PT[k] for k in kept if PT[k] > 0] if have_pt else []  # Nov 23 Dashboard updates
    m["pipe_time_mean"] = sum(pt_vals) / len(pt_vals) if pt_vals else float("nan")  # Nov 23 Dashboard updates
    # Nov 23 Dashboard updates: control packet (token) loop time = time between two visits of the token at THIS pipe = one lap of the ring.
    # The visit counter is a separate counter call, so its time is only approximate (same stamp as the commit counter); fine for laps of microseconds.  # Nov 23 Dashboard updates
    CP = d.get("control_packet_count_timeseries")  # Nov 23 Dashboard updates
    have_cp = CP is not None and len(CP) == n  # Nov 23 Dashboard updates
    m["loop"] = [ratio(t[k] - t[k - 1], CP[k] - CP[k - 1]) * 1e6 if CP[k] > CP[k - 1] else float("nan") for k in range(1, n)] if have_cp else []  # Nov 23 Dashboard updates: us per lap, per interval
    m["loop_win"] = [ratio(t[k] - t[k - GEN_WINDOW], CP[k] - CP[k - GEN_WINDOW]) * 1e6 if CP[k] > CP[k - GEN_WINDOW] else float("nan") for k in range(GEN_WINDOW, n)] if have_cp else []  # Nov 23 Dashboard updates: same, over the last GEN_WINDOW intervals (smoother; x = x_gen_win)
    cp_slope = theil_sen(tk, [CP[k] for k in kept]) if have_cp else float("nan")  # Nov 23 Dashboard updates: token visits per second
    m["loop_total"] = ratio(1.0, cp_slope) * 1e6 if have_cp and cp_slope > 0 else float("nan")  # Nov 23 Dashboard updates: us per lap, after warm-up
    run["m"] = m
VC_KEYS = ["vc_detect", "vc_retry", "vc_decide", "vc_trig_wait", "vc_prep_fin", "vc_fin_wait", "vc_restore", "vc_token",  #CHANGE Nov 28
           "vc_kill_token", "vc_kill_token_hi", "vc_stall_token", "vc_inject", "vc_rounds", "vc_view_change"]  #CHANGE Nov 28
# The phases are consecutive intervals on the LEADER's host clock, so they add up to kill -> new token:  #CHANGE Nov 28
#   detect (kill -> first stall decision) + retry (first -> last stall decision) + decide (stall -> Triggers sent)  #CHANGE Nov 28
#   + trig_wait (-> Trigger wait over) + prep_fin (-> Finalize sent) + fin_wait (-> Finalize wait over)  #CHANGE Nov 28
#   + restore (-> drop entry delete joined) + token (-> new token sent)  #CHANGE Nov 28


def derive_vc(run):  #CHANGE Nov 28
    """Fill run["m"]["vc_*"] (ms) from the leader's view_change_breakdown. Every other pipe / old file gets NaN, so the  #CHANGE Nov 28
    aggregate helpers (which drop NaN) end up with exactly the leader's value for each repeat."""  #CHANGE Nov 28
    nan = float("nan")  #CHANGE Nov 28
    m = run["m"]  #CHANGE Nov 28
    for k in VC_KEYS:  #CHANGE Nov 28
        m[k] = nan  #CHANGE Nov 28
    m["vc_ok"] = False  #CHANGE Nov 28
    m["vc_failed"] = False  #CHANGE Nov 28
    m["vc_notes"] = []  #CHANGE Nov 28
    d = run["data"]  #CHANGE Nov 28
    leader = (d["switch_id"] == d["view_change_leader"]) if ("switch_id" in d and "view_change_leader" in d) else None   # None = old file without the identity fields  #CHANGE Nov 28
    if leader is False:  #CHANGE Nov 28
        return                                                   # not the leader pipe: no view change data belongs to this file  #CHANGE Nov 28
    b = d.get("view_change_breakdown") or {}  #CHANGE Nov 28
    need = ["inject_start", "inject_end", "stall", "trigger_wait_end", "finalize_sent", "finalize_wait_end", "token_sent"]  #CHANGE Nov 28
    if not all(isinstance(b.get(k), (int, float)) and b.get(k) > 0 for k in need):  #CHANGE Nov 28
        if d.get("do_view_change") and (leader or (leader is None and "inject_end" in b)):   # the leader's file, but the view change never completed  #CHANGE Nov 28
            m["vc_failed"] = True  #CHANGE Nov 28
            m["vc_rounds"] = float(b.get("rounds") or 0)  #CHANGE Nov 28
            m["vc_notes"].append("FAILED: view change did not complete (%d rounds)" % (b.get("rounds") or 0))  #CHANGE Nov 28
            if not b:  #CHANGE Nov 28
                m["vc_notes"].append("no breakdown at all: the maintainer thread probably crashed")  #CHANGE Nov 28
        return  #CHANGE Nov 28
    ms = lambda a, c: (c - a) * 1e3  #CHANGE Nov 28
    rounds = b.get("rounds") or 1  #CHANGE Nov 28
    stall_first = b.get("stall_first") or b["stall"]            # older files only have the LAST stall decision  #CHANGE Nov 28
    lts = b.get("leader_trigger_sent") or 0                     # 0 / None = the leader did not send the Triggers itself  #CHANGE Nov 28
    if lts < b["stall"]:  #CHANGE Nov 28
        lts = 0  #CHANGE Nov 28
        m["vc_notes"].append("leader did not send Triggers (waited on the others')")  #CHANGE Nov 28
    t_dec = lts if lts > 0 else b["stall"]  #CHANGE Nov 28
    rj = b.get("restore_joined") or b["finalize_wait_end"]  #CHANGE Nov 28
    if not b.get("restore_joined"):  #CHANGE Nov 28
        m["vc_notes"].append("no restore_joined")  #CHANGE Nov 28
    if rounds > 1:  #CHANGE Nov 28
        m["vc_notes"].append("%d rounds (retries)" % rounds)  #CHANGE Nov 28
        if not b.get("stall_first"):  #CHANGE Nov 28
            m["vc_notes"].append("no stall_first: detection includes the failed rounds")  #CHANGE Nov 28
    m["vc_detect"] = ms(b["inject_end"], stall_first)  #CHANGE Nov 28
    m["vc_retry"] = ms(stall_first, b["stall"])  #CHANGE Nov 28
    m["vc_decide"] = ms(b["stall"], t_dec)  #CHANGE Nov 28
    m["vc_trig_wait"] = ms(t_dec, b["trigger_wait_end"])  #CHANGE Nov 28
    m["vc_prep_fin"] = ms(b["trigger_wait_end"], b["finalize_sent"])  #CHANGE Nov 28
    m["vc_fin_wait"] = ms(b["finalize_sent"], b["finalize_wait_end"])  #CHANGE Nov 28
    m["vc_restore"] = ms(b["finalize_wait_end"], rj)  #CHANGE Nov 28
    m["vc_token"] = ms(rj, b["token_sent"])  #CHANGE Nov 28
    m["vc_kill_token"] = ms(b["inject_end"], b["token_sent"])         # lower bound: the kill is somewhere between inject_start and inject_end  #CHANGE Nov 28
    m["vc_kill_token_hi"] = ms(b["inject_start"], b["token_sent"])    # upper bound  #CHANGE Nov 28
    m["vc_stall_token"] = ms(b["stall"], b["token_sent"])  #CHANGE Nov 28
    m["vc_view_change"] = ms(stall_first, b["token_sent"])             # first stall decision -> new token sent (= failed rounds + stall to token)  #CHANGE Nov 28
    m["vc_inject"] = ms(b["inject_start"], b["inject_end"])  #CHANGE Nov 28
    m["vc_rounds"] = float(rounds)  #CHANGE Nov 28
    if m["vc_inject"] >= 1000:  #CHANGE Nov 28
        m["vc_notes"].append("drop-entry add did not finish within 1 s")  #CHANGE Nov 28
    m["vc_ok"] = True  #CHANGE Nov 28


# =====================================================================================
# 5. FIGURES   (metrics in, plotly figure out. No math beyond unit conversion.)
# =====================================================================================
def new_figure(title, ylabel, warmup, zero):
    """An empty figure with the common layout, the warm-up band and (optionally) a y axis starting at 0."""
    fig = go.Figure()
    fig.update_layout(title=title, xaxis_title="time since experiment start (s)", yaxis_title=ylabel,
                      hovermode="x unified", width=FIG_WIDTH, height=FIG_HEIGHT, legend=dict(orientation="h", y=-0.22),  # CHANGE Nov 25th: was height=480 only (width stretched to the window)
                      margin=dict(l=60, r=20, t=60, b=40))
    fig.add_vrect(x0=0, x1=warmup, fillcolor="orange", opacity=0.12, line_width=0,
                  annotation_text="warm-up", annotation_position="top left")
    if zero:
        fig.update_yaxes(rangemode="tozero")
    return fig


def add_line(fig, name, x_abs, y, t0, scale=1.0, **style):
    """One trace. x is shifted by t0 (the run's own start, see assign_start_times) so 0 = experiment start; NaN becomes a gap; y is multiplied by `scale`."""
    fig.add_trace(go.Scatter(x=[a - t0 for a in x_abs],
                             y=[v * scale if v == v else None for v in y],
                             name=name, mode=style.pop("mode", "lines+markers"), **style))


def fig_throughput(runs, warmup, zero):
    fig = new_figure("Committed throughput per interval (appends with ack_ready == 1)", "M packets / s", warmup, zero)
    for r in runs:
        m = r["m"]
        add_line(fig, "%s  (avg %.3f M)" % (r["label"], m["thr"] / 1e6), m["x"], m["tput"], r["t0"], 1e-6)
    for r in runs:                                               # the leader's pipe carries the injection / token timestamps (its host clock = this run's t0 clock)  #CHANGE Nov 28
        b = r["data"].get("view_change_breakdown") or {}  #CHANGE Nov 28
        if r["m"].get("vc_ok"):  #CHANGE Nov 28
            fig.add_vrect(x0=b["inject_start"] - r["t0"], x1=b["inject_end"] - r["t0"], fillcolor="gray", opacity=0.35, line_width=0,  #CHANGE Nov 28
                          annotation_text="kill (inject window)", annotation_position="bottom left")  #CHANGE Nov 28
            fig.add_vrect(x0=b["inject_end"] - r["t0"], x1=b["token_sent"] - r["t0"], fillcolor="red", opacity=0.12, line_width=0,  #CHANGE Nov 28
                          annotation_text="outage: kill to new token (leader switch clock)", annotation_position="top left")  #CHANGE Nov 28
    return fig


def fig_generation(runs, warmup, zero):
    fig = new_figure("Packet generation rate  (faint dots = per interval, line = %d-interval window)" % GEN_WINDOW,
                     "M packets / s", warmup, zero)
    for r in runs:
        m = r["m"]
        add_line(fig, "%s per-interval" % r["label"], m["x"], m["gen"], r["t0"], 1e-6,
                 mode="markers", marker=dict(size=4, opacity=0.4))
        add_line(fig, "%s %d-interval  (avg %.3f M)" % (r["label"], GEN_WINDOW, m["gen_rate"] / 1e6),
                 m["x_gen_win"], m["gen_win"], r["t0"], 1e-6, mode="lines", line=dict(width=3))
    return fig


def fig_latency(runs, warmup, zero):
    fig = new_figure("Average latency per committed append (first ingress pass -> last wait-loop pass)", "latency (us)", warmup, zero)
    for r in runs:
        m = r["m"]
        add_line(fig, "%s  (avg %.4f us)" % (r["label"], m["lat_total"]), m["x"], m["lat"], r["t0"])
    return fig


def fig_queue(runs, warmup, zero):
    fig = new_figure("Queue depth (spot samples of the depth seen at dequeue); %d cells ~ 1 packet (assumed)" % CELLS_PER_PACKET,
                     "queue depth (cells)", warmup, True)        # queue plots always start at 0
    for r in runs:
        for port, (xs, ys) in sorted(r["m"]["queue"].items(), key=lambda kv: int(kv[0]) if kv[0].isdigit() else 0):
            mean = sum(ys) / len(ys)
            add_line(fig, "%s port %s (mean %.1f)" % (r["label"], port, mean), xs, ys, r["t0"])
    return fig


def fig_recirc(runs, warmup, zero):
    fig = new_figure("Recirculations per committed append (%d-interval window)" % RECIRC_WINDOW,
                     "trips counted by seq_recirc per append", warmup, zero)
    for r in runs:
        m = r["m"]
        if m["have_recirc"]:
            add_line(fig, "%s  (avg %.4f)" % (r["label"], m["recirc_total"]), m["x_recirc_win"], m["recirc_win"], r["t0"])
    if not fig.data:                       # old files have no agg_seq_recirc_timeseries
        fig.add_annotation(text="no agg_seq_recirc_timeseries in these files", showarrow=False, xref="paper", yref="paper", x=0.5, y=0.5)
    return fig


def fig_pipeline_time(runs, warmup, zero):  # Nov 23 Dashboard updates
    """One line per pipe: the pipeline-time register sampled once per round (same x positions as the counters)."""  # Nov 23 Dashboard updates
    fig = new_figure("Pipeline time (last ring_type pass: ingress parser -> egress parser, includes traffic-manager queueing)",  # Nov 23 Dashboard updates
                     "pipeline time (ns)", warmup, zero)  # Nov 23 Dashboard updates
    for r in runs:  # Nov 23 Dashboard updates
        m = r["m"]  # Nov 23 Dashboard updates
        if m["pipe_time"]:  # Nov 23 Dashboard updates
            add_line(fig, "%s  (mean %.0f ns)" % (r["label"], m["pipe_time_mean"]), m["x_all"], m["pipe_time"], r["t0"])  # Nov 23 Dashboard updates
    if not fig.data:  # Nov 23 Dashboard updates
        fig.add_annotation(text="no pipeline_time_timeseries in these files", showarrow=False, xref="paper", yref="paper", x=0.5, y=0.5)  # Nov 23 Dashboard updates
    return fig  # Nov 23 Dashboard updates


def fig_loop_time(runs, warmup, zero):  # Nov 23 Dashboard updates
    """One line per pipe: time between two visits of the control packet (token) at that pipe = one lap of the ring."""  # Nov 23 Dashboard updates
    fig = new_figure("Control packet loop time per lap  (faint dots = per interval, line = %d-interval window)" % GEN_WINDOW,  # Nov 23 Dashboard updates
                     "loop time (us)", warmup, zero)  # Nov 23 Dashboard updates
    palette = ["#636efa", "#EF553B", "#00cc96", "#ab63fa", "#FFA15A", "#19d3f3", "#FF6692", "#B6E880", "#FF97FF", "#FECB52"]  # Nov 23 Dashboard updates: plotly's default colours, so the dots and the line of one pipe match
    for i, r in enumerate(runs):  # Nov 23 Dashboard updates
        m = r["m"]  # Nov 23 Dashboard updates
        col = palette[i % len(palette)]  # Nov 23 Dashboard updates
        if m["loop"]:  # Nov 23 Dashboard updates
            add_line(fig, "%s per-interval" % r["label"], m["x"], m["loop"], r["t0"], mode="markers", marker=dict(size=4, opacity=0.4, color=col), showlegend=False)  # Nov 23 Dashboard updates
            add_line(fig, "%s %d-interval  (avg %.3f us)" % (r["label"], GEN_WINDOW, m["loop_total"]), m["x_gen_win"], m["loop_win"], r["t0"], mode="lines", line=dict(width=3, color=col))  # Nov 23 Dashboard updates
    if not fig.data:  # Nov 23 Dashboard updates
        fig.add_annotation(text="no control_packet_count_timeseries in these files", showarrow=False, xref="paper", yref="paper", x=0.5, y=0.5)  # Nov 23 Dashboard updates
    return fig  # Nov 23 Dashboard updates


# One entry per graph tab inside a ring section: (tab label, figure function).
RING_GRAPHS = [("Throughput", fig_throughput), ("Generation", fig_generation), ("Latency", fig_latency),
               ("Queue", fig_queue), ("Recirculations", fig_recirc),  # Nov 23 Dashboard updates
               ("Pipeline time", fig_pipeline_time), ("Control packet loop", fig_loop_time)]  # Nov 23 Dashboard updates


def spread(vals):  # CHANGE Nov 24th: mean and error bar of one value per repeat
    """-> (mean, error). The error is ERRBARS: std (sample, n-1) | sem (std / sqrt(n)) | ci95 (t * sem). One repeat -> error 0."""  # CHANGE Nov 24th
    n = len(vals)  # CHANGE Nov 24th
    mean = sum(vals) / n  # CHANGE Nov 24th
    if n < 2:  # CHANGE Nov 24th
        return mean, 0.0  # CHANGE Nov 24th
    sd = math.sqrt(sum((v - mean) ** 2 for v in vals) / (n - 1))  # CHANGE Nov 24th
    if ERRBARS == "sem":  # CHANGE Nov 24th
        return mean, sd / math.sqrt(n)  # CHANGE Nov 24th
    if ERRBARS == "ci95":  # CHANGE Nov 24th
        return mean, T95.get(n - 1, 1.96) * sd / math.sqrt(n)  # CHANGE Nov 24th
    return mean, sd  # CHANGE Nov 24th


def aggregate_stats(groups, key, how):  # CHANGE Nov 24th: like aggregate_points, but across repeats
    """Collapse each (ring size, nsperpkt) group into ONE number PER REPEAT (the pipes of one repeat are summed or averaged,
    exactly as before), then average the repeats. groups = {(ring, nsperpkt): runs of ALL repeats}.
    Returns {nsperpkt: {ring_size: (mean over repeats, error across repeats, number of repeats)}}.
    A repeat that lacks one of its pipes' files (ring size N needs N files) is ignored whenever a complete repeat exists,
    so a partial sum can never pull the mean down."""  # CHANGE Nov 24th
    out = {}  # CHANGE Nov 24th
    for (ring, ns), runs in sorted(groups.items()):  # CHANGE Nov 24th
        if ring == 0:  # CHANGE Nov 24th
            continue  # CHANGE Nov 24th
        by_rep = {}  # CHANGE Nov 24th
        for r in runs:  # CHANGE Nov 24th
            by_rep.setdefault(r["repeat"], []).append(r)  # CHANGE Nov 24th
        full = {k: v for k, v in by_rep.items() if len(v) == ring}  # CHANGE Nov 24th
        per_rep = []  # CHANGE Nov 24th
        for rep, rs in sorted((full or by_rep).items()):  # CHANGE Nov 24th
            vals = [r["m"][key] for r in rs if r["m"][key] == r["m"][key]]       # drop NaN  # CHANGE Nov 24th
            if vals:  # CHANGE Nov 24th
                per_rep.append(sum(vals) if how == "sum" else sum(vals) / len(vals))  # CHANGE Nov 24th
        if per_rep:  # CHANGE Nov 24th
            mean, err = spread(per_rep)  # CHANGE Nov 24th
            out.setdefault(ns, {})[ring] = (mean, err, len(per_rep))  # CHANGE Nov 24th
    return out  # CHANGE Nov 24th


def aggregate_points(groups, key, how):  # CHANGE Nov 24th: now just the means of aggregate_stats (same return shape as before)
    """Same as before: {nsperpkt: {ring_size: value}}, where value is the mean over the repeats."""  # CHANGE Nov 24th
    return {ns: {ring: v[0] for ring, v in by_ring.items()} for ns, by_ring in aggregate_stats(groups, key, how).items()}  # CHANGE Nov 24th


def fig_aggregate(groups, key, title, ylabel, scale, how, overlay_key=None):  # CHANGE Nov 25th: overlay_key = a second metric drawn as dashed lines that start hidden (the page's checkbox shows them)
    """One total vs ring size. One line per nsperpkt."""
    fig = go.Figure()
    fig.update_layout(title=title, xaxis_title="ring size", yaxis_title=ylabel, width=FIG_WIDTH, height=FIG_HEIGHT,  # CHANGE Nov 25th: was height=480 only
                      xaxis=dict(dtick=1), margin=dict(l=60, r=20, t=60, b=40))
    nrep = 1  # CHANGE Nov 24th: most repeats behind any point (for the title)
    for ns, by_ring in sorted(aggregate_stats(groups, key, how).items()):  # CHANGE Nov 24th: mean + error over the repeats instead of one value
        rings = sorted(by_ring)
        errs = [by_ring[r][1] * scale for r in rings]  # CHANGE Nov 24th
        nrep = max([nrep] + [by_ring[r][2] for r in rings])  # CHANGE Nov 24th
        fig.add_trace(go.Scatter(x=rings, y=[by_ring[r][0] * scale for r in rings], mode="lines+markers",  # CHANGE Nov 24th
                                 name="%d ns/pkt" % ns, error_y=dict(type="data", array=errs, visible=any(e > 0 for e in errs))))  # CHANGE Nov 24th
    if overlay_key:  # CHANGE Nov 25th: dashed overlay lines, hidden until the checkbox above the graph is ticked (meta="overlay" is what the page script looks for)
        fig.update_layout(showlegend=True, legend=dict(orientation="h", y=-0.15))  # CHANGE Nov 25th: legend always on and BELOW the plot (a legend at the side widens when the overlay entry appears and shrinks the plot area)
        for i, (ns, by_ring) in enumerate(sorted(aggregate_stats(groups, overlay_key, how).items())):  # CHANGE Nov 25th
            rings = sorted(by_ring)  # CHANGE Nov 25th
            fig.add_trace(go.Scatter(x=rings, y=[by_ring[r][0] * scale for r in rings], mode="lines", name="generated, %d ns/pkt" % ns, visible=False, meta="overlay",  # CHANGE Nov 25th
                                     line=dict(dash="dash", color=["#636efa", "#EF553B", "#00cc96", "#ab63fa", "#FFA15A", "#19d3f3", "#FF6692", "#B6E880", "#FF97FF", "#FECB52"][i % 10])))  # CHANGE Nov 25th: same colour as the solid line of that nsperpkt
    if nrep > 1:  # CHANGE Nov 24th
        fig.update_layout(title=title + "  [mean of %d repeats, error bars = %s]" % (nrep, ERRBARS))  # CHANGE Nov 24th
    return fig


VC_PHASES = [("vc_detect", "detection (kill to stall decision)"), ("vc_retry", "failed-round overhead"),  #CHANGE Nov 28
             ("vc_decide", "decision + send Triggers"), ("vc_trig_wait", "Trigger round trip / wait"),  #CHANGE Nov 28
             ("vc_prep_fin", "prep + send Finalize"), ("vc_fin_wait", "Finalize round trip / wait"),  #CHANGE Nov 28
             ("vc_restore", "restore join"), ("vc_token", "send new token")]  #CHANGE Nov 28


def fig_vc_phases(groups, ns, phases=None, what="View change phases"):  #CHANGE Nov 28
    """Stacked bars: where the time between the kill and the new token goes, per ring size (mean over repeats; error bar = spread of that phase)."""  #CHANGE Nov 28
    fig = go.Figure()  #CHANGE Nov 28
    fig.update_layout(title=what + ", %d ns/pkt (leader host clock)" % ns, barmode="stack", xaxis_title="ring size", yaxis_title="ms",  #CHANGE Nov 28
                      width=FIG_WIDTH, height=FIG_HEIGHT, xaxis=dict(dtick=1), legend=dict(orientation="h", y=-0.22), margin=dict(l=60, r=20, t=60, b=40))  #CHANGE Nov 28
    nrep = 1  #CHANGE Nov 28
    for key, label in (phases or VC_PHASES):  #CHANGE Nov 28
        by_ring = aggregate_stats(groups, key, "mean").get(ns, {})  #CHANGE Nov 28
        rings = sorted(by_ring)  #CHANGE Nov 28
        if not rings:  #CHANGE Nov 28
            continue  #CHANGE Nov 28
        errs = [by_ring[r][1] for r in rings]  #CHANGE Nov 28
        nrep = max([nrep] + [by_ring[r][2] for r in rings])  #CHANGE Nov 28
        fig.add_trace(go.Bar(x=rings, y=[by_ring[r][0] for r in rings], name=label, error_y=dict(type="data", array=errs, visible=any(e > 0 for e in errs))))  #CHANGE Nov 28
    if nrep > 1:  #CHANGE Nov 28
        fig.update_layout(title=what + ", %d ns/pkt (leader host clock)  [mean of %d repeats, error bars = %s]" % (ns, nrep, ERRBARS))  #CHANGE Nov 28
    return fig  #CHANGE Nov 28


def fig_throughput_vs_latency(groups):
    """x = total committed throughput (pipes added up), y = average latency (pipes averaged).
    One point per ring size, labelled with the ring size; one line per nsperpkt (the line connects the
    points in ring-size order, so a curve that bends back on itself is easy to read).
    Same convention as the old plot.py: throughput on x, latency on y."""
    thr = aggregate_stats(groups, "thr", "sum")  # CHANGE Nov 24th: (mean, error, n repeats) instead of one number
    lat = aggregate_stats(groups, "lat_total", "mean")  # CHANGE Nov 24th
    fig = go.Figure()
    fig.update_layout(title="Throughput vs latency as ring size increases (labels = ring size)",
                      xaxis_title="total committed throughput (M packets / s)", yaxis_title="average latency (us)",
                      width=FIG_WIDTH, height=FIG_HEIGHT, margin=dict(l=60, r=20, t=60, b=40))  # CHANGE Nov 25th: was height=480 only
    for ns in sorted(thr):
        rings = [r for r in sorted(thr[ns]) if r in lat.get(ns, {})]     # ring sizes that have BOTH numbers
        if not rings:
            continue
        ex = [thr[ns][r][1] / 1e6 for r in rings]  # CHANGE Nov 24th: horizontal error bar = spread of the throughput over the repeats
        ey = [lat[ns][r][1] for r in rings]  # CHANGE Nov 24th: vertical error bar = spread of the latency over the repeats
        fig.add_trace(go.Scatter(
            x=[thr[ns][r][0] / 1e6 for r in rings], y=[lat[ns][r][0] for r in rings],  # CHANGE Nov 24th
            error_x=dict(type="data", array=ex, visible=any(e > 0 for e in ex)), error_y=dict(type="data", array=ey, visible=any(e > 0 for e in ey)),  # CHANGE Nov 24th
            mode="lines+markers+text", text=[str(r) for r in rings], textposition="top center",
            name="%d ns/pkt" % ns,
            hovertemplate="ring %{text}<br>%{x:.3f} M pps<br>%{y:.4f} us<extra>" + "%d ns/pkt" % ns + "</extra>"))
    nrep = max([thr[ns][r][2] for ns in thr for r in thr[ns]] + [1])  # CHANGE Nov 24th
    if nrep > 1:  # CHANGE Nov 24th
        fig.update_layout(title="Throughput vs latency as ring size increases (labels = ring size)  [mean of %d repeats, error bars = %s]" % (nrep, ERRBARS))  # CHANGE Nov 24th
    return fig


def fig_throughput_vs_latency_per_pipe(groups):
    """The throughput-vs-latency view that stays meaningful when every pipe has its OWN generator.
    In the aggregate version the x axis is (number of pipes) x (one pipe's rate), so it only restates the ring size.
    Here x = committed throughput of ONE pipe (pipes averaged), y = latency, one line per ring size, and the
    points are labelled with nsperpkt (smaller number = more offered load). With an nsperpkt sweep each ring
    size becomes a real throughput-latency curve; with a single load each ring is one point, so the vertical
    spread at the same x is exactly 'latency growth at constant per-pipe throughput'."""
    thr = aggregate_stats(groups, "thr", "mean")  # CHANGE Nov 24th: (mean, error, n repeats) instead of one number
    lat = aggregate_stats(groups, "lat_total", "mean")  # CHANGE Nov 24th
    by_ring = {}                                                    # {ring: [(nsperpkt, throughput M, latency us, throughput error M, latency error us)]}  # CHANGE Nov 24th
    for ns in thr:
        for ring in thr[ns]:
            if ring in lat.get(ns, {}):
                by_ring.setdefault(ring, []).append((ns, thr[ns][ring][0] / 1e6, lat[ns][ring][0], thr[ns][ring][1] / 1e6, lat[ns][ring][1]))  # CHANGE Nov 24th
    fig = go.Figure()
    fig.update_layout(title="Throughput vs latency per pipe (one line per ring size, labels = nsperpkt)",
                      xaxis_title="committed throughput per pipe (M packets / s)", yaxis_title="average latency (us)",
                      width=FIG_WIDTH, height=FIG_HEIGHT, margin=dict(l=60, r=20, t=60, b=40))  # CHANGE Nov 25th: was height=480 only
    for ring, pts in sorted(by_ring.items()):
        pts.sort(key=lambda p: -p[0])                               # lightest load first -> heaviest last
        fig.add_trace(go.Scatter(x=[p[1] for p in pts], y=[p[2] for p in pts], mode="lines+markers+text",
                                 error_x=dict(type="data", array=[p[3] for p in pts], visible=any(p[3] > 0 for p in pts)),  # CHANGE Nov 24th
                                 error_y=dict(type="data", array=[p[4] for p in pts], visible=any(p[4] > 0 for p in pts)),  # CHANGE Nov 24th
                                 text=["%d ns" % p[0] for p in pts], textposition="top center", name="ring %d" % ring))
    return fig


# =====================================================================================
# 6. TABLES
# =====================================================================================
def na(text):
    """'nan' -> 'n/a' for the table."""
    return "n/a" if text.strip().lower() == "nan" else text


def overview_table(runs, skipped, extra=""):  # Nov 23 Dashboard updates: extra = html shown under the table
    """One row per file with its totals, plus the list of skipped files."""
    head = ["ring", "ns/pkt", "repeat", "switch", "pipe", "loop ports*", "samples (kept)",
            "throughput (M pps)", "generation (M pps)",  # CHANGE Nov 24th: FIX - these two headers were inside a comment (my Nov 23 loop-ports edit), so every column after "samples (kept)" sat under the wrong header
            "committed / generated", "latency (us)", "recirc / append", "note"]  # CHANGE Nov 24th: also added the "repeat" column to this list
    rows = []
    for r in sorted(runs, key=lambda r: (r["ring"], r["ns"], r["repeat"], r["switch"], r["pipe"])):  # CHANGE Nov 24th: repeats listed one after the other
        m = r["m"]
        notes = []
        if not m["have_jc"]:
            notes.append("no tput_jitter: stamps uncorrected")
        if m["lat_worst"] > 0.45:
            notes.append("latency cleanup ambiguous (%.2f)" % m["lat_worst"])
        if m["warmup_used"] == 0:
            notes.append("run shorter than warm-up")
        rows.append([r["ring"], r["ns"], r["repeat"], r["switch"], r["pipe"], len(m["queue"]),  # CHANGE Nov 24th: extra "repeat" value (and the "samples (kept)" value is back on its own line: my comment had swallowed it)  # Nov 23 Dashboard updates: loop ports
                     "%d (%d)" % (m["n"], m["n_kept"]),  # CHANGE Nov 24th
                     "%.3f" % (m["thr"] / 1e6), "%.3f" % (m["gen_rate"] / 1e6), "%.4f" % ratio(m["thr"], m["gen_rate"]),
                     "%.4f" % m["lat_total"], na("%.3f" % m["recirc_total"]), "; ".join(notes)])
    out = ["<table><tr>" + "".join("<th>%s</th>" % html.escape(h) for h in head) + "</tr>"]
    for row in rows:
        out.append("<tr>" + "".join("<td>%s</td>" % html.escape(str(c)) for c in row) + "</tr>")
    out.append("</table>")
    out.append("<p class='note'>throughput = appends with ack_ready == 1 (Theil-Sen slope after the warm-up); "
               "generation = pktgen counter slope; latency = per committed append. "  # Nov 23 Dashboard updates
               "*loop ports = sequencing + wait ports whose queue depth is not always 0 (the exact split is not in the JSON).</p>")  # Nov 23 Dashboard updates
    out.append(extra)  # Nov 23 Dashboard updates: sequence-number check + commits/generated, shown under the table
    if skipped:
        out.append("<h3>Skipped files</h3><ul>")
        for path, why in skipped:
            out.append("<li><code>%s</code> &mdash; %s</li>" % (html.escape(os.path.join(os.path.basename(os.path.dirname(path)), os.path.basename(path))), html.escape(why)))  # CHANGE Nov 24th: show the folder too (repeat files share one name)
        out.append("</ul>")
    return "\n".join(out)


VC_COLS = [("vc_kill_token", "kill to token (lower)"), ("vc_kill_token_hi", "kill to token (upper)"), ("vc_detect", "detection"),  #CHANGE Nov 28
           ("vc_retry", "failed rounds"), ("vc_decide", "decision + send Triggers"), ("vc_trig_wait", "Trigger wait"),  #CHANGE Nov 28
           ("vc_prep_fin", "prep + send Finalize"), ("vc_fin_wait", "Finalize wait"), ("vc_restore", "restore join"),  #CHANGE Nov 28
           ("vc_token", "send token"), ("vc_stall_token", "stall to token")]  #CHANGE Nov 28


def vc_tables_html(groups, exp_groups):  #CHANGE Nov 28
    """Two tables: (1) per ring size, mean +/- error across repeats; (2) one row per repeat with every raw phase, lost positions and notes."""  #CHANGE Nov 28
    stats = {k: aggregate_stats(groups, k, "mean") for k, _ in VC_COLS}  #CHANGE Nov 28
    out = ["<h3>Per ring size: mean +/- %s across repeats (ms)</h3>" % ERRBARS,  #CHANGE Nov 28
           "<p class='note'>All times are on the LEADER's host clock. kill to token: lower bound starts when the drop-entry add returned, "  #CHANGE Nov 28
           "upper bound when it started (the kill happened somewhere in between). Detection is a lower bound for the same reason. "  #CHANGE Nov 28
           "failed rounds = time between the first and the last stall decision (0 when the first round worked). "  #CHANGE Nov 28
           "The leader pipe is the file whose switch_id equals view_change_leader (older files: the one with the injection timestamps). "  #CHANGE Nov 28
           "A leader file WITHOUT a completed view change counts as a failed repeat: it is listed below and EXCLUDED from the means; "  #CHANGE Nov 28
           "'completed' says how many repeats the means are based on.</p>",  #CHANGE Nov 28
           "<table><tr>" + "".join("<th>%s</th>" % html.escape(h) for h in ["ring", "ns/pkt", "view changes completed"] + [c for _, c in VC_COLS]) + "</tr>"]  #CHANGE Nov 28
    for (ring, ns) in sorted(groups):  #CHANGE Nov 28
        led = [r for r in groups[(ring, ns)] if r["m"]["vc_ok"] or r["m"]["vc_failed"]]   # the leader's file of every repeat that had a view change  #CHANGE Nov 28
        if ring == 0 or not led:  #CHANGE Nov 28
            continue  #CHANGE Nov 28
        cells = [ring, ns, "%d of %d" % (sum(1 for r in led if r["m"]["vc_ok"]), len(led))]  #CHANGE Nov 28
        for k, _ in VC_COLS:  #CHANGE Nov 28
            v = stats[k].get(ns, {}).get(ring)  #CHANGE Nov 28
            cells.append("n/a" if v is None else ("%.1f" % v[0] if v[2] < 2 else "%.1f +/- %.1f" % (v[0], v[1])))  #CHANGE Nov 28
        out.append("<tr>" + "".join("<td>%s</td>" % html.escape(str(c)) for c in cells) + "</tr>")  #CHANGE Nov 28
    out.append("</table>")  #CHANGE Nov 28
    out.append("<h3>Per repeat (ms)</h3>")  #CHANGE Nov 28
    head = ["ring", "ns/pkt", "repeat", "rounds", "Triggers rx", "Finalize rx", "inject add"] + [c for _, c in VC_COLS] + ["lost positions", "notes"]  #CHANGE Nov 28
    out.append("<table><tr>" + "".join("<th>%s</th>" % html.escape(h) for h in head) + "</tr>")  #CHANGE Nov 28
    for (ring, ns, repeat), rs in sorted(exp_groups.items()):  #CHANGE Nov 28
        if ring == 0:  #CHANGE Nov 28
            continue  #CHANGE Nov 28
        seqs = [r["data"].get("final_committed_seq_no") for r in rs]  #CHANGE Nov 28
        if len(rs) == ring and None not in seqs:                 # complete group: the same lost-positions arithmetic as the sequence check  #CHANGE Nov 28
            seed = max(r["data"].get("start_seed_seq_no", r["data"].get("seed", 0)) for r in rs)  #CHANGE Nov 28
            lost = "{:,}".format(max(seqs) - seed - sum(r["m"]["final_commits"] for r in rs))  #CHANGE Nov 28
        else:  #CHANGE Nov 28
            lost = "n/a"  #CHANGE Nov 28
        for r in rs:  #CHANGE Nov 28
            m = r["m"]  #CHANGE Nov 28
            if not (m["vc_ok"] or m["vc_failed"]):  #CHANGE Nov 28
                continue  #CHANGE Nov 28
            b = r["data"].get("view_change_breakdown") or {}  #CHANGE Nov 28
            if m["vc_failed"]:  #CHANGE Nov 28
                cells = [ring, ns, repeat, int(m["vc_rounds"]), b.get("rx_trigger", "n/a"), b.get("rx_finalize", "n/a"), "n/a"] + ["n/a"] * len(VC_COLS) + [lost, "; ".join(m["vc_notes"])]  #CHANGE Nov 28
            else:  #CHANGE Nov 28
                cells = [ring, ns, repeat, int(m["vc_rounds"]), b.get("rx_trigger", "n/a"), b.get("rx_finalize", "n/a"), "%.1f" % m["vc_inject"]]  #CHANGE Nov 28
                cells += ["%.1f" % m[k] for k, _ in VC_COLS]  #CHANGE Nov 28
                cells += [lost, "; ".join(m["vc_notes"])]  #CHANGE Nov 28
            out.append("<tr>" + "".join("<td>%s</td>" % html.escape(str(c)) for c in cells) + "</tr>")  #CHANGE Nov 28
    out.append("</table>")  #CHANGE Nov 28
    return "\n".join(out)  #CHANGE Nov 28


def seq_check_html(groups):  # Nov 23 Dashboard updates
    """One row per (ring, nsperpkt): final seq and commits / generated (fit) per pipe; does highest final seq - seed equal all commits?"""  # Nov 23 Dashboard updates
    head = ["ring", "ns/pkt", "repeat", "final seq per pipe", "commits / generated (fit) per pipe", "sum of commits",  # CHANGE Nov 24th: added the "repeat" column  # Nov 23 Dashboard updates
            "highest final seq - seed", "difference", "matches expected?"]  # Nov 23 Dashboard updates
    rows = []  # Nov 23 Dashboard updates
    for (ring, ns, repeat), rs in sorted(groups.items()):  # CHANGE Nov 24th: groups is now per repeat, so every repeat gets its own row  # Nov 23 Dashboard updates
        if ring == 0:  # Nov 23 Dashboard updates
            continue  # Nov 23 Dashboard updates
        rs = sorted(rs, key=lambda r: (r["switch"], r["pipe"]))  # Nov 23 Dashboard updates
        seqs = [r["data"].get("final_committed_seq_no") for r in rs]  # Nov 23 Dashboard updates
        per_seq = "<br>".join("%s: %s" % (r["label"], "{:,}".format(v) if v is not None else "n/a") for r, v in zip(rs, seqs))  # Nov 23 Dashboard updates
        per_ratio = "<br>".join("%s: %.4f" % (r["label"], ratio(r["m"]["thr"], r["m"]["gen_rate"])) for r in rs)  # Nov 23 Dashboard updates
        total = sum(r["m"]["final_commits"] for r in rs)  # Nov 23 Dashboard updates
        ids = [(r["switch"], r["pipe"]) for r in rs]  # Nov 23 Dashboard updates
        if None in seqs or len(set(ids)) != len(ids):  # Nov 23 Dashboard updates
            hi_txt, diff_txt, ok = "n/a", "n/a", "n/a (missing seq or several runs mixed in this group)"  # Nov 23 Dashboard updates
        else:  # Nov 23 Dashboard updates
            seed = max(r["data"].get("start_seed_seq_no", r["data"].get("seed", 0)) for r in rs)       # seed is logged as start_seed_seq_no; older files -> 0  # Nov 23 Dashboard updates
            hi = max(seqs) - seed  # Nov 23 Dashboard updates
            hi_txt, diff_txt = "{:,}".format(hi), "{:+,}".format(hi - total)  # Nov 23 Dashboard updates
            if any(r["data"].get("do_view_change") for r in rs):  # Nov 23 Dashboard updates: a view change loses the appends in flight, so some positions are reserved but never committed
                VC_SLACK_S = 1.0  # Nov 23 Dashboard updates: seconds on top of the measured view change time for failure detection + token re-injection (0.17 s seen)
                vc_s = max((r["data"].get("view_change_duration") or 0) for r in rs) / 1e9  # Nov 23 Dashboard updates
                vk = [r["m"]["vc_kill_token_hi"] for r in rs if r["m"].get("vc_kill_token_hi", float("nan")) == r["m"].get("vc_kill_token_hi", float("nan"))]  #CHANGE Nov 28
                vc_s = max(vk) / 1e3 if vk else vc_s              # host-clock kill to new token (upper bound) instead of the data-plane read  #CHANGE Nov 28
                gen = sum(r["m"]["gen_rate"] for r in rs)  # Nov 23 Dashboard updates: positions generated per second, all pipes
                lost = hi - total  # Nov 23 Dashboard updates
                if lost < 0:  # Nov 23 Dashboard updates
                    ok = "NO (seq is %s BELOW the commits: the new view restarted or repeated sequence numbers)" % "{:,}".format(-lost)  # Nov 23 Dashboard updates
                elif lost <= gen * (vc_s + VC_SLACK_S):  # Nov 23 Dashboard updates
                    ok = "yes (view change %.0f ms: %s positions lost = %.2f s of generation)" % (vc_s * 1e3, "{:,}".format(lost), lost / max(1.0, gen))  # Nov 23 Dashboard updates
                else:  # Nov 23 Dashboard updates
                    ok = "NO (%s positions lost = %.2f s of generation; a %.0f ms view change + %.1f s explains at most %.2f s)" % ("{:,}".format(lost), lost / max(1.0, gen), vc_s * 1e3, VC_SLACK_S, vc_s + VC_SLACK_S)  # Nov 23 Dashboard updates
            else:  # Nov 23 Dashboard updates
                ok = "yes" if hi == total else "NO (%s positions reserved but never committed)" % diff_txt if hi > total else "NO (seq below commits)"  # Nov 23 Dashboard updates
        rows.append([ring, ns, repeat, per_seq, per_ratio, "{:,}".format(total), hi_txt, diff_txt, ok])  # CHANGE Nov 24th: repeat column  # Nov 23 Dashboard updates
    out = ["<h3>Committed sequence number check</h3>",  # Nov 23 Dashboard updates
           "<p class='note'>Expected: highest final seq (over all pipes, minus the seed from start_seed_seq_no, 0 if the file has none) = sum of the commits of all pipes. "  # Nov 23 Dashboard updates
           "A single pipe's own value can be lower: it only sees the commits made on that pipe. "  # Nov 23 Dashboard updates
           "With do_view_change set the appends in flight are lost, so instead: 0 <= difference <= generation during (view change time + 1 s); a negative difference = the new view restarted or repeated sequence numbers. "  # Nov 23 Dashboard updates
           "commits / generated is the same fit as the table above.</p>",  # Nov 23 Dashboard updates
           "<table><tr>" + "".join("<th>%s</th>" % html.escape(h) for h in head) + "</tr>"]  # Nov 23 Dashboard updates
    for row in rows:  # Nov 23 Dashboard updates
        out.append("<tr>" + "".join("<td>%s</td>" % (c if i in (3, 4) else html.escape(str(c))) for i, c in enumerate(row)) + "</tr>")  # CHANGE Nov 24th: the two html columns moved from 2,3 to 3,4  # Nov 23 Dashboard updates
    out.append("</table>")  # Nov 23 Dashboard updates
    return "\n".join(out)  # Nov 23 Dashboard updates


# =====================================================================================
# 7. DASHBOARD   (a section = a top-row tab; a panel = a second-row tab inside it)
# =====================================================================================
CSS = """<style>
  body { font-family: sans-serif; margin: 20px; }
  .tabs { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 10px; }
  .tabs button { padding: 8px 14px; cursor: pointer; border: 1px solid #bbb; background: #f4f4f4; border-radius: 4px; }
  .tabs button.active { background: #636efa; border-color: #636efa; color: white; }
  .sections { border-bottom: 1px solid #ddd; padding-bottom: 10px; }
  .sections button { font-weight: bold; }
  .panels, .panel { display: none; }
  table { border-collapse: collapse; font-size: 14px; }
  th, td { border: 1px solid #ccc; padding: 4px 10px; text-align: right; }
  th { background: #f4f4f4; }
  .note { color: #666; font-size: 13px; }
  .zerobox { display: inline-block; margin: 6px 0 0 60px; font-size: 13px; color: #444; cursor: pointer; }  /* Nov 23 Dashboard updates */
</style>"""

# Tiny navigation script: pick a section (top row), then a panel (second row).
# Switching section keeps the SAME panel name when the new section has it (e.g. stay on "Latency" while
# you flip between ring sizes), which makes comparing rings easy.
JS = """<script>
function show(sec, idx) {
  document.querySelectorAll('.sections button').forEach(b => b.classList.toggle('active', b.dataset.sec === sec));
  document.querySelectorAll('.panels').forEach(p => p.style.display = (p.dataset.sec === sec) ? 'flex' : 'none');
  document.querySelectorAll('.panels button').forEach(b =>
      b.classList.toggle('active', b.dataset.sec === sec && +b.dataset.idx === idx));
  document.querySelectorAll('.panel').forEach(p => {
    const on = p.dataset.sec === sec && +p.dataset.idx === idx;
    p.style.display = on ? 'block' : 'none';
    // plotly figures drawn while hidden have zero width: redraw when they become visible
    if (on) p.querySelectorAll('.plotly-graph-div').forEach(g => Plotly.Plots.resize(g));
  });
}
function selectSection(sec) {
  const active = document.querySelector('.panels button.active');
  let idx = 0;
  if (active) {
    const same = document.querySelector(`.panels button[data-sec="${sec}"][data-label="${CSS.escape(active.dataset.label)}"]`);
    if (same) idx = +same.dataset.idx;
  }
  show(sec, idx);
}
// Nov 23 Dashboard updates: a checkbox above EVERY graph: "start both axes at (0, 0)" (rangemode tozero = the bottom-left corner is (0, 0)).
// Unchecking puts back whatever the graph had before (e.g. the queue graphs always start y at 0).  // Nov 23 Dashboard updates
function addZeroBoxes() {  // Nov 23 Dashboard updates
  document.querySelectorAll('.plotly-graph-div').forEach(g => {  // Nov 23 Dashboard updates
    if (g.dataset.zeroBox) return;  // Nov 23 Dashboard updates
    g.dataset.zeroBox = '1';  // Nov 23 Dashboard updates
    const orig = {x: (g.layout.xaxis || {}).rangemode || 'normal', y: (g.layout.yaxis || {}).rangemode || 'normal'};  // Nov 23 Dashboard updates
    const lab = document.createElement('label');  // Nov 23 Dashboard updates
    lab.className = 'zerobox';  // Nov 23 Dashboard updates
    const cb = document.createElement('input');  // Nov 23 Dashboard updates
    cb.type = 'checkbox';  // Nov 23 Dashboard updates
    cb.addEventListener('change', () => Plotly.relayout(g, {  // Nov 23 Dashboard updates
      'xaxis.rangemode': cb.checked ? 'tozero' : orig.x, 'yaxis.rangemode': cb.checked ? 'tozero' : orig.y,  // Nov 23 Dashboard updates
      'xaxis.autorange': true, 'yaxis.autorange': true}).then(() => {  // Nov 23 Dashboard updates
        if (!cb.checked) return;  // Nov 23 Dashboard updates
        // data before x = 0 (e.g. queue samples taken before the experiment start) would still push the corner below 0: clamp it  // Nov 23 Dashboard updates
        const xr = g._fullLayout.xaxis.range, yr = g._fullLayout.yaxis.range, upd = {};  // Nov 23 Dashboard updates
        if (xr[0] < 0) upd['xaxis.range'] = [0, xr[1]];  // Nov 23 Dashboard updates
        if (yr[0] < 0) upd['yaxis.range'] = [0, yr[1]];  // Nov 23 Dashboard updates
        if (Object.keys(upd).length) Plotly.relayout(g, upd);  // Nov 23 Dashboard updates
      }));  // Nov 23 Dashboard updates
    lab.appendChild(cb);  // Nov 23 Dashboard updates
    lab.appendChild(document.createTextNode(' start both axes at (0, 0)'));  // Nov 23 Dashboard updates
    g.parentNode.insertBefore(lab, g);  // Nov 23 Dashboard updates
  });  // Nov 23 Dashboard updates
}  // Nov 23 Dashboard updates
window.addEventListener('load', addZeroBoxes);  // Nov 23 Dashboard updates
// # CHANGE Nov 25th: a checkbox above any graph that has traces marked meta='overlay' (they start hidden); ticking it shows them
function addOverlayBoxes() {  // # CHANGE Nov 25th
  document.querySelectorAll('.plotly-graph-div').forEach(g => {  // # CHANGE Nov 25th
    const idx = []; g.data.forEach((t, i) => { if (t.meta === 'overlay') idx.push(i); });  // # CHANGE Nov 25th
    if (!idx.length) return;  // # CHANGE Nov 25th
    const lab = document.createElement('label'); lab.className = 'zerobox';  // # CHANGE Nov 25th
    const cb = document.createElement('input'); cb.type = 'checkbox';  // # CHANGE Nov 25th
    cb.addEventListener('change', () => Plotly.restyle(g, {visible: cb.checked}, idx));  // # CHANGE Nov 25th
    lab.appendChild(cb); lab.appendChild(document.createTextNode(' overlay generated packet rate (dashed)'));  // # CHANGE Nov 25th
    g.parentNode.insertBefore(lab, g);  // # CHANGE Nov 25th
  });  // # CHANGE Nov 25th
}  // # CHANGE Nov 25th
window.addEventListener('load', addOverlayBoxes);  // # CHANGE Nov 25th
window.addEventListener('load', () => show('__FIRST__', 0));
</script>"""


def build_dashboard(sections, out_path, offline):
    """sections = [(section_id, section_label, [(panel_label, panel), ...]), ...]
    panel is either a plotly Figure or a ready-made html string."""
    section_buttons, panel_rows, panel_divs = [], [], []
    first_figure = True
    for sid, slabel, panels in sections:
        section_buttons.append("<button data-sec='%s' onclick=\"selectSection('%s')\">%s</button>"
                               % (sid, sid, html.escape(slabel)))
        buttons = []
        for i, (plabel, panel) in enumerate(panels):
            if isinstance(panel, go.Figure):
                # plotly.js is added ONCE (with the first figure): from the CDN, or embedded if --offline
                body = panel.to_html(full_html=False, include_plotlyjs=(True if offline else "cdn") if first_figure else False)
                first_figure = False
            else:
                body = panel
            safe = html.escape(plabel, quote=True)
            buttons.append("<button data-sec='%s' data-idx='%d' data-label='%s' onclick=\"show('%s', %d)\">%s</button>"
                           % (sid, i, safe, sid, i, safe))
            panel_divs.append("<div class='panel' data-sec='%s' data-idx='%d'>%s</div>" % (sid, i, body))
        panel_rows.append("<div class='tabs panels' data-sec='%s'>%s</div>" % (sid, "".join(buttons)))

    page = ("<!DOCTYPE html>\n<html><head><meta charset='utf-8'><title>Pringles dashboard</title>\n" + CSS +
            "</head><body>\n<div class='tabs sections'>" + "".join(section_buttons) + "</div>\n" +
            "\n".join(panel_rows) + "\n" + "\n".join(panel_divs) + "\n" +
            JS.replace("__FIRST__", sections[0][0]) + "\n</body></html>\n")
    with open(out_path, "w") as f:
        f.write(page)


# =====================================================================================
# 8. MAIN
# =====================================================================================
def assign_start_times(runs):
    """Give every run r["t0"]: the epoch time that is drawn as x = 0.

    Normally all pipes of a section share ONE origin (the earliest first sample), so the small lag between
    pipes stays visible. But every switch stamps time.time() from ITS OWN host clock. If the hosts' clocks
    disagree (or the switches were started far apart) the first samples are minutes apart and the graphs
    show two clusters with empty space between them. In that case each SWITCH gets its own origin
    (its pipes still share one, because they share a clock).
    Returns a warning text for the figures ("" when the clocks agree)."""
    first = {}
    for r in runs:
        first[r["switch"]] = min(first.get(r["switch"], float("inf")), r["data"]["global_timestamps"][0])
    spread = max(first.values()) - min(first.values())
    if spread <= ALIGN_TOLERANCE_S:
        for r in runs:
            r["t0"] = min(first.values())
        return ""
    for r in runs:
        r["t0"] = first[r["switch"]]
    return "x aligned PER SWITCH: switch first samples differ by %.0f s (host clocks not synchronised?)" % spread


def group_runs(runs):
    """{(ring_size, nsperpkt, repeat): [runs]}  -- one dashboard section per key. Duplicate labels get the file name added."""  # CHANGE Nov 24th: key now has the repeat
    groups = {}
    for r in runs:
        groups.setdefault((r["ring"], r["ns"], r["repeat"]), []).append(r)  # CHANGE Nov 24th
    for rs in groups.values():
        labels = [r["label"] for r in rs]
        for r in rs:
            if labels.count(r["label"]) > 1:
                r["label"] += " [%s]" % os.path.basename(r["path"])[:24]
    return groups


def main():
    global ERRBARS  # CHANGE Nov 24th: the --errbars choice is stored in the module setting
    ap = argparse.ArgumentParser(description="Directory of pringles JSON files -> one html dashboard")
    ap.add_argument("directory")
    ap.add_argument("--out", help="output html (default: <directory>/dashboard.html)")
    ap.add_argument("--warmup", type=float, default=WARMUP_S, help="seconds excluded from the totals (default %(default)s)")
    ap.add_argument("--offline", action="store_true", help="embed plotly.js (about 4 MB) instead of loading it from the CDN")
    ap.add_argument("--zero", action="store_true", help="start every y axis at 0 (honest scale, hides the noise)")
    ap.add_argument("--payload", type=int, help="only the runs with this payload size (default: one dashboard per payload found)")  # CHANGE Nov 24th
    ap.add_argument("--errbars", choices=["std", "sem", "ci95"], default="std", help="error bars across repeats (default %(default)s)")  # CHANGE Nov 24th
    args = ap.parse_args()
    ERRBARS = args.errbars  # CHANGE Nov 24th

    # 1) load + derive. A file that fails at either step is skipped, never fatal.
    runs, skipped = [], []
    for path in find_json_files(args.directory):
        run, why = load_run(path)
        if run is None:
            skipped.append((path, why))
            continue
        try:
            derive(run, args.warmup)
            derive_vc(run)                                            # view change phases (NaN unless this is the leader's pipe)  #CHANGE Nov 28
        except Exception as e:                                   # e.g. a stalled run with all-zero counters
            skipped.append((path, "could not compute metrics (%r)" % e))
            continue
        runs.append(run)
    if not runs:
        sys.exit("No usable raw-schema JSON files in %s (%d skipped)." % (args.directory, len(skipped)))

    # # CHANGE Nov 24th: payload sizes are never mixed (they would look like repeats) -> one dashboard per payload size
    payloads = sorted({r["payload"] for r in runs})  # CHANGE Nov 24th
    if args.payload is None and len(payloads) > 1:  # CHANGE Nov 24th
        if args.out:  # CHANGE Nov 24th
            sys.exit("Payload sizes %s are mixed in %s: pass --payload N, or drop --out to get one dashboard per payload." % (payloads, args.directory))  # CHANGE Nov 24th
        for p in payloads:  # CHANGE Nov 24th
            subprocess.call([sys.executable, os.path.abspath(__file__)] + sys.argv[1:] + ["--payload", str(p)])  # CHANGE Nov 24th: same command, one payload
        return  # CHANGE Nov 24th
    if args.payload is not None:  # CHANGE Nov 24th
        runs = [r for r in runs if r["payload"] == args.payload]  # CHANGE Nov 24th
        if not runs:  # CHANGE Nov 24th
            sys.exit("No runs with payload %d in %s (found payloads: %s)." % (args.payload, args.directory, payloads))  # CHANGE Nov 24th

    # 2) sections: Overview, Aggregate, then one per (ring, nsperpkt, repeat)  # CHANGE Nov 24th
    groups = {}  # CHANGE Nov 24th: {(ring, nsperpkt): runs of ALL repeats} -> what the Aggregate graphs average over (unchanged code below uses this name)
    for r in runs:  # CHANGE Nov 24th
        groups.setdefault((r["ring"], r["ns"]), []).append(r)  # CHANGE Nov 24th
    exp_groups = group_runs(runs)  # CHANGE Nov 24th: {(ring, nsperpkt, repeat): runs} -> one section and one sequence-check row per repeat
    n_repeats = len({r["repeat"] for r in runs})  # CHANGE Nov 24th
    sections = [("overview", "Overview", [("Totals", overview_table(runs, skipped, seq_check_html(exp_groups)))])]  # CHANGE Nov 24th: per-repeat rows  # Nov 23 Dashboard updates
    sections.append(("aggregate", "Aggregate", [
        ("Throughput vs ring size", fig_aggregate(groups, "thr", "Total committed throughput (sum over pipes)", "M packets / s", 1e-6, "sum", overlay_key="gen_rate")),  # CHANGE Nov 25th: add the generated packet rate as a dashed overlay
        ("Generation vs ring size", fig_aggregate(groups, "gen_rate", "Total generation rate (sum over pipes)", "M packets / s", 1e-6, "sum")),
        ("Latency vs ring size", fig_aggregate(groups, "lat_total", "Average latency (mean over pipes)", "us", 1.0, "mean")),
        ("Throughput vs latency", fig_throughput_vs_latency(groups)),
        ("Throughput vs latency (per pipe)", fig_throughput_vs_latency_per_pipe(groups)),
        ("Recirculations vs ring size", fig_aggregate(groups, "recirc_total", "Recirculations per append (mean over pipes)", "trips", 1.0, "mean")),
        ("Queue vs ring size", fig_aggregate(groups, "queue_mean", "Average queue size (mean over pipes; per pipe = mean of its non-idle ports)", "cells (2 cells ~ 1 packet)", 1.0, "mean")),  # Nov 23 Dashboard updates
        ("Pipeline time vs ring size", fig_aggregate(groups, "pipe_time_mean", "Average pipeline time (mean over pipes)", "ns", 1.0, "mean")),  # Nov 23 Dashboard updates
        ("Control packet loop time vs ring size", fig_aggregate(groups, "loop_total", "Average control packet loop time (mean over pipes)", "us", 1.0, "mean")),  # Nov 23 Dashboard updates
    ]))
    vc_panels = []                                               # filled here (tables + aggregate graphs) and by the ring loop below (timelines)  #CHANGE Nov 28
    if any(r["m"]["vc_ok"] or r["m"]["vc_failed"] for r in runs):  #CHANGE Nov 28
        vc_panels.append(("Tables", vc_tables_html(groups, exp_groups)))  #CHANGE Nov 28
    if any(r["m"]["vc_ok"] for r in runs):  #CHANGE Nov 28
        vc_panels.append(("View change time vs ring size", fig_aggregate(groups, "vc_kill_token", "View change time: kill to new token (leader host clock, lower bound)", "ms", 1.0, "mean")))  #CHANGE Nov 28
        for dns in sorted({k[1] for k in groups if k[0] != 0}):  #CHANGE Nov 28
            vc_panels.append(("Detection vs view change" + (" (%d ns/pkt)" % dns if len({k[1] for k in groups if k[0] != 0}) > 1 else ""), fig_vc_phases(groups, dns, [("vc_detect", "detection (kill to first stall decision, lower bound)"), ("vc_view_change", "view change (first stall decision to new token sent)")], "Detection vs view change")))  #CHANGE Nov 28
        vc_panels.append(("After detection vs ring size", fig_aggregate(groups, "vc_stall_token", "Stall decision to new token (the view change proper)", "ms", 1.0, "mean")))  #CHANGE Nov 28
        vc_panels.append(("Detection vs ring size", fig_aggregate(groups, "vc_detect", "Detection: kill to first stall decision (lower bound)", "ms", 1.0, "mean")))  #CHANGE Nov 28
        vc_ns = sorted({k[1] for k in groups if k[0] != 0})  #CHANGE Nov 28
        for vns in vc_ns:  #CHANGE Nov 28
            vc_panels.append(("Phase breakdown" + (" (%d ns/pkt)" % vns if len(vc_ns) > 1 else ""), fig_vc_phases(groups, vns)))  #CHANGE Nov 28
    if vc_panels:  #CHANGE Nov 28
        sections.append(("viewchange", "View change", vc_panels))  #CHANGE Nov 28
    else:  #CHANGE Nov 28
        print("  no view change data (view_change_breakdown) in these files: no View change tab")  #CHANGE Nov 28
    for (ring, ns, repeat), rs in sorted(exp_groups.items()):  # CHANGE Nov 24th: one section per repeat (was per (ring, ns))
        note = assign_start_times(rs)                    # sets r["t0"] for every run in this section
        if note:
            print("  ring %d, %d ns/pkt, repeat %d: %s" % (ring, ns, repeat, note))  # CHANGE Nov 24th

        panels = []
        for label, fn in RING_GRAPHS:
            fig = fn(rs, args.warmup, args.zero)
            if note:                                     # say it on the graph too, so nobody misreads the x axis
                fig.add_annotation(text=note, xref="paper", yref="paper", x=1, y=1.13, xanchor="right",
                                   showarrow=False, font=dict(color="firebrick", size=11))
            panels.append((label, fig))
        title = ("Unnamed files, %d ns/pkt" % ns) if ring == 0 else ("Ring %d, %d ns/pkt" % (ring, ns))
        if n_repeats > 1:  # CHANGE Nov 24th
            title += ", repeat %d" % repeat  # CHANGE Nov 24th: say which repeat this tab shows
        if vc_panels and any(r["m"]["vc_ok"] for r in rs):         # same figure as this ring tab's Throughput panel (with the outage shaded), also listed under View change  #CHANGE Nov 28
            vc_panels.append((title + ": timeline", [f for l, f in panels if l == "Throughput"][0]))  #CHANGE Nov 28
        sections.append(("ring%d_ns%d_r%d" % (ring, ns, repeat), title, panels))  # CHANGE Nov 24th: unique section id per repeat

    # 3) write
    out = args.out or os.path.join(args.directory, "dashboard.html" if args.payload is None else "dashboard_payload%d.html" % args.payload)  # CHANGE Nov 24th: one file per payload
    build_dashboard(sections, out, args.offline)
    print("%d files plotted, %d skipped -> %s" % (len(runs), len(skipped), out))
    for path, why in skipped:
        print("  skipped %s: %s" % (os.path.basename(path), why))


if __name__ == "__main__":
    main()
