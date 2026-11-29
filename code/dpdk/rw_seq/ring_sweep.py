#!/usr/bin/env python3
"""
ring_sweep.py - sequencer-only throughput/latency sweep for rw_seq.

For each ring size N and each offered load X (total appends/s across the ring):
  - starts rw_seq on the first N nodes over ssh (members 2..N first, then
    member 1, which injects the token); each member generates X/N appends/s
    internally (emulated experiment: appends are held, stamped, "acked", and
    not sent to storage),
  - lets the ring run for WARMUP + DURATION seconds,
  - parses each member's per-second [stats] lines from the steady-state window,
  - records achieved throughput and latency, and appends a row to a CSV.

Ring size 1 uses --self-ring: the token never leaves the process, so it
measures the sequencer's CPU path only, with no network hop.

Run from any node that can ssh (passwordless) to all ring nodes, e.g. node0:
  python3 ring_sweep.py --nodes node0,node1,node2 \
      --macs b8:e9:24:3f:ec:2e,b8:e9:24:3f:ef:0e,<node2 mac> \
      --sizes 1,2,3 --loads 1e5,1e6,2e6,5e6,1e7,2e7 --duration 10

Saturation shows up as: achieved < offered, growing max_pending / max_waiting,
nonzero drops, and latency climbing steeply.
"""
import argparse
import csv
import os
import re
import statistics
import subprocess
import time

STATS_RE = re.compile(
    r"\[stats\] tokens/s=(?P<tokens>[\d.]+)\s+acks/s=(?P<acks>[\d.]+)M\s+lat avg=(?P<avg>[\d.]+)ns "
    r"p50=(?P<p50>\d+)ns p99=(?P<p99>\d+)ns\s+rotation=(?P<rot>[\d.]+)us\s+"
    r"pending=(?P<pending>\d+) waiting=(?P<waiting>\d+) drops=(?P<drops>\d+)")
FINAL_RE = re.compile(r"drops_full=(\d+).*tx_fail=(\d+)")


def run_cmd(launcher, host, cmd):
    """Start cmd on host; returns a Popen whose stdout is the command's output."""
    if launcher == "local":
        full = ["bash", "-c", cmd]
    else:
        full = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no", host, cmd]
    return subprocess.Popen(full, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def stop_leftovers(a, hosts):
    for h in hosts:
        p = run_cmd(a.launcher, h, "sudo pkill -INT rw_seq; sleep 0.5; sudo pkill -KILL rw_seq; true")
        p.wait()


def parse_member(output):
    """Steady-state stats for one member: drop windows where the ring had already stopped."""
    lines = [m.groupdict() for m in STATS_RE.finditer(output)]
    lines = [{k: float(v) for k, v in d.items()} for d in lines]
    if not lines:
        return None
    peak_tokens = max(d["tokens"] for d in lines)
    steady = [d for d in lines if d["tokens"] >= 0.5 * peak_tokens]
    if len(steady) > 2:
        steady = steady[:-1]            # last full-speed line may be cut short by shutdown
    acks = [d["acks"] * 1e6 for d in steady]
    total_acks = sum(acks)
    final = FINAL_RE.search(output)
    return {
        "throughput": statistics.mean(acks),
        "avg_ns": sum(d["avg"] * d["acks"] for d in steady) / max(sum(d["acks"] for d in steady), 1e-12),
        "p50_ns": statistics.mean(d["p50"] for d in steady),
        "p99_ns": statistics.mean(d["p99"] for d in steady),
        "rotation_us": statistics.mean(d["rot"] for d in steady),
        "max_pending": max(d["pending"] for d in steady),
        "max_waiting": max(d["waiting"] for d in steady),
        # Drops while the ring was running. The final summary's count also includes the time
        # after member 1 stops (the token is gone, so the other members' generators fill up).
        "drops": int(steady[-1]["drops"] - steady[0]["drops"]),
        "drops_incl_shutdown": int(final.group(1)) if final else -1,
        "tx_fail": int(final.group(2)) if final else -1,
        "token_lost": "TOKEN LOST" in output,
        "windows": len(steady),
        "_acks_total": total_acks,
    }


def run_point(a, size, load):
    hosts, macs = a.nodes[:size], a.macs[:size]
    per_member = load / size
    tag = f"ring{size}_load{load:.0f}"
    if a.from_logs:     # reuse saved output instead of running
        outputs = {}
        for i in range(size):
            path = os.path.join(a.logdir, f"{tag}_member{i + 1}_{hosts[i]}.log")
            if os.path.exists(path):
                outputs[i + 1] = (hosts[i], open(path).read())
        if len(outputs) != size:
            return None
        return summarize(size, load, per_member, outputs, a, tag)
    stop_leftovers(a, hosts)
    run_secs = a.warmup + a.duration
    procs = []
    # Members 2..N first (they wait for the token); they run a bit longer than member 1.
    for i in range(size - 1, -1, -1):
        member = i + 1
        common = (f"sudo {a.rwseq} {a.eal} -- --id {member} --gen-rate {per_member:.0f} "
                  f"--warmup {a.warmup} --stats 1")
        if size == 1:
            cmd = f"{common} --self-ring --inject --inject-delay 1 --duration {run_secs + 1}"
        elif member == 1:
            cmd = (f"{common} --next-mac {macs[1]} --inject --inject-delay {a.inject_delay} "
                   f"--duration {run_secs + a.inject_delay}")
        else:
            cmd = (f"{common} --next-mac {macs[(i + 1) % size]} "
                   f"--duration {run_secs + a.inject_delay + 4}")
        procs.append((member, hosts[i], run_cmd(a.launcher, hosts[i], cmd)))
        if member != 1:
            time.sleep(0.5)
    outputs = {}
    for member, host, p in procs:
        out, _ = p.communicate()
        outputs[member] = (host, out)

    os.makedirs(a.logdir, exist_ok=True)
    for member, (host, out) in outputs.items():
        with open(os.path.join(a.logdir, f"{tag}_member{member}_{host}.log"), "w") as f:
            f.write(out)
    return summarize(size, load, per_member, outputs, a, tag)


def summarize(size, load, per_member, outputs, a, tag):
    parsed = {m: parse_member(out) for m, (h, out) in outputs.items()}
    if any(v is None for v in parsed.values()):
        bad = [m for m, v in parsed.items() if v is None]
        print(f"  ring {size} load {load:.0f}: no stats from member(s) {bad}; see {a.logdir}/{tag}_*.log")
        return None
    ms = list(parsed.values())
    total_acks = sum(m["_acks_total"] for m in ms)
    return {
        "ring_size": size,
        "offered_total": round(load),
        "offered_per_member": round(per_member),
        "achieved_total": round(sum(m["throughput"] for m in ms)),
        "avg_latency_ns": round(sum(m["avg_ns"] * m["_acks_total"] for m in ms) / max(total_acks, 1e-12)),
        "mean_p50_ns": round(statistics.mean(m["p50_ns"] for m in ms)),
        "mean_p99_ns": round(statistics.mean(m["p99_ns"] for m in ms)),
        "rotation_us": round(statistics.mean(m["rotation_us"] for m in ms), 3),
        "max_pending": int(max(m["max_pending"] for m in ms)),
        "max_waiting": int(max(m["max_waiting"] for m in ms)),
        "drops": sum(m["drops"] for m in ms),
        "drops_incl_shutdown": sum(m["drops_incl_shutdown"] for m in ms),
        "token_lost": any(m["token_lost"] for m in ms),
        "steady_windows": min(m["windows"] for m in ms),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--nodes", required=True, help="comma-separated ssh hosts, ring order; first injects")
    ap.add_argument("--macs", default="", help="comma-separated experiment MACs, same order as --nodes")
    ap.add_argument("--sizes", default="1,2,3", help="ring sizes to test")
    ap.add_argument("--loads", default="1e5,1e6,2e6,5e6,1e7,2e7", help="total offered appends/s")
    ap.add_argument("--duration", type=float, default=10, help="measured seconds per point (T)")
    ap.add_argument("--warmup", type=float, default=2, help="seconds excluded from stats")
    ap.add_argument("--inject-delay", type=float, default=3, help="member 1 waits this long before injecting")
    ap.add_argument("--rwseq", default="/local/pringles/code/dpdk/rw_seq/rw_seq", help="rw_seq path on the nodes")
    ap.add_argument("--eal", default="-l 9 -a 0000:c3:00.0", help="EAL arguments for every member")
    ap.add_argument("--out", default="ring_sweep.csv", help="CSV file (appended to)")
    ap.add_argument("--logdir", default="ring_sweep_logs", help="raw output of every run")
    ap.add_argument("--from-logs", action="store_true",
                    help="don't run anything: recompute rows from the logs already in --logdir")
    ap.add_argument("--launcher", default="ssh", choices=["ssh", "local"],
                    help="'local' runs everything on this machine (testing only)")
    a = ap.parse_args()

    a.nodes = a.nodes.split(",")
    a.macs = a.macs.split(",") if a.macs else []
    sizes = [int(s) for s in a.sizes.split(",")]
    loads = [float(x) for x in a.loads.split(",")]
    if max(sizes) > len(a.nodes):
        raise SystemExit(f"ring size {max(sizes)} needs {max(sizes)} nodes; got {len(a.nodes)}")
    if max(sizes) > 1 and len(a.macs) < max(sizes):
        raise SystemExit("--macs must list one experiment MAC per node used")

    fields = ["ring_size", "offered_total", "offered_per_member", "achieved_total", "avg_latency_ns",
              "mean_p50_ns", "mean_p99_ns", "rotation_us", "max_pending", "max_waiting", "drops",
              "drops_incl_shutdown", "token_lost", "steady_windows"]
    new_file = not os.path.exists(a.out)
    with open(a.out, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if new_file:
            w.writeheader()
        print(f"{'ring':>4} {'offered':>12} {'achieved':>12} {'avg_lat_ns':>10} {'p99_ns':>8} "
              f"{'rot_us':>7} {'pend':>6} {'wait':>6} {'drops':>6}")
        for size in sizes:
            for load in loads:
                r = run_point(a, size, load)
                if r is None:
                    continue
                w.writerow(r)
                f.flush()
                flag = "  TOKEN LOST - rerun" if r["token_lost"] else ""
                print(f"{size:>4} {r['offered_total']:>12} {r['achieved_total']:>12} "
                      f"{r['avg_latency_ns']:>10} {r['mean_p99_ns']:>8} {r['rotation_us']:>7} "
                      f"{r['max_pending']:>6} {r['max_waiting']:>6} {r['drops']:>6}{flag}", flush=True)


if __name__ == "__main__":
    main()
