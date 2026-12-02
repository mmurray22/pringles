#!/usr/bin/env python3
"""
cluster_orchestration.py -- end-to-end runs on ONE Tofino + storage/client HOSTS (CloudLab: 1 Tofino, 2 c6525).

Built on orchestration.py (must sit in the same folder): the switch side is EXACTLY what orchestration.py does
(same YAML, same run_switchd.sh / run_p4_tests.sh launch, same JSON/log collection, same file names), and this
script adds the hosts around it:

  per sweep   prepare hosts: MTU, VIP alias on storage hosts, static ARP, socket buffer sysctls   (idempotent)
  per run     1. switch bring-up                 (orchestration.py initialize_environment)
              2. storage processes start         (one per [[cluster.storage]] entry; own UDP port = replica id)
              3. wait until the switch is ready  (client_start_delay_s, or ready_marker in the control-plane log)
              4. clients start, run client_duration_s, write their Stats JSON (measure.cpp)
              5. storage exits by itself (its experiment_duration covers the client window)
              6. nstat / ethtool snapshots before and after, on every host
              7. collect: switch JSON + logs (as orchestration.py), host JSON + logs + snapshots (one tar per host)
              8. parse -> <run dir>/run_summary.json  (+ sanity flags: drops, bad canaries, unsent acks, csum errors...)
              9. teardown (hosts, then switch)

    python3 cluster_orchestration.py                         # uses cluster_config.toml
    python3 cluster_orchestration.py --config other.toml
    python3 cluster_orchestration.py --hosts-only             # just prepare the hosts and print their state
    python3 cluster_orchestration.py --parse-only <dir>       # re-parse already collected runs (writes run_summary.json again)
    python3 cluster_orchestration.py --dry-run                # print the run matrix and the generated host YAMLs, touch nothing

Then:  python3 make_cluster_dashboard.py <results dir>      (host-side results)
       python3 make_dashboard.py <results dir>              (switch-side telemetry, unchanged)
"""
import argparse
import copy
import glob
import itertools
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tarfile
import time
from dataclasses import dataclass, replace
from typing import List, Optional

import yaml

try:
    import tomllib
except ImportError:
    import tomli as tomllib

# ADDED Dec 1: orchestration.py / make_dashboard.py live in ../pktgen_tests (sibling of this script's folder).
# Override with the PRINGLES_PKTGEN_TESTS environment variable if that folder moves.
_PKTGEN_TESTS = os.environ.get("PRINGLES_PKTGEN_TESTS",
                               os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "pktgen_tests"))
sys.path.insert(0, os.path.abspath(_PKTGEN_TESTS))
import orchestration as orch
from orchestration import (ExperimentConfig, SwitchNode, RemoteBenchmarkOrchestrator, NodeLoggerAdapter,
                           QuotedStringDumper, logger)

log = NodeLoggerAdapter(logger, {"node": "CLUSTER-COORD"})

# nstat counters worth looking at (deltas over the run)
NSTAT_KEYS = ["IpInReceives", "IpInDiscards", "IpInHdrErrors", "IpInAddrErrors", "IpReasmFails", "IpOutRequests",
              "UdpInDatagrams", "UdpOutDatagrams", "UdpInErrors", "UdpRcvbufErrors", "UdpSndbufErrors",
              "UdpInCsumErrors", "UdpNoPorts"]
NSTAT_BAD = ["IpInDiscards", "IpInHdrErrors", "IpInAddrErrors", "IpReasmFails", "UdpInErrors", "UdpRcvbufErrors",
             "UdpSndbufErrors", "UdpInCsumErrors", "UdpNoPorts"]
ETHTOOL_BAD_RE = re.compile(r"(drop|discard|miss|err|out_of_buffer|no_buf|nombuf)", re.I)

# storage / client log lines (pringles_storage.cpp, measure.cpp)
RE_APPEND_CNT = re.compile(r"Storage server counter:\s*(\d+)")
RE_APPEND_BAD = re.compile(r"Storage bad pkts:\s*(\d+),\s*unsent acks:\s*(\d+)")
RE_READ_CNT = re.compile(r"Read server counter:\s*(\d+)")
RE_READ_BAD = re.compile(r"Read bad pkts:\s*(\d+),\s*unsent resps:\s*(\d+),\s*misses:\s*(\d+),\s*truncated:\s*(\d+)")
RE_CRASH = re.compile(r"(Segmentation fault|core dumped|terminate called|Aborted|double free|std::bad_alloc)")


# =====================================================================================================================
# 1. CONFIG
# =====================================================================================================================
@dataclass
class HostNode:
    name: str
    mgmt_ip: str
    username: str
    data_iface: str
    data_ip: str
    data_mac: str
    ssh_key_path: Optional[str] = None
    switch_id: str = ""          # only so orchestration.py helpers that log node.switch_id keep working


def load_config(path):
    with open(path, "rb") as f:
        raw = tomllib.load(f)
    cluster = raw.pop("cluster", None)
    if cluster is None:
        sys.exit("%s has no [cluster] section (see cluster_config.toml)" % path)
    config = ExperimentConfig(**raw)
    c = cluster
    c.setdefault("remote_run_dir", "/tmp/pringles_run")
    c.setdefault("use_sudo", True)
    c.setdefault("client_counts", [1])
    c.setdefault("client_threads", 1)
    c.setdefault("client_duration_s", 10)
    c.setdefault("client_start_delay_s", config.wait_time + 5)
    c.setdefault("storage_extra_s", 8)
    c.setdefault("client_grace_s", 20)
    c.setdefault("ready_marker", "")
    c.setdefault("ready_timeout_s", 120)
    c.setdefault("switch_yaml_extra", {})
    c.setdefault("storage_cmd", "{bin} {config} {stor_id}")
    c.setdefault("client_cmd", "{bin} {config}")
    hosts = {}
    for name, h in c["hosts"].items():
        hosts[name] = HostNode(name=name, mgmt_ip=h["mgmt_ip"], username=h["username"], data_iface=h["data_iface"],
                               data_ip=h["data_ip"], data_mac=h["data_mac"], ssh_key_path=h.get("ssh_key_path"),
                               switch_id=name)
    # Topologies: who runs storage and who runs clients. Old configs (storage/clients directly under [cluster]) = one
    # topology called "default". A topology with no clients is a PKTGEN run: the switch packet generator is the client.
    topos = c.get("topology") or {"default": {"storage": c.get("storage", []), "clients": c.get("clients", [])}}
    c["topology"] = topos
    c.setdefault("topologies", list(topos))
    for tname in c["topologies"]:
        if tname not in topos:
            sys.exit("topologies lists %r but there is no [cluster.topology.%s]" % (tname, tname))
        t = topos[tname]
        t.setdefault("storage", [])
        t.setdefault("clients", [])
        t.setdefault("replicas", len(t["storage"]))
        if not t["storage"]:
            sys.exit("topology %s has no storage processes" % tname)
        for s in t["storage"]:
            if s["host"] not in hosts:
                sys.exit("topology %s, storage entry %s: unknown host %r" % (tname, s, s["host"]))
        for cl in t["clients"]:
            if cl["host"] not in hosts:
                sys.exit("topology %s, client entry %s: unknown host %r" % (tname, cl, cl["host"]))
        both = {s["host"] for s in t["storage"]} & {cl["host"] for cl in t["clients"]}
        if both:
            sys.exit("topology %s: host(s) %s run both clients and storage: the VIP would be local there and client "
                     "traffic would never reach the switch." % (tname, sorted(both)))
        if not t["clients"] and not t.get("pktgen_src_ip"):
            sys.exit("topology %s has no clients (= pktgen run) but no pktgen_src_ip: storage replies go to the pktgen "
                     "packets' source IP, which needs a static ARP entry on every storage host" % tname)
    return config, c, hosts


def topology_view(c, tname):
    """The [cluster] dict as one run sees it: storage/clients/replicas (and any other key) of topology tname on top."""
    t = c["topology"][tname]
    view = dict(c)
    for k, v in t.items():
        if k == "switch_yaml_extra":
            view[k] = dict(c.get("switch_yaml_extra") or {}, **v)
        elif k == "switch_pipe_extra":                             # ADDED Dec 1: merge per pipe
            base = copy.deepcopy(c.get("switch_pipe_extra") or {})
            for pid, kv in v.items():
                base.setdefault(str(pid), {}).update(kv)
            view[k] = base
        else:
            view[k] = v
    view["topology_name"] = tname
    view["pktgen_mode"] = not t["clients"]
    return view


def fill_template(obj, ctx):
    """Recursively format every string with ctx; strings that become plain integers are written as integers."""
    if isinstance(obj, dict):
        return {k: fill_template(v, ctx) for k, v in obj.items()}
    if isinstance(obj, list):
        return [fill_template(v, ctx) for v in obj]
    if isinstance(obj, str):
        s = obj.format(**ctx)
        return int(s) if re.fullmatch(r"-?\d+", s) and obj != s else s
    return obj


# =====================================================================================================================
# 2. ORCHESTRATOR (switch side inherited from orchestration.py)
# =====================================================================================================================
class ClusterOrchestrator(RemoteBenchmarkOrchestrator):
    def __init__(self, config, nodes, nsperpkt, recirc, lower_bound, run_dir, cluster, hosts, n_clients, run_name):
        super().__init__(config, nodes, nsperpkt, recirc, lower_bound, run_dir)
        self.c = cluster
        self.hosts = hosts
        self.n_clients = n_clients
        self.run_name = run_name
        self.remote_dir = "%s/%s" % (cluster["remote_run_dir"].rstrip("/"), run_name)
        self.pids = {}                 # (host, label) -> pid
        self.after_taken = False       # ADDED Dec 1: nstat/ethtool "after" snapshot already taken
        self.t0 = None
        if cluster.get("pktgen_mode"):                       # no host clients: storage covers the whole switch run
            self.storage_duration = config.wait_time + config.duration + cluster["storage_extra_s"]
        else:
            self.storage_duration = cluster["client_start_delay_s"] + cluster["client_duration_s"] + cluster["storage_extra_s"]
        os.makedirs(os.path.join(run_dir, "hosts"), exist_ok=True)

    # ---------------- ssh helpers for hosts ----------------
    def hlog(self, host):
        return NodeLoggerAdapter(logger, {"node": "Host-%s" % host.name})

    def host_cmd(self, host, cmd, check=True, timeout=60, quiet=False):
        full = self._build_ssh_base(host) + [cmd]
        if not quiet:
            self.hlog(host).info("$ %s" % cmd)
        for attempt in range(5):
            try:
                return subprocess.run(full, capture_output=True, text=True, check=check, timeout=timeout)
            except subprocess.CalledProcessError as e:
                if any(m in (e.stderr or "") for m in ("MaxStartups", "kex_exchange_identification", "Connection closed by UNKNOWN")):
                    time.sleep(2)
                    continue
                self.hlog(host).error("command failed (%d): %s\n%s" % (e.returncode, cmd, (e.stderr or "").strip()))
                raise
        raise RuntimeError("ssh to %s kept failing" % host.name)

    def sudo(self, cmd):
        return ("sudo -n " + cmd) if self.c["use_sudo"] else cmd

    # ---------------- switch YAML hook ----------------
    def run_scp(self, node, file_to_copy, dest_path, to_local):
        """Same as orchestration.py, but merges [cluster.switch_yaml_extra] into the switch YAML before it is copied
        (storage ports, replica RIDs, client ports, VIP... whatever test.py / tables.py read)."""
        extra = self.c.get("switch_yaml_extra") or {}
        pipe_extra = self.c.get("switch_pipe_extra") or {}         # ADDED Dec 1: per-pipe keys, e.g. shards_to_ports
        if (not to_local) and (extra or pipe_extra) and re.search(r"switch_test_config_\d+\.yaml$", file_to_copy):
            with open(file_to_copy) as f:
                text = f.read()
            data = yaml.safe_load(text)
            data.update(copy.deepcopy(extra))
            for p in data.get("pipes", []):                         # ADDED Dec 1: merged into pipes[i] by pipe_id
                p.update(copy.deepcopy(pipe_extra.get(str(p.get("pipe_id")), {})))
                sp = p.get("shards_to_ports")                        # ADDED Dec 1: TOML keys are strings, but
                if isinstance(sp, dict):                             # setup_sharding uses them as the 1-bit
                    p["shards_to_ports"] = {int(k): int(v) for k, v in sp.items()}   # route_to_shard key -> ints
            with open(file_to_copy, "w") as f:
                f.write("---\n# Automatically generated by P4 Switch Benchmarking Orchestrator (+ cluster_orchestration.py extras)\n" +
                        yaml.dump(data, Dumper=QuotedStringDumper, default_flow_style=None, sort_keys=False))
        return super().run_scp(node, file_to_copy, dest_path, to_local)

    # ---------------- host processes ----------------
    def storage_ctx(self, i, s):
        h = self.hosts[s["host"]]
        return dict(stor_id=i, stor_port=s["port"], stor_threads=s.get("threads", 1), host_data_ip=h.data_ip,
                    iface=h.data_iface, vip=self.c["vip"], duration=self.storage_duration,
                    payload_size=self.config.payload_size, run_dir=self.remote_dir, name="stor%d" % i,
                    switch_ip=self.c.get("switch_data_ip", ""), switch_mac=self.c.get("switch_data_mac", ""))

    def client_ctx(self, i, cl, host):
        return dict(cli_id=i, recv_port=cl.get("recv_port_base", 7000) + 16 * i, threads=self.c["client_threads"],
                    host_data_ip=host.data_ip, iface=host.data_iface, vip=self.c["vip"],
                    stor_port=self.c["storage"][0]["port"], duration=self.c["client_duration_s"],
                    payload_size=self.config.payload_size, json_name="client%d" % i, run_dir=self.remote_dir,
                    name="cli%d" % i, switch_ip=self.c.get("switch_data_ip", ""),
                    switch_mac=self.c.get("switch_data_mac", ""))

    def client_slots(self):
        """n_clients client processes spread round-robin over [[cluster.clients]] entries."""
        entries = self.c.get("clients", [])
        return [(i, entries[i % len(entries)]) for i in range(self.n_clients)] if entries else []

    def write_host_configs(self, dry=False):
        """-> {host_name: [(label, local_yaml, remote_yaml, command), ...]}"""
        plan = {}
        stage = os.path.join(self.local_run_dir, "hosts", "_generated")
        os.makedirs(stage, exist_ok=True)
        for i, s in enumerate(self.c.get("storage", [])):
            ctx = self.storage_ctx(i, s)
            body = fill_template(self.c.get("storage_yaml", {}), ctx)
            label = "stor%d" % i
            local = os.path.join(stage, "%s.yaml" % label)
            with open(local, "w") as f:
                yaml.safe_dump(body, f, sort_keys=False, default_flow_style=None)
            remote = "%s/%s.yaml" % (self.remote_dir, label)
            cmd = self.c["storage_cmd"].format(bin=self.c["storage_bin"], config=remote, **ctx)
            plan.setdefault(s["host"], []).append((label, local, remote, cmd))
        for i, cl in self.client_slots():
            host = self.hosts[cl["host"]]
            ctx = self.client_ctx(i, cl, host)
            body = fill_template(self.c.get("client_yaml", {}), ctx)
            label = "cli%d" % i
            local = os.path.join(stage, "%s.yaml" % label)
            with open(local, "w") as f:
                yaml.safe_dump(body, f, sort_keys=False, default_flow_style=None)
            remote = "%s/%s.yaml" % (self.remote_dir, label)
            cmd = self.c["client_cmd"].format(bin=self.c["client_bin"], config=remote, **ctx)
            plan.setdefault(cl["host"], []).append((label, local, remote, cmd))
        if dry:
            for hn, items in plan.items():
                for label, local, remote, cmd in items:
                    print("---- %s on %s: %s\n%s" % (label, hn, cmd, open(local).read()))
        return plan

    def hosts_in_use(self):
        names = {s["host"] for s in self.c.get("storage", [])} | {cl["host"] for _, cl in self.client_slots()}
        return [self.hosts[n] for n in sorted(names)]

    def snapshot(self, tag):
        for h in self.hosts_in_use():
            self.host_cmd(h, "mkdir -p %s && (nstat -asz > %s/nstat_%s.txt 2>&1; ethtool -S %s > %s/ethtool_%s.txt 2>&1; true)"
                          % (self.remote_dir, self.remote_dir, tag, h.data_iface, self.remote_dir, tag), quiet=True)

    def launch(self, host, label, cmd):
        # CHANGE Dec 1: `cd X && nohup ... &` backgrounds the WHOLE `&&` list in a subshell that keeps ssh's output open, so
        # ssh waits for the program to exit (and $! is that subshell, not the program). `cd X || exit 1; nohup ... &` fixes both.
        res = self.host_cmd(host, "cd %s || exit 1; nohup %s > %s.log 2>&1 < /dev/null & echo $!" % (self.remote_dir, cmd, label))
        pid = int(res.stdout.strip().split()[-1])
        self.pids[(host.name, label)] = pid
        self.hlog(host).info("%s started, pid %d" % (label, pid))
        return pid

    def alive(self, host, pids):
        if not pids:
            return []
        res = self.host_cmd(host, "for p in %s; do kill -0 $p 2>/dev/null && echo $p; done; true" % " ".join(map(str, pids)),
                            quiet=True)
        return [int(x) for x in res.stdout.split()]

    def wait_exit(self, labels_prefix, deadline):
        """Wait until every process whose label starts with labels_prefix has exited, or deadline (epoch s)."""
        while True:
            left = []
            for h in self.hosts_in_use():
                mine = [pid for (hn, lab), pid in self.pids.items() if hn == h.name and lab.startswith(labels_prefix)]
                left += self.alive(h, mine)
            if not left:
                return True
            if time.time() > deadline:
                log.warning("%d %s process(es) still running at the deadline: %s" % (len(left), labels_prefix, left))
                return False
            time.sleep(2)

    def kill_host_processes(self, sig="TERM"):
        for h in self.hosts_in_use():
            mine = [pid for (hn, _), pid in self.pids.items() if hn == h.name]
            if mine:
                self.host_cmd(h, "kill -%s %s 2>/dev/null; true" % (sig, " ".join(map(str, mine))), check=False, quiet=True)

    # ---------------- phases ----------------
    def deploy_and_start_storage(self, plan):
        for h in self.hosts_in_use():
            self.host_cmd(h, "rm -rf %s && mkdir -p %s" % (self.remote_dir, self.remote_dir))
            for label, local, remote, _ in plan.get(h.name, []):
                self.run_scp(h, local, remote, False)
        self.snapshot("before")
        for h in self.hosts_in_use():
            for label, _, _, cmd in plan.get(h.name, []):
                if label.startswith("stor"):
                    self.launch(h, label, cmd)
        time.sleep(2)
        for h in self.hosts_in_use():
            mine = [pid for (hn, lab), pid in self.pids.items() if hn == h.name and lab.startswith("stor")]
            dead = set(mine) - set(self.alive(h, mine))
            if dead:
                raise RuntimeError("storage on %s died right after launch (pids %s): see %s/stor*.log"
                                   % (h.name, sorted(dead), self.remote_dir))

    def wait_switch_ready(self):
        marker = self.c["ready_marker"]
        if not marker:
            delay = self.c["client_start_delay_s"] - (time.time() - self.t0)
            log.info("waiting %.0f s for the switch (client_start_delay_s)" % max(0, delay))
            time.sleep(max(0, delay))
            return
        primary = next(n for n in self.nodes if n.is_primary)
        deadline = self.t0 + self.c["ready_timeout_s"]
        while time.time() < deadline:
            res = subprocess.run(self._build_ssh_base(primary) + ["grep -c -F %s /tmp/p4_controlplane.log; true" % shlex.quote(marker)],
                                 capture_output=True, text=True)
            if res.stdout.strip() not in ("", "0"):
                log.info("switch ready (found %r in the control-plane log)" % marker)
                return
            time.sleep(2)
        raise RuntimeError("switch never printed ready_marker %r within %d s" % (marker, self.c["ready_timeout_s"]))

    def start_clients(self, plan):
        for h in self.hosts_in_use():
            for label, _, _, cmd in plan.get(h.name, []):
                if label.startswith("cli"):
                    self.launch(h, label, cmd)

    def collect_host_files(self):
        for h in self.hosts_in_use():
            dest = os.path.join(self.local_run_dir, "hosts", h.name)
            os.makedirs(dest, exist_ok=True)
            tgz = "/tmp/%s_%s.tgz" % (self.run_name, h.name)
            try:
                self.host_cmd(h, "tar czf %s -C %s . 2>/dev/null; true" % (tgz, self.remote_dir))
                local_tgz = os.path.join(dest, "files.tgz")
                self.run_scp(h, tgz, local_tgz, True)
                with tarfile.open(local_tgz) as t:
                    t.extractall(dest)
                os.remove(local_tgz)
                self.host_cmd(h, "rm -f %s" % tgz, check=False, quiet=True)
            except Exception as e:
                self.hlog(h).error("could not collect host files: %s" % e)

    def collect_log_files(self):
        """ADDED Dec 1: trim the switch's data plane log before orchestration.py collects /tmp/*.log.
        bf_switchd logs a DEBUG line per BFRT operation, so a real run writes MBs of them. Keep the first 300 lines
        (startup: program load, table list, BF-RT server up) plus every NON-DEBUG line after that (warnings, errors,
        crashes). The untrimmed log stays on the switch as /tmp/p4_dataplane.log.full (not *.log, so not collected)."""
        trim = ("f=/tmp/p4_dataplane.log; [ -f $f ] && { cp $f $f.full; "
                "{ head -n 300 $f.full; echo \"... [DEBUG lines after line 300 removed; full log: $f.full on the switch] ...\"; "
                "tail -n +301 $f.full | grep -v ' DEBUG - '; } > $f; }; true")
        for node in self.nodes:
            try:
                self._execute_remote_cmd(node, trim)
            except Exception as e:
                log.warning("could not trim the data plane log on switch %s: %s" % (node.switch_id, e))
        return super().collect_log_files()

    def run(self):
        """One full run. Always collects and tears down, even after a failure."""
        plan = self.write_host_configs()
        failed = None
        try:
            self.initialize_environment()                         # switch, exactly as orchestration.py
            self.t0 = time.time()
            self.deploy_and_start_storage(plan)
            if self.client_slots():                               # pktgen mode: the switch is the client
                self.wait_switch_ready()
                self.start_clients(plan)
            client_deadline = time.time() + self.c["client_duration_s"] + self.c["client_grace_s"]
            if not self.wait_exit("cli", client_deadline):
                failed = "clients did not exit in time"
            storage_deadline = self.t0 + self.storage_duration + 20
            if not self.wait_exit("stor", storage_deadline):
                failed = (failed + "; " if failed else "") + "storage did not exit by itself (exit counters will be missing)"
            self.snapshot("after")
            self.after_taken = True                               # ADDED Dec 1
            switch_done = self.t0 + self.config.wait_time + self.config.duration + 13
            if time.time() < switch_done:
                log.info("waiting %.0f s for the switch control plane to finish and write its JSON" % (switch_done - time.time()))
                time.sleep(switch_done - time.time())
            self.collect_telemetry_data()                         # switch JSONs (orchestration.py names)
        except Exception as e:
            failed = (failed + "; " if failed else "") + "run error: %s" % e
            log.critical(failed)
        finally:
            self.kill_host_processes("TERM")
            if not self.after_taken:                              # ADDED Dec 1: failed runs still get a matching snapshot
                try:
                    self.snapshot("after")
                except Exception as e:
                    log.warning("could not take the 'after' snapshot: %s" % e)
            self.collect_host_files()
            self.collect_log_files()                              # switch logs
            self.kill_host_processes("KILL")
            self.teardown_cluster()
        return failed


# =====================================================================================================================
# 3. HOST PREPARATION (once per sweep)
# =====================================================================================================================
def prepare_hosts(o, check_only=False):
    """Make the hosts match THIS run's topology (idempotent; rerun whenever the topology changes):
    VIP on every storage host and on no other host, static ARP for every address the Tofino will not resolve."""
    c = o.c
    storage_hosts = {s["host"] for s in c.get("storage", [])}
    client_hosts = {cl["host"] for cl in c.get("clients", [])}
    log.info("preparing hosts for topology %s: storage on %s, clients on %s%s"
             % (c.get("topology_name"), sorted(storage_hosts), sorted(client_hosts) or "none",
                " (pktgen is the client, source %s)" % c.get("pktgen_src_ip") if c.get("pktgen_mode") else ""))
    for name in sorted(o.hosts):
        h = o.hosts[name]
        cmds = []
        if not check_only:
            cmds.append(o.sudo("ip link set dev %s mtu %d" % (h.data_iface, c.get("mtu", 9000))))
            for pc in (c.get("iface_prep") or []):           # ADDED Dec 1: NIC link settings (autoneg / speed / FEC) to match the Tofino port
                cmds.append(o.sudo(pc.format(iface=h.data_iface)))
            if name in storage_hosts:
                cmds.append(o.sudo("ip addr replace %s/32 dev %s" % (c["vip"], h.data_iface)))
                for other in sorted(client_hosts):                  # replies to host clients
                    oh = o.hosts[other]
                    cmds.append(o.sudo("ip neigh replace %s lladdr %s dev %s nud permanent" % (oh.data_ip, oh.data_mac, h.data_iface)))
                if c.get("pktgen_src_ip"):                          # replies to the switch packet generator
                    cmds.append(o.sudo("ip neigh replace %s lladdr %s dev %s nud permanent"
                                       % (c["pktgen_src_ip"], c.get("pktgen_src_mac", "0a:00:00:00:00:fe"), h.data_iface)))
            else:
                cmds.append(o.sudo("ip addr del %s/32 dev %s 2>/dev/null; true" % (c["vip"], h.data_iface)))
            if name in client_hosts:
                cmds.append(o.sudo("ip neigh replace %s lladdr %s dev %s nud permanent" % (c["vip"], c["vip_mac"], h.data_iface)))
            for k, v in (c.get("sysctl") or {}).items():
                cmds.append(o.sudo("sysctl -q -w %s=%s" % (k, v)))
        for cmd in cmds:
            o.host_cmd(h, cmd)
        res = o.host_cmd(h, "ip -br addr show dev %s; ip link show dev %s | grep -o 'mtu [0-9]*'; ip link show dev %s | grep -o 'link/ether [0-9a-f:]*'; "
                            "ip neigh show dev %s | grep PERMANENT; which %s %s nstat ethtool 2>&1; true"
                         % (h.data_iface, h.data_iface, h.data_iface, h.data_iface, c["storage_bin"], c["client_bin"]), quiet=True)
        o.hlog(h).info("state:\n" + res.stdout.strip())


# =====================================================================================================================
# 4. PARSING (host files of one run -> run_summary.json)
# =====================================================================================================================
def read_kv(path):
    """nstat -asz / ethtool -S output -> {name: int}"""
    out = {}
    try:
        with open(path) as f:
            for line in f:
                m = re.match(r"\s*([A-Za-z0-9_\[\]\.\-]+):?\s+(-?\d+)", line)
                if m:
                    out[m.group(1)] = int(m.group(2))
    except OSError:
        pass
    return out


def diff_kv(before, after, keys=None, pattern=None):
    names = keys if keys is not None else sorted(set(before) | set(after))
    out = {}
    for k in names:
        if pattern is not None and not pattern.search(k):
            continue
        d = after.get(k, 0) - before.get(k, 0)
        if keys is not None or d:
            out[k] = d
    return out


def pooled_percentiles(clients, ps=(50, 90, 99, 99.9)):
    """Each client JSON has 101 quantile points (lat_quantiles_us) over lat_samples samples. Pool them, weighting each
    point by samples/101, and read percentiles of the pooled distribution (exact enough for one run's summary)."""
    pts = []
    for cj in clients:
        q, n = cj.get("lat_quantiles_us") or [], cj.get("lat_samples", 0)
        if q and n:
            pts += [(v, n / len(q)) for v in q]
    if not pts:
        return {}, []
    pts.sort()
    total = sum(w for _, w in pts)
    out, cdf, acc = {}, [], 0.0
    for v, w in pts:
        acc += w
        cdf.append((v, acc / total))
    for p in ps:
        target = p / 100.0
        out["p%s" % str(p).replace(".", "")] = next(v for v, c in cdf if c >= target - 1e-12)
    step = max(1, len(cdf) // 200)                     # thin the CDF for the dashboard
    return out, cdf[::step] + [cdf[-1]]


def parse_run(run_dir, meta=None):
    hosts_dir = os.path.join(run_dir, "hosts")
    meta = meta or {}
    flags = []
    clients, storage = [], []
    for host_dir in sorted(glob.glob(os.path.join(hosts_dir, "*"))):
        host = os.path.basename(host_dir)
        if host.startswith("_") or not os.path.isdir(host_dir):
            continue
        for jp in sorted(glob.glob(os.path.join(host_dir, "*.json"))):
            try:
                with open(jp) as f:
                    d = json.load(f)
                d["_file"] = os.path.relpath(jp, run_dir)
                d["_host"] = host
                clients.append(d)
            except (OSError, ValueError) as e:
                flags.append("unreadable client JSON %s (%s)" % (os.path.basename(jp), e))
        for lp in sorted(glob.glob(os.path.join(host_dir, "*.log"))):
            label = os.path.basename(lp)[:-4]
            with open(lp, errors="replace") as f:
                text = f.read()
            crash = RE_CRASH.findall(text)
            if crash:
                flags.append("%s on %s: %s" % (label, host, crash[0]))
            if label.startswith("stor"):
                appends = [int(x) for x in RE_APPEND_CNT.findall(text)]
                bad = [(int(a), int(b)) for a, b in RE_APPEND_BAD.findall(text)]
                reads = [int(x) for x in RE_READ_CNT.findall(text)]
                rbad = [tuple(int(v) for v in t) for t in RE_READ_BAD.findall(text)]
                s = {"label": label, "host": host, "append_per_thread": appends, "appends": sum(appends),
                     "bad_pkts": sum(b for b, _ in bad), "unsent_acks": sum(u for _, u in bad),
                     "reads": sum(reads), "read_bad": sum(t[0] for t in rbad), "unsent_resps": sum(t[1] for t in rbad),
                     "read_misses": sum(t[2] for t in rbad), "truncated": sum(t[3] for t in rbad),
                     "exit_counters_found": bool(appends or reads)}
                storage.append(s)
                if not s["exit_counters_found"]:
                    flags.append("%s on %s: no exit counters in its log (killed, or crashed?)" % (label, host))
                for k in ("bad_pkts", "unsent_acks", "read_bad", "unsent_resps", "truncated"):
                    if s[k]:
                        flags.append("%s on %s: %s = %d" % (label, host, k, s[k]))
                if len(appends) > 1 and sum(appends) > 0:
                    mean = sum(appends) / len(appends)
                    if max(appends) > 1.5 * mean:
                        flags.append("%s on %s: append threads unbalanced %s (SO_REUSEPORT hashing? use more client ports)"
                                     % (label, host, appends))
    host_counters = {}
    for host_dir in sorted(glob.glob(os.path.join(hosts_dir, "*"))):
        host = os.path.basename(host_dir)
        if host.startswith("_") or not os.path.isdir(host_dir):
            continue
        have = all(os.path.exists(os.path.join(host_dir, f)) for f in ("nstat_before.txt", "nstat_after.txt"))   # ADDED Dec 1
        if not have:                                              # ADDED Dec 1: no pair -> no deltas (was: negative garbage)
            host_counters[host] = {"nstat": {}, "ethtool_drops": {}, "missing_snapshot": True}
            flags.append("%s: nstat/ethtool snapshots incomplete, no counter deltas" % host)
            continue
        ns = diff_kv(read_kv(os.path.join(host_dir, "nstat_before.txt")), read_kv(os.path.join(host_dir, "nstat_after.txt")), keys=NSTAT_KEYS)
        et = diff_kv(read_kv(os.path.join(host_dir, "ethtool_before.txt")), read_kv(os.path.join(host_dir, "ethtool_after.txt")),
                     pattern=ETHTOOL_BAD_RE)
        host_counters[host] = {"nstat": ns, "ethtool_drops": et}
        for k in NSTAT_BAD:
            if ns.get(k, 0) > 0:
                flags.append("%s: %s +%d" % (host, k, ns[k]))
        for k, v in et.items():
            if v > 0:
                flags.append("%s: ethtool %s +%d" % (host, k, v))

    expected = meta.get("expected_client_jsons")
    if expected is not None and len(clients) != expected:
        flags.append("client JSONs: found %d, expected %d" % (len(clients), expected))
    total_ops = sum(int(cj.get("num_ops", 0)) for cj in clients)
    thr = sum(float(cj.get("throughput", 0)) for cj in clients)
    pooled, cdf = pooled_percentiles(clients)
    samples = sum(int(cj.get("lat_samples", 0)) for cj in clients)
    avg_us = (sum(float(cj.get("avg_latency", 0)) * 1000 * int(cj.get("lat_samples", 0)) for cj in clients) / samples) if samples else 0.0
    stor_appends = sum(s["appends"] for s in storage)
    replicas = meta.get("replicas") or len(storage) or 1
    ratio = (stor_appends / total_ops) if total_ops else 0.0
    pktgen = meta.get("mode") == "pktgen"
    if not pktgen and total_ops == 0:
        flags.append("zero client operations")
    elif not pktgen and storage and all(s["exit_counters_found"] for s in storage) and ratio < replicas * 0.99:
        flags.append("storage appends / client ops = %.3f < %d replicas: some replicas missed appends" % (ratio, replicas))
    counted = [s for s in storage if s["exit_counters_found"]]
    if len(counted) > 1 and len(counted) == len(storage):         # every replica gets every multicast copy
        lo, hi = min(s["appends"] for s in counted), max(s["appends"] for s in counted)
        if hi and (hi - lo) > 0.01 * hi:
            flags.append("replicas stored different numbers of appends (%s): drops on the way to the smaller one"
                         % ", ".join("%s@%s %d" % (s["label"], s["host"], s["appends"]) for s in counted))
    summary = dict(meta, schema="cluster_run_v1", run_dir=os.path.abspath(run_dir), flags=flags,
                   throughput_ops=thr, total_ops=total_ops, lat_samples=samples, avg_latency_us=avg_us,
                   p50_us=pooled.get("p50", 0.0), p90_us=pooled.get("p90", 0.0), p99_us=pooled.get("p99", 0.0),
                   p999_us=pooled.get("p999", 0.0), cdf=cdf,
                   storage_appends=stor_appends, storage_over_client_ops=ratio, storage=storage,
                   client_files=[{k: cj.get(k) for k in ("_file", "_host", "thread_id", "client_ip", "throughput", "num_ops",
                                                    "avg_latency", "p50_latency_us", "p99_latency_us", "p999_latency_us",
                                                    "lat_samples", "lat_quantiles_us")} for cj in clients],
                   host_counters=host_counters,
                   switch_json_files=sorted(os.path.basename(p) for p in glob.glob(os.path.join(run_dir, "ringsize_*.json"))))
    with open(os.path.join(run_dir, "run_summary.json"), "w") as f:
        json.dump(summary, f, indent=1)
    return summary


def print_summary(s):
    log.info("RUN %s: %.0f ops/s, avg %.1f us, p50 %.1f us, p99 %.1f us, p999 %.1f us, storage/client = %.2f"
             % (s.get("run_name", "?"), s["throughput_ops"], s["avg_latency_us"], s["p50_us"], s["p99_us"], s["p999_us"],
                s["storage_over_client_ops"]))
    if s["flags"]:
        for fl in s["flags"]:
            log.warning("  FLAG: %s" % fl)
    else:
        log.info("  no sanity flags")


# =====================================================================================================================
# 5. MAIN
# =====================================================================================================================
def as_list(v, default):
    if v is None:
        return default
    return v if isinstance(v, list) else [v]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default="cluster_config.toml")
    ap.add_argument("--hosts-only", action="store_true", help="prepare the hosts, print their state, exit")
    ap.add_argument("--check-hosts", action="store_true", help="print host state only (change nothing)")
    ap.add_argument("--parse-only", metavar="DIR", help="re-parse every run under DIR (no ssh)")
    ap.add_argument("--dry-run", action="store_true", help="print the run matrix and the generated host YAMLs")
    ap.add_argument("--skip-host-prep", action="store_true")
    ap.add_argument("--topology", help="run only this topology (overrides [cluster].topologies)")
    args = ap.parse_args()

    if args.parse_only:
        n = 0
        for meta_path in sorted(glob.glob(os.path.join(args.parse_only, "**", "run_meta.json"), recursive=True)):
            with open(meta_path) as f:
                meta = json.load(f)
            print_summary(parse_run(os.path.dirname(meta_path), meta))
            n += 1
        log.info("re-parsed %d run(s)" % n)
        return

    config, c, hosts = load_config(args.config)
    nsperpkt_list = as_list(config.nsperpkt, [1000000000])
    payload_list = as_list(config.payload_size, [100])
    num_repeats = max(1, int(config.num_repeats))
    switch_inventory = c["switches"]

    run_timestamp = time.strftime("%Y%m%d_%H%M%S")
    base_dir = os.path.join(c.get("local_results_dir", config.local_results_dir), "cluster_" + run_timestamp)
    os.makedirs(base_dir, exist_ok=True)
    with open(os.path.join(base_dir, "cluster_config_used.toml"), "w") as f:
        f.write(open(args.config).read())

    if args.topology:
        if args.topology not in c["topology"]:
            sys.exit("no [cluster.topology.%s] in %s" % (args.topology, args.config))
        c["topologies"] = [args.topology]
    matrix = []
    for tname in c["topologies"]:
        cview = topology_view(c, tname)
        counts = [0] if cview["pktgen_mode"] else cview["client_counts"]   # pktgen runs sweep nsperpkt instead
        ns_list = as_list(cview.get("nsperpkt"), nsperpkt_list)            # ADDED Dec 1: per-topology nsperpkt override
        for idx, ring_size in enumerate(config.ring_sizes_to_test):
            for lb, rc, ns, pay, ncli, rep in itertools.product(config.ns_lower_bound_time, config.total_recirc_ports,
                                                                 ns_list, payload_list, counts,
                                                                 range(1, num_repeats + 1)):
                matrix.append(dict(topo=tname, idx=idx, ring_size=ring_size, lower_bound=lb, recirc=rc, nsperpkt=ns,
                                   payload=pay, clients=ncli, repeat=rep))
    log.info("%d run(s) planned -> %s" % (len(matrix), base_dir))

    active = {"o": None}

    def on_signal(sig, frame):
        log.warning("interrupted: collecting, killing host processes, tearing the switch down...")
        o = active["o"]
        if o is not None:
            try:
                o.kill_host_processes("TERM")
                o.collect_host_files()
                o.collect_log_files()
                o.kill_host_processes("KILL")
                o.teardown_cluster()
            except Exception as e:
                log.error("cleanup error: %s" % e)
        sys.exit(128 + sig)
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    prepared_for = None
    summaries = []
    for m in matrix:
        cview = topology_view(c, m["topo"])
        ring_topo = config.active_switches_to_test[m["idx"]]
        cfg = replace(config, ring_topo=ring_topo, payload_size=m["payload"],
                      acks_required=cview.get("acks_required", config.acks_required),
                      do_pktgen_test=cview.get("do_pktgen_test", config.do_pktgen_test))   # ADDED Dec 1: per topology
        n_phys = max(1, -(-m["ring_size"] // 2))
        nodes = [SwitchNode(switch_id=s["switch_id"], mgmt_ip=s["mgmt_ip"], username=s["username"],
                            ssh_key_path=s.get("ssh_key_path"), is_primary=(s["switch_id"] == cfg.primary_physical_switch_id))
                 for s in switch_inventory if s["switch_id"] < n_phys]
        if not nodes:
            log.critical("no switch in [cluster].switches for ring size %d" % m["ring_size"])
            continue
        if not any(n.is_primary for n in nodes):
            nodes[0].is_primary = True
        # CHANGE Dec 1: one flat folder per run; the name keeps payload_<P> / repeat_<N> for make_dashboard.py
        run_name = "%s_ring%d_payload_%d_cli%d_ns%d_repeat_%d" % (m["topo"], m["ring_size"], m["payload"], m["clients"], m["nsperpkt"], m["repeat"])
        run_dir = os.path.join(base_dir, run_name)
        os.makedirs(run_dir, exist_ok=True)
        o = ClusterOrchestrator(cfg, nodes, m["nsperpkt"], m["recirc"], m["lower_bound"], run_dir, cview, hosts, m["clients"], run_name)
        meta = dict(run_name=run_name, topology=m["topo"], mode="pktgen" if cview["pktgen_mode"] else "client",
                    ring_size=m["ring_size"], payload=m["payload"], clients=m["clients"],
                    client_threads=cview["client_threads"], nsperpkt=m["nsperpkt"], repeat=m["repeat"],
                    replicas=cview["replicas"], ack_threshold=cfg.acks_required, exp_type=cfg.exp_type,
                    storage_processes=len(cview["storage"]),
                    storage_hosts=sorted({s["host"] for s in cview["storage"]}),
                    client_duration_s=0 if cview["pktgen_mode"] else cview["client_duration_s"],
                    expected_client_jsons=m["clients"] * cview["client_threads"], started=time.strftime("%Y-%m-%d %H:%M:%S"))
        with open(os.path.join(run_dir, "run_meta.json"), "w") as f:
            json.dump(meta, f, indent=1)

        if args.dry_run:
            log.info("DRY RUN %s -> %s" % (run_name, run_dir))
            if prepared_for != m["topo"]:
                o.write_host_configs(dry=True)
                prepared_for = m["topo"]
            continue
        if prepared_for != m["topo"] and not args.skip_host_prep:   # VIP placement depends on the topology
            prepare_hosts(o, check_only=args.check_hosts)
            prepared_for = m["topo"]
            if args.hosts_only or args.check_hosts:
                return
        if (not cview["pktgen_mode"]) and c["client_start_delay_s"] + c["client_duration_s"] > cfg.wait_time + cfg.duration:
            log.warning("client window (%d + %d s) ends after the switch run (wait_time %d + duration %d s): "
                        "late appends will not be sequenced" % (c["client_start_delay_s"], c["client_duration_s"],
                                                                 cfg.wait_time, cfg.duration))
        log.info("=" * 90)
        log.info(" RUN %s  (ring members %s)" % (run_name, ring_topo))
        log.info("=" * 90)
        active["o"] = o
        failed = o.run()
        active["o"] = None
        meta["failed"] = failed
        with open(os.path.join(run_dir, "run_meta.json"), "w") as f:
            json.dump(meta, f, indent=1)
        s = parse_run(run_dir, meta)
        if failed:
            s["flags"].insert(0, "RUN: " + failed)
            with open(os.path.join(run_dir, "run_summary.json"), "w") as f:
                json.dump(s, f, indent=1)
        print_summary(s)
        summaries.append(s)

    if summaries:
        log.info("done: %d run(s), %d with flags. Dashboard: python3 make_cluster_dashboard.py %s"
                 % (len(summaries), sum(1 for s in summaries if s["flags"]), base_dir))


if __name__ == "__main__":
    main()
