#!/usr/bin/env python3
"""
Distributed P4 Switch Benchmarking Orchestrator (Remote Laptop Edition)
Author: Expert Systems & Network Engineer
Description: Securely orchestrates P4 switch benchmarks from a local machine
             via an intermediate Jumpbox, with automated telemetry extraction.
             Dynamically generates and provisions per-switch YAML runtime configs.
             Supports nested matrix parameters sweeps for sequential executions.
             Proactively purges stale switch JSON states before each run iteration.

NOTE (pipeline-as-switch refactor, v2):
    A "ring member" is a (switch_id, pipe_id) pair -- ring_topo lists these pairs
    in ring order. HOWEVER, there is still only ONE physical control-plane
    process (run_p4_tests.sh / test.py) and ONE data-plane driver
    (run_switchd.sh) per physical switch, exactly as before. A physical switch
    with both of its pipes acting as ring members gets ONE generated YAML file
    containing a `pipes:` section with one sub-config per active pipe; the
    single control-plane process reads that one file and configures both
    pipes itself, sequentially, within the same run.

    - Hops between two ring members on the SAME switch (its two pipes) never
      leave the chip: they are delivered by addressing a devport that
      physically lives in the target pipe, configured in near-end MAC
      loopback.
    - Hops between ring members on DIFFERENT switches are unchanged: a real
      cable between two real front-panel ports.
"""

import os
import sys
import time
import json
import logging
import argparse
import signal
import subprocess
import shlex  # ADDED Dec 1: quote switch commands for the sudo wrapper
import yaml
import math
import itertools  #TODO Nov 24th
from dataclasses import dataclass, asdict, replace
from typing import List, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
try:
    import tomllib  # Python 3.11+ built-in
except ImportError:
    import tomli as tomllib
import colorama

# Initialize colorama for cross-platform ANSI support
colorama.init(autoreset=True)


class QuotedStringDumper(yaml.SafeDumper):
    """Forces every string VALUE to be emitted double-quoted, matching the
    original hand-written YAML's convention. Dict keys are left bare/unquoted.
    Ints, floats, bools, and lists are left in their native representation."""

    def ignore_aliases(self, data):
        # Never use YAML anchors/aliases (&id001 / *id001), even when two
        # fields happen to reference the same underlying Python list object
        # (e.g. ports_to_ring_members shared across a switch's pipes). Always
        # write the full value out plainly instead.
        return True


def _quoted_str_representer(dumper, data):
    return dumper.represent_scalar('tag:yaml.org,2002:str', data, style='"')


def _bare_str_representer(dumper, data):
    return dumper.represent_scalar('tag:yaml.org,2002:str', data, style=None)


def _represent_mapping_bare_keys(dumper, tag, mapping, flow_style=None):
    """Copy of yaml.Representer.represent_mapping, except dict KEYS that are
    strings always go through the bare (unquoted) representer, regardless of
    the representer registered for str values."""
    value = []
    node = yaml.MappingNode(tag, value, flow_style=flow_style)
    if dumper.alias_key is not None:
        dumper.represented_objects[dumper.alias_key] = node
    best_style = True
    if hasattr(mapping, 'items'):
        mapping = list(mapping.items())
    for item_key, item_value in mapping:
        node_key = _bare_str_representer(dumper, item_key) if isinstance(item_key, str) else dumper.represent_data(item_key)
        node_value = dumper.represent_data(item_value)
        if not (isinstance(node_key, yaml.ScalarNode) and not node_key.style):
            best_style = False
        if not (isinstance(node_value, yaml.ScalarNode) and not node_value.style):
            best_style = False
        value.append((node_key, node_value))
    if flow_style is None:
        if dumper.default_flow_style is not None:
            node.flow_style = dumper.default_flow_style
        else:
            node.flow_style = best_style
    return node


QuotedStringDumper.add_representer(str, _quoted_str_representer)
QuotedStringDumper.represent_mapping = _represent_mapping_bare_keys

class ColoredFormatter(logging.Formatter):
    """Custom formatter to inject ANSI colors into specific log levels."""
    COLORS = {
        'INFO': colorama.Fore.GREEN + '[INFO]' + colorama.Style.RESET_ALL,
        'WARNING': colorama.Fore.YELLOW + '[WARN]' + colorama.Style.RESET_ALL,
        'ERROR': colorama.Fore.RED + '[ERROR]' + colorama.Style.RESET_ALL,
        'CRITICAL': colorama.Back.RED + colorama.Fore.WHITE + '[CRITICAL]' + colorama.Style.RESET_ALL
    }

    def format(self, record):
        levelname = record.levelname
        status_tag = self.COLORS.get(levelname, f"[{levelname}]")
        log_fmt = f"%(asctime)s {status_tag} [%(node)s] %(message)s"
        formatter = logging.Formatter(log_fmt)
        return formatter.format(record)

logger = logging.getLogger("P4RemoteOrchestrator")
handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(ColoredFormatter())
logger.addHandler(handler)
logger.setLevel(logging.INFO)

class NodeLoggerAdapter(logging.LoggerAdapter):
    def process(self, msg, kwargs):
        kwargs['extra'] = {'node': self.extra.get('node', 'LAPTOP-COORD')}
        return msg, kwargs

log = NodeLoggerAdapter(logger, {})

# --- Data Structures ---

@dataclass
class ExperimentConfig:
    # Each entry is [switch_id, pipe_id], IN RING ORDER (matches the topology diagram).
    # Used only to compute each pipe's next-hop port -- NOT used to decide how many
    # physical processes/nodes to launch (that's still one per physical switch).
    ring_topo: List[int]
    full_ring_topo: List[List[int]]
    ring_sizes_to_test: Optional[List[int]]
    active_switches_to_test: List[List[int]]
    # Indexed as [switch_id][target_switch_id] -> devport on switch_id with a cable
    # running to target_switch_id. When target_switch_id == switch_id, this is an
    # unused sentinel (0) -- that case is handled by ports_to_pipelines_per_switch
    # instead, since the port to use then depends on WHICH PIPE you're reaching,
    # not on the switch as a whole.
    ports_to_ring_members: List[List[int]]
    # Indexed as [switch_id][pipe_id] -> the devport that pipe_id uses to receive
    # traffic sent to it from WITHIN this same switch (i.e. the intra-chip relay
    # port for that pipe). Used for the same-switch hop case in ring routing.
    ports_to_pipelines_per_switch: List[List[int]]
    recirc_ports: List[List[List[int]]]
    wait_ports: List[List[List[int]]]
    switch_ports: List[List[List[int]]]
    total_recirc_ports: List[int]  # Converted from int to List[int]
    duration: int = 30
    # How long (in whatever units test.py's pktgen-start logic expects, e.g. seconds)
    # every NON-primary switch should wait before beginning packet generation, to
    # give it time to be fully up before the primary switch sends the control packet.
    # The primary switch itself always gets wait_time=0 in its generated YAML.
    wait_time: int = 5
    ns_lower_bound_time: int = 5000 # 5 microseconds
    ns_upper_bound_time: int = 10000 # 10 microseconds
    time_interval_ms: int = 1000
    jumpbox: Optional[str] = None
    primary_physical_switch_id: int = 0
    primary_logical_switch_id: int = 2
    primary_pipe_id: int = 1
    view_change_switch: int = 0
    view_change_pipe: int = 0
    trigger_wait_time: int = 5
    do_view_change: bool = False
    do_ring_link_test: bool = False
    do_pktgen_test: bool = True
    seed: int = 0
    payload_size: List[int] = None  #TODO Nov 24th: now a list of payload sizes to sweep (a single int in the TOML still works)
    num_repeats: int = 1  #TODO Nov 24th: how many times in a row to run each (nsperpkt, payload) point
    repo_dir: str = "/root/pringles"  #TODO Nov 24th: git repo on every switch, used to stamp each JSON with its hash
    acks_required: int = 0 # NOTE: This needs to be quorum_of_acks - 1 because of the way the dataplane is constructed
    sde_path: str = "/root/bf-sde-9.4.0/"
    p4_program_name: str = "pktgen"
    p4_program_dir: str = "/root/pringles/code/p4/pktgen_tests/full_test"
    remote_json_dir: str = "/root"
    switch_use_sudo: bool = False  # ADDED Dec 1: True = EVERY switch command runs as `<switch_sudo_prefix> bash -c '<cmd>'`. False = old behavior
    switch_sudo_prefix: str = "sudo -n"  # ADDED Dec 1: used only when switch_use_sudo; "sudo -n -i" for root's login environment
    switch_dp_env: str = ""  # ADDED Dec 1: run in the same shell before run_switchd.sh, e.g. "cd /opt/p4-root/bf-sde-9.13.4 && source ./script.sh"
    cpu_interface: str = "enp5s0"  # ADDED Dec 1: switch CPU-port netdev for test.py (was hard-coded); "ens1" on edgecore1
    cpu_port: int = 192  # ADDED Dec 1: CPU-port devport (was hard-coded)
    dp_startup_wait_s: int = 0  # ADDED Dec 1: seconds to wait after run_switchd.sh before launching run_p4_tests.sh (0 = old behavior)
    switchd_args: str = "--arch tofino"  # ADDED Dec 1: run_switchd.sh flags before -p (default = old switches; SDE 9.13.4: "--arch tf1")
    p4_tests_pre_args: str = "--arch tofino"  # ADDED Dec 1: run_p4_tests.sh flags before -p (default = old switches; SDE 9.13.4: "--arch tf1")
    p4_tests_post_args: str = "--target hw --veth-exists"  # ADDED Dec 1: run_p4_tests.sh flags after -t (default = old; 9.13.4 has no --veth-exists: "--target hw --no-veth")
    switch_cp_env: str = ""  # ADDED Dec 1: run in the same shell before run_p4_tests.sh: env vars only, must NOT reload drivers under a running bf_switchd
    local_results_dir: str = "/home/mic/Programming/PhD/pringles/experiments/pktgen_tests/results"
    nsperpkt: List[int] = None
    exp_type: int = 1
    num_shards: int = 1
    shard_size: int = 1
    timeout: int = 1

@dataclass
class SwitchNode:
    switch_id: int
    mgmt_ip: str
    username: str
    ssh_key_path: Optional[str] = None
    is_primary: bool = False
    dp_pid: Optional[int] = None
    cp_pid: Optional[int] = None


# --- Core Orchestration Engine ---

class RemoteBenchmarkOrchestrator:
    def __init__(self, config: ExperimentConfig, nodes: List[SwitchNode], current_nsperpkt: int, current_recirc: int, current_lower_time_bound: int, base_results_dir: str):
        self.config = config
        self.nodes = nodes
        self.current_nsperpkt = current_nsperpkt
        self.current_recirc = current_recirc  # Track target recirculation value for this run iteration
        self.current_lower_time_bound = current_lower_time_bound # Track target recirculation value for this run iteration
        self.ring_size = len(config.ring_topo)  # config passed in is already truncated to this run's prefix
        self.config_json_path = "/tmp/bench_config.json"
        self.remote_yaml_filename = "switch_config.yaml"
        self.remote_yaml_path = f"/tmp/{self.remote_yaml_filename}"
        self.local_run_dir = base_results_dir

        with open(self.config_json_path, 'w') as f:
            json.dump(asdict(self.config), f, indent=4)

    def run_scp(self, node, file_to_copy, dest_path, to_local) -> subprocess.CompletedProcess: 
        scp_cmd = ""
        scp_base = ["scp", "-o", "StrictHostKeyChecking=no"]
        if self.config.jumpbox:
            scp_base += ["-J", self.config.jumpbox]
        if node.ssh_key_path:
            scp_base += ["-i", node.ssh_key_path]

        num_times = 0
        node_log = NodeLoggerAdapter(logger, {'node': f"SCP"})
        for num_times in range(0, 5):
            try:
                if to_local:
                    scp_cmd = scp_base + [f"{node.username}@{node.mgmt_ip}:{file_to_copy}", dest_path]
                else:
                    scp_cmd = scp_base + [file_to_copy, f"{node.username}@{node.mgmt_ip}:{dest_path}"]
                printable_cmd = " ".join(f"'{arg}'" if " " in arg or ";" in arg else arg for arg in scp_cmd)
                return subprocess.run(scp_cmd, text=True, check=True, capture_output=True, timeout=45)
            except subprocess.CalledProcessError as e:
                num_times += 1
                node_log.error(f"SCP command failed: {scp_cmd}\nStderr: {e.stderr}")
                if "MaxStartups" in e.stderr or "kex_exchange_identification" in str(e.stderr) or "Connection closed by UNKNOWN" in str(e.stderr):
                    time.sleep(2)
                    continue
                else:
                    raise e


    def _build_ssh_base(self, node: SwitchNode) -> List[str]:
        """Constructs base SSH command injection arrays handling ProxyJumps."""
        ssh_cmd = ["ssh", "-o", "StrictHostKeyChecking=no", "-o", "ConnectTimeout=60", "-A"] # TODO: ConnectTimeout should be passed in
        if self.config.jumpbox:
            ssh_cmd += ["-J", self.config.jumpbox]
        if node.ssh_key_path:
            ssh_cmd += ["-i", node.ssh_key_path]
        ssh_cmd += [f"{node.username}@{node.mgmt_ip}"]
        return ssh_cmd

    def _execute_remote_cmd(self, node: SwitchNode, cmd: str) -> subprocess.CompletedProcess:
        """Executes a command on a switch passing through the jumpbox tunnel."""
        if self.config.switch_use_sudo:  # ADDED Dec 1
            cmd = f"{self.config.switch_sudo_prefix} bash -c {shlex.quote(cmd)}"  # ADDED Dec 1: whole command (pipes, redirects, &, $!) runs as root
        full_command = self._build_ssh_base(node) + [cmd]
        printable_cmd = " ".join(f"'{arg}'" if " " in arg or ";" in arg else arg for arg in full_command)
        NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"}).info(f"Executing Remote Command:\n  {printable_cmd}")
        num_times = 0
        for num_times in range(0, 5):
            try:
                return subprocess.run(full_command, capture_output=True, text=True, check=True, timeout=45)
            except subprocess.CalledProcessError as e:
                num_times += 1
                node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
                node_log.error(f"Remote command failed: {printable_cmd}\nStderr: {e.stderr}")
                if "MaxStartups" in e.stderr or "kex_exchange_identification" in e.stderr or "Connection closed by UNKNOWN" in e.stderr:
                    node_log.error(f"Retrying remote command!")
                    time.sleep(2)
                    continue
                else:
                    raise e

    def purge_remote_telemetry_footprints(self):
        """Proactively discovers and clears prior JSON artifacts from the target switch environment."""
        primary_node = next((n for n in self.nodes if n.is_primary), None)
        if not primary_node:
            return

        node_log = NodeLoggerAdapter(logger, {'node': f"Primary-Switch-{primary_node.switch_id}"})
        node_log.info(f"Purging legacy JSON metrics from directory: {self.config.remote_json_dir} before starting...")

        # REMOVED: clear_cmd = f"find {self.config.remote_json_dir} -maxdepth 1 -name '*.json' ! -name 'bench_config.json' -exec rm -f {{}} +"
        clear_cmd = f"mkdir -p {self.config.remote_json_dir} && chmod 755 {self.config.remote_json_dir} && find {self.config.remote_json_dir} -maxdepth 1 -name '*.json' ! -name 'bench_config.json' -exec rm -f {{}} +"  # CHANGE Dec 1: folder may not exist yet
        try:
            self._execute_remote_cmd(primary_node, clear_cmd)
            node_log.info("Remote environment reset complete. Discovered output structures neutralized.")
        except Exception as e:
            node_log.warning(f"Non-fatal exception caught clearing remote JSON workspace: {str(e)}")

    def _active_pipes_for_switch(self, switch_id: int) -> List[int]:
        """Which of this switch's pipes actually appear as ring members."""
        return [pipe for (sw, pipe) in self.config.ring_topo if sw == switch_id]

    def _build_pipe_entry(self, node_log, switch_id: int, pipe_id: int, logical_switch_id: int, next_ring_hop_id: int) -> dict:
        """Builds the per-pipe sub-config dict embedded in this switch's single YAML.

        Everything else (recirc_ports, wait_ports, switch_ports,
        ports_to_ring_members, recirc truncation) is still built normally."""
        num_ring_members = len(self.config.ring_topo)

        # Recirculation ports
        if switch_id < len(self.config.recirc_ports) and pipe_id < len(self.config.recirc_ports[switch_id]):
            active_recirc_ports = list(self.config.recirc_ports[switch_id][pipe_id])
            active_switch_ports = self.config.switch_ports[switch_id][pipe_id]
        else:
            node_log.warning(f"No specific loopback array mapped for switch {switch_id} pipe {pipe_id}. Defaulting to empty array.")
            active_recirc_ports = []
            active_switch_ports = []

        # Wait ports
        if switch_id < len(self.config.recirc_ports) and pipe_id < len(self.config.recirc_ports[switch_id]):
            active_wait_ports = list(self.config.wait_ports[switch_id][pipe_id])
        else:
            node_log.warning(f"No specific wait array mapped for switch {switch_id} pipe {pipe_id}. Defaulting to empty array.")
            active_wait_ports = []

        if switch_id < len(self.config.ports_to_ring_members):
            active_ring_ports = self.config.ports_to_ring_members[switch_id]
        else:
            node_log.warning(f"No ports_to_ring_members entry for switch {switch_id}. Defaulting to empty array.")
            active_ring_ports = []
        return {
            "pipe_id": pipe_id,
            "port_to_pipe_0": self.config.ports_to_pipelines_per_switch[switch_id],
            "recirc_ports": active_recirc_ports,
            "wait_ports": active_wait_ports,
            "switch_ports": [], #active_switch_ports,
            "physical_ports": active_ring_ports,
            "total_recirc_ports": self.current_recirc,
            "next_ring_hop_id": next_ring_hop_id,
            "logical_switch_id": logical_switch_id
        }

    def _generate_and_copy_configs(self, node: SwitchNode):
        """Generates a single switch-wide YAML (with a nested per-pipe section), then pushes it via SCP."""
        node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
        num_ring_members = len(self.config.ring_topo)

        # Get active pipes
        active_pipes = []
        max_physical_switch_id = math.ceil(num_ring_members/2)
        if max_physical_switch_id >= node.switch_id:
            if self.config.full_ring_topo[node.switch_id][0] in self.config.ring_topo:
                active_pipes.append(0)
            if self.config.full_ring_topo[node.switch_id][1] in self.config.ring_topo:
                active_pipes.append(1)
        if not active_pipes:
            node_log.warning(f"Switch {node.switch_id} has no pipes present in ring_topo -- nothing to configure!")
        else:
            node_log.warning(f"Switch {node.switch_id} has two pipes, with following active status: pipe 0 - {0 in active_pipes}, pipe 1 - {1 in active_pipes}")

        is_designated_primary = (node.switch_id == self.config.primary_physical_switch_id)

        # Both pipes' tables must be set up on the ASIC regardless of how many are
        # actually part of this run's ring topology. For a pipe that IS in ring_topo,
        # build its entry normally (real next-hop routing). For a pipe that ISN'T,
        # there's no real next hop to compute -- reuse whichever pipe on this switch
        # IS active's cntrl_port/cntrl_port_is_loopback instead, so it still gets a
        # valid, harmless configuration rather than a placeholder that could crash
        # port setup.
        pipes_cfg = [None, None]
        for pipe_id in active_pipes:
            logical_switch_id = self.config.full_ring_topo[node.switch_id][pipe_id]
            next_ring_hop_id = self.config.ring_topo[(self.config.ring_topo.index(logical_switch_id) + 1) % num_ring_members]
            pipes_cfg[pipe_id] = self._build_pipe_entry(node_log, node.switch_id, pipe_id, logical_switch_id, next_ring_hop_id)

        reference_entry = next((e for e in pipes_cfg if e is not None), None)
        for pipe_id in (0, 1):
            if pipes_cfg[pipe_id] is None:
                logical_switch_id = self.config.full_ring_topo[node.switch_id][pipe_id]
                pipes_cfg[pipe_id] = self._build_pipe_entry(
                    node_log, node.switch_id, pipe_id, logical_switch_id, 0
                )

        # active_pipe tells test.py whether this pipe's packet generator should
        # actually be turned on -- true only for pipes genuinely present in this
        # run's ring_topo, false for a pipe that just got a harmless placeholder
        # config so its tables could be set up
        for pipe_id in (0, 1):
            pipes_cfg[pipe_id]["active_pipe"] = (pipe_id in active_pipes)

        config_dict = {
            "num_switches": num_ring_members,
            "active_switches": self.config.ring_topo,
            "physical_switch_to_logical": self.config.full_ring_topo,
            "physical_switch_id": node.switch_id,
            "view_timeout_ms": 100,
            "view_phase_timeout_ms": 10,
            "meta_circulate": 1,
            "out_cntrl": 1,
            "in_cntrl": 1,
            # REMOVED: "cpu_interface": "enp5s0",
            # REMOVED: "cpu_port": 192,
            "cpu_interface": self.config.cpu_interface,  # CHANGE Dec 1: from the TOML
            "cpu_port": self.config.cpu_port,  # CHANGE Dec 1: from the TOML
            "start_view": 1,
            "device_number": 0,
            "port_fec": "BF_FEC_TYP_NONE",
            "port_speed": "BF_SPEED_100G",
            "loopback_mode": "BF_LPBK_MAC_NEAR",
            "ack_threshold": self.config.acks_required,
            "time_interval_ms": self.config.time_interval_ms,
            "primary_physical_switch_id": self.config.primary_physical_switch_id,
            "primary_logical_switch_id": self.config.primary_logical_switch_id,
            "primary_pipe_id": self.config.primary_pipe_id,
            "view_change_pipe": self.config.view_change_pipe,
            "view_change_switch": self.config.view_change_switch,
            "trigger_wait_time": self.config.trigger_wait_time,
            "do_view_change": self.config.do_view_change,
            "do_ring_link_test": self.config.do_ring_link_test,
            "do_pktgen_test": self.config.do_pktgen_test,
            "seed": self.config.seed,
            "payload_size": self.config.payload_size,
            "duration": self.config.duration,
            "sde_path": self.config.sde_path,
            "p4_program_name": self.config.p4_program_name,
            "p4_program_dir": self.config.p4_program_dir,
            "remote_json_dir": self.config.remote_json_dir,  # ADDED Dec 1: test.py writes its per-pipe JSONs here (one source of truth)
            "is_primary": node.is_primary,
            "wait_time": 5 if node.is_primary else self.config.wait_time,
            "lower_time_bound": self.current_lower_time_bound,
            "upper_time_bound": self.config.ns_upper_bound_time,
            "switch_ip": node.mgmt_ip,
            "nsperpkt": self.current_nsperpkt,
            "send_cntrl_pkt": 1 if is_designated_primary else 0,
            "pipes": pipes_cfg,
            "experiment_type": self.config.exp_type,
            "num_shards": self.config.num_shards,
            "shard_size": self.config.shard_size,
            "timeout": self.config.timeout
        }

        yaml_content = "---\n# Automatically generated by P4 Switch Benchmarking Orchestrator\n" + \
            yaml.dump(config_dict, Dumper=QuotedStringDumper, default_flow_style=None, sort_keys=False)

        local_yaml_staging = f"/tmp/switch_test_config_{node.switch_id}.yaml"

        node_log.warning(f"Creating {local_yaml_staging} for Switch {node.switch_id}")
        try:
            with open(local_yaml_staging, "w") as y_file:
                y_file.write(yaml_content)
            print(yaml_content)
        except Exception as e:
            node_log.warning(f"An error occurred: {local_yaml_staging}")

        if os.path.isfile(local_yaml_staging):
            node_log.info("The file exists.")

        self.run_scp(node, local_yaml_staging, self.remote_yaml_path, False)
        self.run_scp(node, self.config_json_path, self.config_json_path, False)



        #scp_base = ["scp", "-o", "StrictHostKeyChecking=no"]
        #if self.config.jumpbox:
        #    scp_base += ["-J", self.config.jumpbox]
        #if node.ssh_key_path:
        #    scp_base += ["-i", node.ssh_key_path]

        #scp_yaml_cmd = scp_base + [local_yaml_staging, f"{node.username}@{node.mgmt_ip}:{self.remote_yaml_path}"]
        #subprocess.run(scp_yaml_cmd, check=True, capture_output=True, timeout=30)
        #node_log.info(f"Synchronized configuration payload to remote destination: {self.remote_yaml_path}")

        #scp_json_cmd = scp_base + [self.config_json_path, f"{node.username}@{node.mgmt_ip}:{self.config_json_path}"]
        #subprocess.run(scp_json_cmd, check=True, capture_output=True, timeout=30)

        try:
            os.remove(local_yaml_staging)
        except OSError:
            pass

    def initialize_environment(self):
        log.info("Sweeping cluster infrastructure for stale switch runtime environments...")
        for node in self.nodes:
            node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
            try:
                node_log.info("Neutralizing stale data/control plane runtime processes...")
                self._execute_remote_cmd(node, "killall run_switchd.sh killall bf_switchd killall run_p4_tests.sh 2>/dev/null || true")
            except Exception:
                pass

        self.purge_remote_telemetry_footprints()

        log.info("Phase 1: Initializing Remote Clusters via Jumpbox Proxy...")
        with ThreadPoolExecutor(max_workers=len(self.nodes)) as executor:
            futures = [executor.submit(self._generate_and_copy_configs, node) for node in self.nodes]
            for future in as_completed(futures):
                future.result()
        log.info("Launching data plane switch daemons across remote cluster...")
        # Non-primary switches must be fully up before the primary switch sends the
        # control packet -- launch every non-primary node first, primary node last.
        launch_order = [n for n in self.nodes if not n.is_primary] + [n for n in self.nodes if n.is_primary]
        for idx, node in enumerate(launch_order):
            node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
            dp_env = ("{ %s; } > /tmp/p4_env.log 2>&1; " % self.config.switch_dp_env) if self.config.switch_dp_env else ""  # ADDED Dec 1: env output kept off stdout (stdout = the PID)
            dp_cmd = (
                f"{dp_env}"  # ADDED Dec 1: SDE env + drivers, same shell as the launch
                f"nohup {self.config.sde_path}/run_switchd.sh "
                # REMOVED: f"--arch tofino "
                f"{self.config.switchd_args} "  # CHANGE Dec 1: per-environment flags (default = "--arch tofino")
                f"-p {self.config.p4_program_name} "
                f"> /tmp/p4_dataplane.log 2>&1 < /dev/null & echo $!"  # CHANGE Dec 1: < /dev/null so ssh never waits on stdin
            )
            res = self._execute_remote_cmd(node, dp_cmd)
            node.dp_pid = int(res.stdout.strip())
            node_log.info(f"Data plane active in background. Tracked Remote PID: {node.dp_pid}")
            if idx < len(launch_order) - 1:
                node_log.info("Pacing activation cycle: Holding 15 seconds for target ASIC initialization...")
                time.sleep(15)

        if self.config.dp_startup_wait_s:  # ADDED Dec 1: let bf_switchd finish bring-up before the control plane connects
            log.info(f"Waiting {self.config.dp_startup_wait_s}s for the data plane to finish starting...")  # ADDED Dec 1
            time.sleep(self.config.dp_startup_wait_s)  # ADDED Dec 1
        log.info("Executing driver stability health checks across active nodes...")
        for node in self.nodes:
            self._execute_remote_cmd(node, f"kill -0 {node.dp_pid}")
            NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"}).info("Data plane verified stable.")

        log.info("Deploying control plane rule engines (non-primary switches first, primary last)...")
        for node in launch_order:
            node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
            try:
                check_res = self._execute_remote_cmd(node, f"ls -l {self.remote_yaml_path}")
                node_log.info(f"Verified remote configuration payload file presence:\n  {check_res.stdout.strip()}")
            except Exception:
                node_log.warning(f"Configuration file {self.remote_yaml_path} was NOT found or is unreadable right now!")

            cp_env = ("{ %s; } > /tmp/p4_env_cp.log 2>&1; " % self.config.switch_cp_env) if self.config.switch_cp_env else ""  # ADDED Dec 1
            cp_cmd = (
                f"{cp_env}"  # ADDED Dec 1: SDE env vars, same shell as the launch
                f"nohup {self.config.sde_path}/run_p4_tests.sh "
                # REMOVED: f"--arch tofino "
                f"{self.config.p4_tests_pre_args} "  # CHANGE Dec 1: per-environment flags (default = "--arch tofino")
                f"-p {self.config.p4_program_name} "
                f"-t {self.config.p4_program_dir} "
                # REMOVED: f"--target hw "
                # REMOVED: f"--veth-exists "
                f"{self.config.p4_tests_post_args} "  # CHANGE Dec 1: per-environment flags (default = "--target hw --veth-exists")
                f"> /tmp/p4_controlplane.log 2>&1 < /dev/null & echo $!"  # CHANGE Dec 1: < /dev/null
            )
            res = self._execute_remote_cmd(node, cp_cmd)
            node.cp_pid = int(res.stdout.strip())
            node_log.info(f"Control plane runtime deployed. Tracked Remote PID: {node.cp_pid}")

        log.info("Executing control plane stability health checks (catching immediate crash-on-launch)...")
        time.sleep(3)  # give the process a moment to fail fast if it's going to fail at all
        for node in self.nodes:
            node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
            try:
                self._execute_remote_cmd(node, f"kill -0 {node.cp_pid}")
                node_log.info("Control plane verified stable.")
            except Exception:
                node_log.critical(f"Control plane PID {node.cp_pid} is NOT running shortly after launch! "
                                   f"It likely crashed on startup -- check /tmp/p4_controlplane.log on this "
                                   f"machine before trusting this run's results.")

    def run_experiment(self):
        full_wait = self.config.wait_time + self.config.duration + 3
        log.info(f"Phase 2: Core Execution Loop Active. Runtime: {full_wait}s")
        elapsed = 0
        while elapsed < full_wait:
            time.sleep(5)
            elapsed += 5
            log.info(f"Telemetry Gathering Active... ({elapsed}/{full_wait}s)")
        log.info("Wait to collect all the JSON and LOG files...")
        time.sleep(10)
        log.info("Target execution duration met successfully.")

    def _get_repo_stamp(self, node: SwitchNode):  #TODO Nov 24th
        """Returns (git_hash, dirty) for the repo on this switch, or ("unknown", None) if git fails."""  #TODO Nov 24th
        try:  #TODO Nov 24th
            res = self._execute_remote_cmd(node, f"git -C {self.config.repo_dir} rev-parse HEAD && git -C {self.config.repo_dir} status --porcelain | wc -l")  #TODO Nov 24th
            lines = res.stdout.strip().split()  #TODO Nov 24th
            return lines[0], int(lines[1]) > 0  #TODO Nov 24th # dirty = uncommitted changes, i.e. the hash alone does not identify the code that ran
        except Exception as e:  #TODO Nov 24th
            NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"}).warning(f"Could not read the git hash of {self.config.repo_dir}: {str(e)}")  #TODO Nov 24th
            return "unknown", None  #TODO Nov 24th

    def _stamp_json_with_repo(self, local_json: str, git_hash: str, dirty):  #TODO Nov 24th
        """Adds git_hash / git_dirty to a downloaded results JSON."""  #TODO Nov 24th
        try:  #TODO Nov 24th
            with open(local_json) as f:  #TODO Nov 24th
                data = json.load(f)  #TODO Nov 24th
            data["git_hash"] = git_hash  #TODO Nov 24th
            data["git_dirty"] = dirty  #TODO Nov 24th
            with open(local_json, "w") as f:  #TODO Nov 24th
                json.dump(data, f)  #TODO Nov 24th
        except Exception as e:  #TODO Nov 24th
            log.warning(f"Could not stamp {local_json} with the git hash: {str(e)}")  #TODO Nov 24th

    def collect_telemetry_data(self):
        log.info("Scanning for experimental performance JSON footprints to pull back from every ring member...")
        find_cmd = f"find {self.config.remote_json_dir} -maxdepth 1 -name '*.json' ! -name 'bench_config.json'"

        for node in self.nodes:
            node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
            try:
                res = self._execute_remote_cmd(node, find_cmd)
                target_files = res.stdout.strip().split()

                if not target_files or target_files == ['']:
                    node_log.warning("No performance output JSON metrics discovered on target filesystem.")
                    continue

                #scp_pull = ["scp", "-o", "StrictHostKeyChecking=no"]
                #if self.config.jumpbox:
                #    scp_pull += ["-J", self.config.jumpbox]
                #if node.ssh_key_path:
                #    scp_pull += ["-i", node.ssh_key_path]

                git_hash, git_dirty = self._get_repo_stamp(node)  #TODO Nov 24th
                for remote_file in target_files:
                    # test.py itself names each pipe's output distinctly (e.g.
                    # pipeN_<nsperpkt>_nsperpkt.json), so this prefix only needs to
                    # identify the switch and experiment index, not the pipe.
                    filename = os.path.basename(remote_file)
                    mapped_filename = f"ringsize_{self.ring_size}_switch_{node.switch_id}_{filename}"
                    local_dest = os.path.join(self.local_run_dir, mapped_filename)

                    node_log.info(f"Downloading telemetry {filename} back to laptop tracking workspace...")
                    self.run_scp(node, remote_file, local_dest, True)
                    self._stamp_json_with_repo(local_dest, git_hash, git_dirty)  #TODO Nov 24th
                    #scp_cmd = scp_pull + [f"{node.username}@{node.mgmt_ip}:{remote_file}", local_dest]
                    #subprocess.run(scp_cmd, check=True, capture_output=True, timeout=30)

                    self._execute_remote_cmd(node, f"rm -f {remote_file}")

                node_log.info(f"Successfully moved custom prefixed telemetry results to: {self.local_run_dir}")
            except Exception as e:
                node_log.error(f"Failed pulling back JSON file footprints: {str(e)}")

    def collect_log_files(self):
        log.info("Initiating post-run runtime log extraction cycle...")
        for node in self.nodes:
            node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
            find_cmd = "find /tmp -maxdepth 1 -name '*.log'"
            try:
                res = self._execute_remote_cmd(node, find_cmd)
                target_logs = res.stdout.strip().split()

                if not target_logs or target_logs == ['']:
                    continue

                #scp_pull_base = ["scp", "-o", "StrictHostKeyChecking=no"]
                #if self.config.jumpbox:
                #    scp_pull_base += ["-J", self.config.jumpbox]
                #if node.ssh_key_path:
                #    scp_pull_base += ["-i", node.ssh_key_path]

                for remote_log in target_logs:
                    filename = f"ringsize_{self.ring_size}_switch_{node.switch_id}_{os.path.basename(remote_log)}"
                    local_dest = os.path.join(self.local_run_dir, filename)

                    node_log.info(f"Recovering trace log metrics ({os.path.basename(remote_log)}) -> Laptop tracking folder")
                    self.run_scp(node, remote_log, local_dest, True)
                    #scp_cmd = scp_pull_base + [f"{node.username}@{node.mgmt_ip}:{remote_log}", local_dest]
                    #subprocess.run(scp_cmd, check=True, capture_output=True, timeout=30)

                    self._execute_remote_cmd(node, f"rm -f {remote_log}")

            except Exception as e:
                node_log.warning(f"Log retrieval operations encountered a fault or was skipped: {str(e)}")

    def _kill_and_confirm_exit(self, node: SwitchNode, pid: int, label: str, timeout_s: int = 15):
        """Sends SIGTERM, then actively polls (via `kill -0`, which works for ANY pid
        system-wide, unlike `wait` -- which only works on child processes of the
        CURRENT shell, and a fresh SSH session's shell never has this pid as a child)
        until the process is confirmed gone or the timeout elapses. Falls back to
        SIGKILL if it's still alive after the timeout."""
        node_log = NodeLoggerAdapter(logger, {'node': f"Switch-{node.switch_id}"})
        try:
            self._execute_remote_cmd(node, f"kill -15 {pid} 2>/dev/null || true")
        except Exception:
            pass

        deadline = time.time() + timeout_s
        while time.time() < deadline:
            try:
                self._execute_remote_cmd(node, f"kill -0 {pid}")
                time.sleep(1)  # still alive, keep polling
            except Exception:
                node_log.info(f"{label} PID {pid} confirmed exited.")
                return
        node_log.warning(f"{label} PID {pid} still alive {timeout_s}s after SIGTERM -- sending SIGKILL.")
        try:
            self._execute_remote_cmd(node, f"kill -9 {pid} 2>/dev/null || true")
            time.sleep(2)
        except Exception:
            pass

    def teardown_cluster(self):
        log.info("Phase 3: Initiating Graceful Cooldown and Distributed Node Reset...")
        time.sleep(5)

        for node in self.nodes:
            if node.cp_pid:
                self._kill_and_confirm_exit(node, node.cp_pid, "Control Plane")

            if node.dp_pid:
                self._kill_and_confirm_exit(node, node.dp_pid, "Data Plane ASIC Driver")

        log.info("Allowing a brief settle period for ASIC/driver state to fully release before the next run...")
        time.sleep(10)
        log.info("Remote environment cleanup completed. ASIC lines neutralized successfully.")


# --- Main Execution Interface & Exception Trapping ---

def main():
    config_filename = "orchestrator_config.toml"
    if not os.path.exists(config_filename):
        log.critical(f"Configuration file '{config_filename}' not found in current working directory!")
        sys.exit(1)

    with open(config_filename, "rb") as f:
        toml_config = tomllib.load(f)

    config = ExperimentConfig(**toml_config)

    # Standardize input type constraints for nsperpkt tracking lists
    if config.nsperpkt is None:
        nsperpkt_list = [1000000000]
    elif isinstance(config.nsperpkt, int):
        nsperpkt_list = [config.nsperpkt]
    else:
        nsperpkt_list = config.nsperpkt

    # #TODO Nov 24th: payload_size may be a list (sweep) or a single int; num_repeats runs each point that many times in a row
    if config.payload_size is None:  #TODO Nov 24th
        payload_list = [100]  #TODO Nov 24th
    elif isinstance(config.payload_size, int):  #TODO Nov 24th
        payload_list = [config.payload_size]  #TODO Nov 24th
    else:  #TODO Nov 24th
        payload_list = config.payload_size  #TODO Nov 24th
    num_repeats = max(1, int(config.num_repeats))  #TODO Nov 24th

    run_timestamp = time.strftime("%Y%m%d_%H%M%S")
    base_results_dir = os.path.join(config.local_results_dir, run_timestamp)
    os.makedirs(base_results_dir, exist_ok=True)
    log.info(f"Target execution directory suite initialized: {base_results_dir}")

    switch_inventory = [
        {"switch_id": 0, "mgmt_ip": "10.229.49.3", "username": "root", "ssh_key_path": None},
        {"switch_id": 1, "mgmt_ip": "10.229.49.5", "username": "root", "ssh_key_path": None},
        {"switch_id": 2, "mgmt_ip": "10.229.49.7", "username": "root", "ssh_key_path": None},
        {"switch_id": 3, "mgmt_ip": "10.229.49.9", "username": "root", "ssh_key_path": None},
    ]

    active_orchestrator = None

    def laptop_sig_handler(sig, frame):
        log.warning("\nLocal interruption caught! Deploying emergency cluster crash-stop sequence...")
        if active_orchestrator:
            active_orchestrator.collect_log_files()
            active_orchestrator.teardown_cluster()
        sys.exit(128 + sig)

    signal.signal(signal.SIGINT, laptop_sig_handler)
    signal.signal(signal.SIGTERM, laptop_sig_handler)

    # Core Parameter Matrix Sweep (Nested Loop for matrix combinations)
    ring_sizes = config.ring_sizes_to_test
    for idx in range(0, len(ring_sizes)):
        ring_size = ring_sizes[idx]
        if ring_size < 1 or ring_size > 6: # TODO: CONSTANT
            log.critical(f"ring_size {ring_size} is out of range for a ring_topo of length "
                         f"{len(config.ring_topo)} -- skipping.")
            continue

        # Truncate ring_topo to its first `ring_size` entries for this run. Everything else
        # (ports_to_ring_members, recirc_ports, switch_ports) stays indexed by [switch][pipe],
        # not by ring position, so it needs no truncation -- only ring_topo itself does.
        truncated_ring_topo = config.active_switches_to_test[idx]
        config_for_run = replace(config, ring_topo=truncated_ring_topo)

        for current_lower_time_bound in config_for_run.ns_lower_bound_time:
            for current_recirc in config_for_run.total_recirc_ports:
                for current_nsperpkt, current_payload, current_repeat in itertools.product(nsperpkt_list, payload_list, range(1, num_repeats + 1)):  #TODO Nov 24th
                    log.info(f"\n==========================================================================")
                    log.info(f" STARTING EXPERIMENT RUN (ring_size = {ring_size}, "
                             f"recirc = {current_recirc}, nsperpkt = {current_nsperpkt}, "  #TODO Nov 24th
                             f"payload = {current_payload}, repeat = {current_repeat}/{num_repeats})")  #TODO Nov 24th
                    log.info(f" Active ring members this run: {truncated_ring_topo}")
                    log.info(f"==========================================================================")

                    # One node per PHYSICAL SWITCH -- a switch is included if either of its
                    # pipes appears anywhere in this run's truncated ring_topo. Its single
                    # control-plane process will configure whichever of its pipes are active.
                    total_num_physical_switches = math.ceil(ring_size/2)
                    switches_in_ring = {sw for sw in range(0, total_num_physical_switches)}
                    log.info(f" Active switches ring members this run: {switches_in_ring}")

                    nodes = []
                    for s in switch_inventory:
                        if s["switch_id"] not in switches_in_ring:
                            continue
                        snode = SwitchNode(
                            switch_id=s["switch_id"],
                            mgmt_ip=s["mgmt_ip"],
                            username=s["username"],
                            ssh_key_path=s["ssh_key_path"],
                            is_primary=(s["switch_id"] == config_for_run.primary_physical_switch_id)
                        )
                        nodes.append(snode)

                    if len(nodes) == 0:
                        log.critical("No valid switch nodes matching topology! Aborting loop...")
                        break

                    # Safety net: the configured primary_physical_switch_id might not be part of this
                    # ring_size's prefix (e.g. primary is ring_topo[1] but ring_size=1 only
                    # includes ring_topo[0]). Without a primary, telemetry collection has
                    # nothing to pull from -- fall back to the first node in the ring so
                    # results are still collected, but say so loudly.
                    if not any(n.is_primary for n in nodes):
                        nodes[0].is_primary = True
                        log.warning(f"Configured primary_physical_switch_id={config_for_run.primary_physical_switch_id} is not part "
                                    f"of this ring_size={ring_size} prefix. Falling back to switch "
                                    f"{nodes[0].switch_id} as primary for telemetry collection purposes.")

                    # Instantiates orchestrator with explicit target configuration states
                    # #TODO Nov 24th: file names do not contain the payload or the repeat, so each gets its own sub-folder
                    # (only when there is more than one, so a single run keeps the old layout)  #TODO Nov 24th
                    run_results_dir = base_results_dir  #TODO Nov 24th
                    if len(payload_list) > 1:  #TODO Nov 24th
                        run_results_dir = os.path.join(run_results_dir, f"payload_{current_payload}")  #TODO Nov 24th
                    if num_repeats > 1:  #TODO Nov 24th
                        run_results_dir = os.path.join(run_results_dir, f"repeat_{current_repeat}")  #TODO Nov 24th
                    os.makedirs(run_results_dir, exist_ok=True)  #TODO Nov 24th
                    orchestrator = RemoteBenchmarkOrchestrator(
                        replace(config_for_run, payload_size=current_payload), nodes, current_nsperpkt, current_recirc, current_lower_time_bound, run_results_dir  #TODO Nov 24th
                    )
                    active_orchestrator = orchestrator

                    try:
                        orchestrator.initialize_environment()
                        orchestrator.run_experiment()
                        orchestrator.collect_telemetry_data()
                    except Exception as fatal_err:
                        log.critical(f"Experiment iteration failed with runtime error: {str(fatal_err)}")
                    finally:
                        orchestrator.collect_log_files()
                        orchestrator.teardown_cluster()

    log.info(f"\n[SUCCESS] Entire configuration sweep matrix completed. Check items under: {base_results_dir}")

if __name__ == "__main__":
    main()
