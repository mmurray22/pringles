#!/usr/bin/env python3
"""
rw_seq_launch.py - start one rw_seq ring member from a YAML spec file.

  python3 rw_seq_launch.py spec.yaml --member node0              # run it
  python3 rw_seq_launch.py spec.yaml --member node0 --print      # only show the command
  python3 rw_seq_launch.py spec.yaml --member node0 -- --duration 30 --trace /tmp/t1.csv

Anything after "--" is passed to rw_seq unchanged (durations, tracing, stats, ...).
Start the other ring members before the first one, which injects the token.
See spec_example.yaml for the file format.
"""
import argparse
import shlex
import subprocess
import sys

try:
    import yaml
except ImportError:
    sys.exit("PyYAML is missing: sudo apt install -y python3-yaml")


def build_command(spec, member_name):
    ring = spec["ring"]
    names = [str(m["host"]) for m in ring]
    if member_name not in names:
        sys.exit(f"member '{member_name}' is not in the ring ({', '.join(names)})")
    position = names.index(member_name)
    me = ring[position]

    args = ["--id", str(me["id"]), "--my-ip", me["ip"], "--my-mac", me["mac"]]
    if len(ring) == 1:
        args += ["--self-ring", "--inject"]
    else:
        args += ["--next-mac", ring[(position + 1) % len(ring)]["mac"]]
        if position == 0:
            args += ["--inject", "--inject-delay", str(spec.get("inject_delay", 3))]

    shards = sorted(spec.get("shards", []), key=lambda s: s["id"])
    if [s["id"] for s in shards] != list(range(len(shards))):
        sys.exit("shard ids must be 0, 1, 2, ... with no gaps")
    if shards:
        args += ["--quorum", str(spec["quorum"])]
        for shard in shards:
            for r in shard["replicas"]:
                args += ["--replica", f"{shard['id']},{r['mac']},{r['ip']},{r['port']}"]

    return ["sudo", spec["rw_seq"], *shlex.split(me["eal"]), "--", *args]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("spec", help="YAML spec file")
    ap.add_argument("--member", required=True, help="host name of this ring member, as in the spec")
    ap.add_argument("--print", action="store_true", help="print the command instead of running it")
    argv = sys.argv[1:]
    extra = argv[argv.index("--") + 1:] if "--" in argv else []   # passed to rw_seq unchanged
    a = ap.parse_args(argv[:argv.index("--")] if "--" in argv else argv)

    with open(a.spec) as f:
        spec = yaml.safe_load(f)
    command = build_command(spec, a.member)
    command += extra
    if a.print:
        print(shlex.join(command))
        return
    sys.exit(subprocess.call(command))


if __name__ == "__main__":
    main()
