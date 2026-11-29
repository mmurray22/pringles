#!/usr/bin/env python3
"""
install_arp.py - add (or remove) static ARP entries for every sequencer in a spec file.

DPDK doesn't answer ARP requests, so clients and storage replicas can't discover a
sequencer's MAC on their own. Run this on every client and replica machine:

  sudo python3 install_arp.py spec.yaml --iface enp195s0np0            # add
  sudo python3 install_arp.py spec.yaml --iface enp195s0np0 --remove   # remove

Entries are "permanent" (they don't expire) but don't survive a reboot.
"""
import argparse
import subprocess
import sys

import yaml


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("spec")
    ap.add_argument("--iface", required=True, help="this machine's experiment interface")
    ap.add_argument("--remove", action="store_true")
    a = ap.parse_args()

    with open(a.spec) as f:
        ring = yaml.safe_load(f)["ring"]
    failed = 0
    for member in ring:
        if a.remove:
            cmd = ["ip", "neigh", "del", member["ip"], "dev", a.iface]
        else:
            cmd = ["ip", "neigh", "replace", member["ip"], "lladdr", member["mac"],
                   "dev", a.iface, "nud", "permanent"]
        result = subprocess.run(cmd)
        failed += result.returncode != 0
        print(("removed " if a.remove else "added ") + f"{member['ip']} -> {member['mac']} on {a.iface}"
              + ("" if result.returncode == 0 else "  (FAILED)"))
    subprocess.run(["ip", "neigh", "show", "dev", a.iface])
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
