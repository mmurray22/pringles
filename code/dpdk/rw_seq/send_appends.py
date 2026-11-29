#!/usr/bin/env python3
"""
send_appends.py - minimal client for testing rw_seq's storage-forwarding path.

Sends APPEND_PRE packets to the sequencer (its MAC and IP). The sequencer picks
the shard and replicas itself. The UDP checksum is set to 0 (as the real client
does). With --wait-acks, it listens on its source port for the final acks the
sequencer sends once a quorum of replicas has stored each append.

Run as root (raw sends). Example:
  sudo python3 send_appends.py --iface enp195s0np0 --seq-mac b8:e9:24:3f:ec:2e \
      --seq-ip 10.10.1.1 --count 10 --wait-acks
"""
import argparse
import socket
import struct
import time

from scapy.all import Ether, IP, UDP, Raw, Packet, BitField, bind_layers, sendp, get_if_addr

TYPE_APPEND_PRE = 0x0863


class RingType(Packet):
    name = "RingType"
    fields_desc = [BitField("type", 0, 16), BitField("shard_id", 0, 16),
                   BitField("pipe_ts", 0, 16), BitField("start_ts", 0, 16)]


class Append(Packet):
    name = "Append"
    fields_desc = [BitField("stream_id", 0, 32), BitField("upper_g_idx", 0, 32),
                   BitField("lower_g_idx", 0, 32), BitField("local_seq_cntr", 0, 32),
                   BitField("cntrl_pkt_it", 0, 16), BitField("exp_type", 0, 8),
                   BitField("seq_recirc", 0, 8), BitField("start_ts", 0, 32),
                   BitField("payload_size", 0, 16)]


class Canary(Packet):
    name = "Canary"
    fields_desc = [BitField("magic", 165, 8)]


bind_layers(UDP, RingType)
bind_layers(RingType, Append, type=TYPE_APPEND_PRE)
bind_layers(Append, Canary)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--iface", required=True, help="experiment interface to send on")
    ap.add_argument("--seq-mac", required=True, help="MAC of the rw_seq node")
    ap.add_argument("--seq-ip", required=True, help="IP of the rw_seq node")
    ap.add_argument("--src-ip", help="source IP (default: the interface's IP)")
    ap.add_argument("--dport", type=int, default=7000, help="sequencer UDP port")
    ap.add_argument("--sport", type=int, default=5000)
    ap.add_argument("--count", type=int, default=10)
    ap.add_argument("--payload", type=int, default=64, help="payload bytes after the headers")
    ap.add_argument("--interval", type=float, default=0.1, help="seconds between packets")
    ap.add_argument("--wait-acks", action="store_true", help="receive and print the final acks")
    ap.add_argument("--timeout", type=float, default=3, help="seconds to wait for acks after sending")
    a = ap.parse_args()

    src_ip = a.src_ip or get_if_addr(a.iface)
    ack_socket = None
    if a.wait_acks:     # bind before sending so no ack arrives before we listen
        ack_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        ack_socket.bind(("0.0.0.0", a.sport))
    for i in range(a.count):
        pkt = (Ether(dst=a.seq_mac) /
               IP(src=src_ip, dst=a.seq_ip) /
               UDP(sport=a.sport, dport=a.dport, chksum=0) /
               RingType(type=TYPE_APPEND_PRE) /
               Append(stream_id=i, exp_type=4, payload_size=a.payload) /
               Canary() /
               Raw(bytes(a.payload)))
        sendp(pkt, iface=a.iface, verbose=False)
        time.sleep(a.interval)
    print(f"sent {a.count} APPEND_PRE packets to {a.seq_ip}:{a.dport}")
    if ack_socket:
        ack_socket.settimeout(a.timeout)
        got = 0
        try:
            while got < a.count:
                data, sender = ack_socket.recvfrom(65535)
                upper, lower = struct.unpack_from("!II", data, 8 + 4)
                shard = struct.unpack_from("!H", data, 2)[0]
                got += 1
                print(f"ack #{got} from {sender[0]}:{sender[1]} gsn={(upper << 32) | lower} shard={shard}")
        except socket.timeout:
            pass
        print(f"received {got} of {a.count} acks")


if __name__ == "__main__":
    main()
