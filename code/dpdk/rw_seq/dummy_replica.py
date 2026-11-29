#!/usr/bin/env python3
"""
dummy_replica.py - stand-in for a storage replica, for testing rw_seq's
storage-forwarding path without the real storage server.

Listens on a normal kernel UDP socket (like the real storage server), so a
packet only arrives here if the kernel accepted it: right destination MAC,
a destination IP this host owns, and a valid (or zero) UDP checksum.

For every packet it prints the ring type, the GSN, and whether the canary is
intact. With --echo it sends the payload back unchanged to the sender's IP and
port (the sequencer), which is what the real storage server does for an ack.
"""
import argparse
import socket
import struct

RING_TYPE = struct.Struct("!HHHH")             # type, shard_id, pipe_ts, start_ts
APPEND = struct.Struct("!IIIIHBBIH")           # matches struct rw_append (26 bytes)
TYPE_NAMES = {0x0863: "APPEND_PRE", 0x0860: "APPEND", 0x0861: "APPEND_RESP"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=9000, help="UDP port to listen on")
    ap.add_argument("--echo", action="store_true", help="send each packet back as an ack")
    a = ap.parse_args()

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", a.port))
    print(f"listening on UDP port {a.port} (echo={'on' if a.echo else 'off'})", flush=True)

    count = 0
    while True:
        data, sender = sock.recvfrom(65535)
        count += 1
        need = RING_TYPE.size + APPEND.size + 1
        if len(data) < need:
            print(f"#{count} from {sender}: too short ({len(data)} bytes)", flush=True)
            continue
        rtype, shard_id = RING_TYPE.unpack_from(data, 0)[:2]
        (stream_id, upper, lower, local_seq_cntr, cntrl_pkt_it,
         exp_type, seq_recirc, start_ts, payload_size) = APPEND.unpack_from(data, RING_TYPE.size)
        gsn = (upper << 32) | lower
        canary = data[RING_TYPE.size + APPEND.size]
        print(f"#{count} from {sender[0]}:{sender[1]} type={TYPE_NAMES.get(rtype, hex(rtype))} "
              f"gsn={gsn} shard={shard_id} local_seq_cntr={local_seq_cntr} "
              f"canary={'ok' if canary == 165 else canary} "
              f"len={len(data)}", flush=True)
        if a.echo:
            sock.sendto(data, sender)


if __name__ == "__main__":
    main()
