#!/usr/bin/env python3
"""
pringles_pkt.py -- scapy stand-ins for the pringles CLIENT and STORAGE SERVER (one-packet tests).

Wire format = 64_bit_headers.p4 (UDP payload):  ring_type (8 B) | append (26 B) or read (22 B) | canary (1 B, 0xA5) | payload
The client nonce travels in payload[0..3] (big endian), exactly like the patched C++ client.

Packets are sent/received with ordinary kernel UDP sockets (same path as the C++ binaries); scapy only builds and
parses the bytes. So if this works and the C++ binaries don't, the bug is in the C++ code, not in the switch.

  selftest                                   offline: header sizes, build/parse round trips, client<->storage over 127.0.0.1
  storage  --bind VIP:PORT                   emulated storage server (write-once store, ack only what is stored, serves READ)
  append   --dst IP:PORT -n 10               closed-loop appends, prints GSNs + latency, --save appends.json
  read     --dst IP --ports P1,P2,P3 --from appends.json     point reads (replica = GSN mod #ports, then fall back) + payload check
  sniff    --iface IFACE [--port P]          decode every ring packet seen on an interface (needs root)

Typical one-packet test (switch in the path):
  host B:  sudo python3 pringles_pkt.py storage --bind 10.10.1.100:5001
  host A:  python3 pringles_pkt.py append --dst 10.10.1.100:5001 --src-port 6001 -n 1 -v
  host A:  python3 pringles_pkt.py read --dst 10.10.1.100 --ports 5001 --src-port 6002 --from appends.json -v
"""
import argparse
import itertools
import json
import os
import select
import signal
import socket
import struct
import sys
import threading
import time

from scapy.packet import Packet, bind_layers, Raw
from scapy.fields import BitField

# ---------------------------------------------------------------------------------------------------------------
# 1. CONSTANTS (64_bit_headers.p4)
# ---------------------------------------------------------------------------------------------------------------
TYPE_APPEND = 0x0860
TYPE_APPEND_RESP = 0x0861
TYPE_APPEND_WAIT = 0x0862
TYPE_APPEND_PRE = 0x0863
TYPE_READ = 0x0870
TYPE_READ_RESP = 0x0871
APPEND_TYPES = (TYPE_APPEND, TYPE_APPEND_RESP, TYPE_APPEND_WAIT, TYPE_APPEND_PRE)
READ_TYPES = (TYPE_READ, TYPE_READ_RESP)
TYPE_NAMES = {TYPE_APPEND: "APPEND", TYPE_APPEND_RESP: "APPEND_RESP", TYPE_APPEND_WAIT: "APPEND_WAIT",
              TYPE_APPEND_PRE: "APPEND_PRE", TYPE_READ: "READ", TYPE_READ_RESP: "READ_RESP",
              0x0840: "TAIL", 0x0850: "SUB", 0x0851: "SUB_RESP"}
CANARY = 0xA5
EXP_TYPE_STORAGE = 3          # append_second_tbl -> regular_idx -> route_to_shard
NONCE_BYTES = 4               # nonce = payload[0..3]
MAX_UDP = 65507


# ---------------------------------------------------------------------------------------------------------------
# 2. SCAPY LAYERS (field order and widths copied from 64_bit_headers.p4)
# ---------------------------------------------------------------------------------------------------------------
class RingType(Packet):
    name = "RingType"
    fields_desc = [BitField("type", 0, 16), BitField("shard_id", 0, 16),
                   BitField("pipe_ts", 0, 16), BitField("start_ts", 0, 16)]


class Append(Packet):
    name = "Append"
    fields_desc = [BitField("stream_id", 0, 32), BitField("upper_g_idx", 0, 32), BitField("lower_g_idx", 0, 32),
                   BitField("local_seq_cntr", 0, 32), BitField("cntrl_pkt_it", 0, 16), BitField("exp_type", 0, 8),
                   BitField("seq_recirc", 0, 8), BitField("start_ts", 0, 32), BitField("payload_size", 0, 16)]


class Read(Packet):
    name = "Read"
    fields_desc = [BitField("nonce", 0, 16), BitField("payload_size", 0, 32), BitField("stream_id", 0, 32),
                   BitField("g_idx", 0, 64), BitField("ring_view", 0, 16), BitField("recv_port", 0, 16)]


class Canary(Packet):
    name = "Canary"
    fields_desc = [BitField("magic", CANARY, 8)]


for _t in APPEND_TYPES:
    bind_layers(RingType, Append, type=_t)
for _t in READ_TYPES:
    bind_layers(RingType, Read, type=_t)
bind_layers(Append, Canary)
bind_layers(Read, Canary)
bind_layers(Canary, Raw)

RING_LEN, APPEND_LEN, READ_LEN = 8, 26, 22
APPEND_PAYLOAD_OFF = RING_LEN + APPEND_LEN + 1      # 35
READ_PAYLOAD_OFF = RING_LEN + READ_LEN + 1          # 31


# ---------------------------------------------------------------------------------------------------------------
# 3. BUILD / PARSE
# ---------------------------------------------------------------------------------------------------------------
def make_payload(nonce, payload_size):
    """nonce (4 B, big endian) + deterministic filler + one NUL, like the C++ client (payload_size + 1 bytes)."""
    payload_size = max(payload_size, NONCE_BYTES)
    filler = bytes((nonce + i) & 0x7F or 1 for i in range(payload_size - NONCE_BYTES))  # never NUL inside
    return struct.pack("!I", nonce & 0xFFFFFFFF) + filler + b"\x00"


def build_append(nonce, payload_size, exp_type=EXP_TYPE_STORAGE, stream_id=0, gsn=None, ptype=TYPE_APPEND_PRE):
    """gsn=None: the switch assigns it (all switch-owned fields 0). gsn=int: direct-to-storage test, client picks the key."""
    upper, lower = ((gsn >> 32) & 0xFFFFFFFF, gsn & 0xFFFFFFFF) if gsn is not None else (0, 0)
    payload = make_payload(nonce, payload_size)
    hdr = RingType(type=ptype) / Append(stream_id=stream_id, upper_g_idx=upper, lower_g_idx=lower,
                                         exp_type=exp_type, payload_size=payload_size & 0xFFFF) / Canary()
    return bytes(hdr) + payload


def build_read(gsn, recv_port, nonce16=0, stream_id=0):
    hdr = RingType(type=TYPE_READ) / Read(nonce=nonce16 & 0xFFFF, stream_id=stream_id, g_idx=gsn,
                                          recv_port=recv_port & 0xFFFF) / Canary()
    return bytes(hdr)


def parse(data):
    """bytes -> dict. Never raises; 'error' is set when the packet is not a valid ring packet."""
    out = {"len": len(data), "error": None}
    if len(data) < RING_LEN:
        out["error"] = "shorter than ring_type"
        return out
    ptype = struct.unpack("!H", data[:2])[0]
    out["type"] = ptype
    out["type_name"] = TYPE_NAMES.get(ptype, "0x%04x" % ptype)
    if ptype in APPEND_TYPES:
        if len(data) < APPEND_PAYLOAD_OFF:
            out["error"] = "append shorter than %d B" % APPEND_PAYLOAD_OFF
            return out
        pkt = RingType(data)
        a = pkt[Append]
        out.update(stream_id=a.stream_id, gsn=(a.upper_g_idx << 32) | a.lower_g_idx, local_seq_cntr=a.local_seq_cntr,
                   exp_type=a.exp_type, seq_recirc=a.seq_recirc, cntrl_pkt_it=a.cntrl_pkt_it,
                   payload_size=a.payload_size, shard_id=pkt.shard_id)
        out["canary_ok"] = data[APPEND_PAYLOAD_OFF - 1] == CANARY
        out["payload"] = data[APPEND_PAYLOAD_OFF:]
    elif ptype in READ_TYPES:
        if len(data) < READ_PAYLOAD_OFF:
            out["error"] = "read shorter than %d B" % READ_PAYLOAD_OFF
            return out
        r = RingType(data)[Read]
        out.update(gsn=r.g_idx, nonce16=r.nonce, payload_size=r.payload_size, recv_port=r.recv_port,
                   ring_view=r.ring_view, stream_id=r.stream_id)
        out["canary_ok"] = data[READ_PAYLOAD_OFF - 1] == CANARY
        out["payload"] = data[READ_PAYLOAD_OFF:]
    else:
        out["error"] = "unknown type 0x%04x" % ptype
        return out
    p = out["payload"]
    out["nonce"] = struct.unpack("!I", p[:NONCE_BYTES])[0] if len(p) >= NONCE_BYTES else None
    return out


def describe(d):
    if d.get("error"):
        return "BAD (%s) len=%d" % (d["error"], d["len"])
    s = "%s gsn=%d canary=%s payload=%dB nonce=%s" % (d["type_name"], d.get("gsn", -1), "ok" if d.get("canary_ok") else "BAD",
                                                      len(d.get("payload", b"")), d.get("nonce"))
    if d["type"] in APPEND_TYPES:
        s += " exp_type=%d seq_recirc=%d shard=%d" % (d["exp_type"], d["seq_recirc"], d["shard_id"])
    return s


# ---------------------------------------------------------------------------------------------------------------
# 4. HELPERS
# ---------------------------------------------------------------------------------------------------------------
def hostport(s, default_port=None):
    if ":" in s:
        h, p = s.rsplit(":", 1)
        return h, int(p)
    if default_port is None:
        sys.exit("expected IP:PORT, got %r" % s)
    return s, default_port


def open_socket(bind_ip, port):
    sk = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sk.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sk.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)
    sk.bind((bind_ip, port))
    return sk


def wait_for(sk, want, timeout):
    """Receive until want(parsed) is true or timeout. Returns (parsed or None, list of other packets seen)."""
    deadline = time.monotonic() + timeout
    others = []
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            return None, others
        r, _, _ = select.select([sk], [], [], left)
        if not r:
            return None, others
        data, src = sk.recvfrom(MAX_UDP)
        d = parse(data)
        d["src"] = "%s:%d" % src
        if want(d):
            return d, others
        others.append(d)


def pct(vals, p):
    if not vals:
        return float("nan")
    s = sorted(vals)
    k = max(0, min(len(s) - 1, int(-(-p / 100.0 * len(s) // 1)) - 1))   # nearest rank, same as measure.cpp
    return s[k]


# ---------------------------------------------------------------------------------------------------------------
# 5. STORAGE STAND-IN (same rules as the patched C++ append_server / read_server)
# ---------------------------------------------------------------------------------------------------------------
class Storage:
    def __init__(self, truncate_ack=False, verbose=False):
        self.store = {}
        self.truncate_ack = truncate_ack
        self.verbose = verbose
        self.c = dict(appends=0, stored=0, dup_same=0, dup_conflict_noack=0, reads=0, read_hits=0, read_misses=0,
                      bad=0, other=0)

    def handle(self, data):
        """bytes in -> bytes to send back (or None)."""
        d = parse(data)
        if d.get("error") or not d.get("canary_ok", False):
            self.c["bad"] += 1
            if self.verbose:
                print("  storage: dropped %s" % describe(d))
            return None
        if d["type"] in APPEND_TYPES:
            self.c["appends"] += 1
            gsn, entry = d["gsn"], d["payload"]
            if gsn not in self.store:
                self.store[gsn] = entry
                self.c["stored"] += 1
            elif self.store[gsn] == entry:
                self.c["dup_same"] += 1                       # retransmission: ack again
            else:
                self.c["dup_conflict_noack"] += 1             # different bytes under a taken GSN: NO ack
                if self.verbose:
                    print("  storage: CONFLICT on gsn %d, not acked" % gsn)
                return None
            out = bytearray(data)
            out[0:2] = struct.pack("!H", TYPE_APPEND_RESP)
            if self.truncate_ack:
                out = out[:APPEND_PAYLOAD_OFF + NONCE_BYTES]
            if self.verbose:
                print("  storage: append %s -> ack" % describe(d))
            return bytes(out)
        if d["type"] == TYPE_READ:
            self.c["reads"] += 1
            entry = self.store.get(d["gsn"])
            if entry is None:
                self.c["read_misses"] += 1
                entry = b""
            else:
                self.c["read_hits"] += 1
            hdr = bytearray(data[:READ_PAYLOAD_OFF])
            hdr[0:2] = struct.pack("!H", TYPE_READ_RESP)
            hdr[RING_LEN + 2:RING_LEN + 6] = struct.pack("!I", len(entry))   # read.payload_size
            if self.verbose:
                print("  storage: read gsn %d -> %s" % (d["gsn"], "%d B" % len(entry) if entry else "MISS"))
            return bytes(hdr) + entry
        self.c["other"] += 1
        return None


def cmd_storage(a):
    ip, port = hostport(a.bind)
    sk = open_socket(ip, port)
    st = Storage(truncate_ack=a.truncate_ack, verbose=a.verbose)
    print("storage stand-in on %s:%d (Ctrl-C to stop and print counters)" % (ip, port))
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))  # kill/timeout also prints counters
    t_last = time.time()
    t_end = time.time() + a.duration if a.duration else None
    sk.settimeout(0.5)
    try:
        while t_end is None or time.time() < t_end:
            try:
                data, src = sk.recvfrom(MAX_UDP)
            except socket.timeout:
                continue
            reply = st.handle(data)
            if reply is not None:
                sk.sendto(reply, src)                         # reply to the sender = the client, routed via the switch
            if a.stats_every and time.time() - t_last >= a.stats_every:
                print("  counters: %s" % st.c)
                t_last = time.time()
    except KeyboardInterrupt:
        pass
    print("STORAGE COUNTERS %s" % json.dumps(st.c), flush=True)
    # Same lines as the C++ storage server prints at exit, so cluster_orchestration.py parses the stand-in unchanged
    print("Storage server counter: %d" % st.c["appends"])
    print("Storage bad pkts: %d, unsent acks: 0" % st.c["bad"])
    print("Read server counter: %d" % st.c["reads"])
    print("Read bad pkts: 0, unsent resps: 0, misses: %d, truncated: 0" % st.c["read_misses"], flush=True)


# ---------------------------------------------------------------------------------------------------------------
# 6. CLIENT: APPEND
# ---------------------------------------------------------------------------------------------------------------
def cmd_append(a):
    ip, port = hostport(a.dst)
    sk = open_socket(a.bind_ip, a.src_port)
    lat, acked, records, strays, timeouts = [], 0, [], 0, 0
    base_nonce = a.nonce_base if a.nonce_base is not None else (int(time.time() * 1000) & 0x7FFFFFFF)
    t_start = time.monotonic()
    t_end = t_start + a.duration if a.duration else None
    sent = 0
    for i in (itertools.count() if t_end else range(a.n)):
        if t_end is not None and time.monotonic() >= t_end:
            break
        sent += 1
        nonce = (base_nonce + i) & 0xFFFFFFFF
        gsn = ((a.client_id << 32) | nonce) if a.direct else None
        pkt = build_append(nonce, a.payload_size, a.exp_type, a.stream_id, gsn=gsn)
        t0 = time.monotonic()
        sk.sendto(pkt, (ip, port))
        d, others = wait_for(sk, lambda x: x.get("type") == TYPE_APPEND_RESP and x.get("nonce") == nonce, a.timeout)
        strays += len(others)
        for o in others:
            if a.verbose:
                print("  stray: %s from %s" % (describe(o), o.get("src")))
        if d is None:
            timeouts += 1
            print("append %d nonce=%d: TIMEOUT after %.1fs" % (i, nonce, a.timeout))
            continue
        us = (time.monotonic() - t0) * 1e6
        lat.append(us)
        acked += 1
        records.append({"nonce": nonce, "gsn": d["gsn"], "payload_size": a.payload_size, "latency_us": round(us, 1)})
        if a.verbose or (a.n <= 20 and not a.duration):
            print("append %d: %s from %s  %.1f us%s" % (i, describe(d), d["src"], us, "" if d["canary_ok"] else "  <-- CANARY BAD"))
        if a.gap:
            time.sleep(a.gap)
    gsns = [r["gsn"] for r in records]
    dup = len(gsns) - len(set(gsns))
    mono = all(x < y for x, y in zip(gsns, gsns[1:]))
    elapsed = time.monotonic() - t_start
    print("\nAPPEND SUMMARY sent=%d acked=%d timeouts=%d strays=%d unique_gsn=%d duplicate_gsn=%d increasing=%s zero_gsn=%d"
          % (sent, acked, timeouts, strays, len(set(gsns)), dup, mono, gsns.count(0)))
    if lat:
        print("latency us: min %.1f p50 %.1f p99 %.1f max %.1f" % (min(lat), pct(lat, 50), pct(lat, 99), max(lat)))
    if a.save:
        with open(a.save, "w") as f:
            json.dump({"dst": a.dst, "direct": a.direct, "appends": records}, f, indent=1)
        print("saved %d acked appends -> %s" % (len(records), a.save))
    if a.json_out:                                     # same fields as measure.cpp's Stats JSON
        q = [pct(lat, p) for p in range(0, 101)] if lat else []
        with open(a.json_out, "w") as f:
            json.dump({"avg_latency": (sum(lat) / len(lat) / 1000.0) if lat else 0.0, "throughput": acked / elapsed if elapsed else 0.0,
                       "sub_lat": 0, "batch_size": 1, "batch_on": False, "num_ops": acked, "thread_id": 0,
                       "client_ip": a.bind_ip, "lat_samples": len(lat),
                       "min_latency_us": min(lat) if lat else 0.0, "p50_latency_us": pct(lat, 50) if lat else 0.0,
                       "p90_latency_us": pct(lat, 90) if lat else 0.0, "p99_latency_us": pct(lat, 99) if lat else 0.0,
                       "p999_latency_us": pct(lat, 99.9) if lat else 0.0, "max_latency_us": max(lat) if lat else 0.0,
                       "lat_quantiles_us": q, "timeouts": timeouts, "source": "pringles_pkt.py"}, f, indent=1)
        print("wrote %s" % a.json_out)
    if gsns.count(0) and not a.direct:
        print("WARNING: GSN 0 came back: the switch did not sequence these (wrong type/exp_type, or no switch in the path?)")
    sys.exit(0 if acked == sent else 1)


# ---------------------------------------------------------------------------------------------------------------
# 7. CLIENT: READ
# ---------------------------------------------------------------------------------------------------------------
def cmd_read(a):
    ports = [int(p) for p in a.ports.split(",")]
    sk = open_socket(a.bind_ip, a.src_port)
    expect = {}
    if a.from_file:
        with open(a.from_file) as f:
            for r in json.load(f)["appends"]:
                expect[r["gsn"]] = make_payload(r["nonce"], r["payload_size"])
    gsns = [int(g) for g in a.gsns.split(",")] if a.gsns else sorted(expect)
    if not gsns:
        sys.exit("nothing to read: give --gsns or --from appends.json")
    ok = miss = wrong = timeouts = fallbacks = 0
    lat = []
    for i, gsn in enumerate(gsns):
        first = gsn % len(ports)                              # decision 0.4: replica = GSN mod #replicas, then the next ones
        order = [ports[(first + k) % len(ports)] for k in range(len(ports))] if a.fallback else [ports[first]]
        got = None
        t0 = time.monotonic()
        for k, port in enumerate(order):
            sk.sendto(build_read(gsn, a.src_port, nonce16=i), (a.dst, port))
            d, _ = wait_for(sk, lambda x, g=gsn: x.get("type") == TYPE_READ_RESP and x.get("gsn") == g, a.timeout)
            if d is None:
                timeouts += 1
                if a.verbose:
                    print("  gsn %d port %d: timeout" % (gsn, port))
                continue
            if len(d["payload"]) == 0:                        # miss on this replica
                if a.verbose:
                    print("  gsn %d port %d: miss" % (gsn, port))
                continue
            got = (d, port, k)
            break
        if got is None:
            miss += 1
            print("read gsn %d: NOT FOUND on %s" % (gsn, order))
            continue
        d, port, k = got
        us = (time.monotonic() - t0) * 1e6
        lat.append(us)
        fallbacks += 1 if k else 0
        want = expect.get(gsn)
        good = (want is None) or (d["payload"] == want)
        if good:
            ok += 1
        else:
            wrong += 1
        if a.verbose or len(gsns) <= 20 or not good:
            print("read gsn %d: port %d %s %.1f us%s" % (gsn, port, describe(d), us,
                                                        "" if want is None else (" payload OK" if good else " PAYLOAD MISMATCH")))
    print("\nREAD SUMMARY reads=%d ok=%d not_found=%d payload_mismatch=%d timeouts=%d fallbacks_used=%d"
          % (len(gsns), ok, miss, wrong, timeouts, fallbacks))
    if lat:
        print("latency us: min %.1f p50 %.1f p99 %.1f max %.1f" % (min(lat), pct(lat, 50), pct(lat, 99), max(lat)))
    sys.exit(0 if ok == len(gsns) else 1)


# ---------------------------------------------------------------------------------------------------------------
# 8. SNIFF
# ---------------------------------------------------------------------------------------------------------------
def cmd_sniff(a):
    from scapy.all import sniff, UDP, IP
    flt = "udp" + (" and port %d" % a.port if a.port else "")

    def show(p):
        if UDP not in p:
            return
        raw = bytes(p[UDP].payload)
        d = parse(raw)
        if d.get("error") and not a.all:
            return
        print("%s %s:%d -> %s:%d udp_chksum=0x%04x  %s" % (time.strftime("%H:%M:%S"), p[IP].src, p[UDP].sport, p[IP].dst,
                                                          p[UDP].dport, p[UDP].chksum or 0, describe(d)))
    print("sniffing %s (%s), Ctrl-C to stop" % (a.iface, flt))
    sniff(iface=a.iface, filter=flt, prn=show, store=False, count=a.count)


# ---------------------------------------------------------------------------------------------------------------
# 9. SELFTEST (offline)
# ---------------------------------------------------------------------------------------------------------------
def cmd_selftest(a):
    fails = 0

    def check(name, cond):
        nonlocal fails
        print("%-60s %s" % (name, "ok" if cond else "FAIL"))
        fails += 0 if cond else 1

    check("ring_type is 8 B", len(RingType()) == RING_LEN)
    check("append is 26 B", len(Append()) == APPEND_LEN)
    check("read is 22 B", len(Read()) == READ_LEN)
    p = build_append(0xDEADBEEF, 33, gsn=(7 << 32) | 9)
    d = parse(p)
    check("append total = 35 + 33 + 1", len(p) == APPEND_PAYLOAD_OFF + 33 + 1)
    check("append canary at byte 34", p[34] == CANARY and d["canary_ok"])
    check("append gsn round trip (64-bit)", d["gsn"] == (7 << 32) | 9)
    check("append nonce in payload[0..3]", d["nonce"] == 0xDEADBEEF)
    check("append type PRE / exp_type 3", d["type"] == TYPE_APPEND_PRE and d["exp_type"] == 3)
    r = parse(build_read(123456789012, 6000, 5))
    check("read gsn round trip / canary at byte 30", r["gsn"] == 123456789012 and r["canary_ok"])

    st = Storage()
    ack = parse(st.handle(p))
    check("storage acks a new append as APPEND_RESP", ack["type"] == TYPE_APPEND_RESP and ack["nonce"] == 0xDEADBEEF)
    check("storage re-acks an identical duplicate", st.handle(p) is not None and st.c["dup_same"] == 1)
    check("storage does NOT ack a conflicting duplicate", st.handle(build_append(1, 33, gsn=(7 << 32) | 9)) is None)
    rr = parse(st.handle(build_read((7 << 32) | 9, 6000)))
    check("storage read returns the stored payload", rr["type"] == TYPE_READ_RESP and rr["payload"] == make_payload(0xDEADBEEF, 33))
    check("storage read sets read.payload_size", rr["payload_size"] == 34)
    check("storage read miss returns empty payload", parse(st.handle(build_read(42, 6000)))["payload"] == b"")
    check("storage drops a bad canary", st.handle(p[:34] + b"\x00" + p[35:]) is None)

    # End to end over loopback: storage thread + the real append/read commands
    port = 47001
    sk = open_socket("127.0.0.1", port)
    st2 = Storage()
    stop = threading.Event()

    def serve():
        sk.settimeout(0.2)
        while not stop.is_set():
            try:
                data, src = sk.recvfrom(MAX_UDP)
            except socket.timeout:
                continue
            rep = st2.handle(data)
            if rep is not None:
                sk.sendto(rep, src)
    th = threading.Thread(target=serve, daemon=True)
    th.start()
    save = "/tmp/pringles_selftest_appends.json"
    for argv, name in ((["append", "--dst", "127.0.0.1:%d" % port, "--src-port", "47002", "-n", "50", "--direct",
                         "--save", save, "--timeout", "1"], "loopback: 50 direct appends acked"),
                       (["read", "--dst", "127.0.0.1", "--ports", str(port), "--src-port", "47003", "--from", save,
                         "--timeout", "1"], "loopback: 50 reads return the right payload")):
        try:
            main(argv, quiet=True)
            code = 0
        except SystemExit as e:
            code = e.code
        check(name, code == 0)
    stop.set()
    th.join()
    print("\nSELFTEST %s" % ("PASSED" if fails == 0 else "FAILED (%d)" % fails))
    sys.exit(1 if fails else 0)


# ---------------------------------------------------------------------------------------------------------------
# 10. CLI
# ---------------------------------------------------------------------------------------------------------------
def main(argv=None, quiet=False):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("storage", help="emulated storage server")
    s.add_argument("--bind", required=True, help="IP:PORT to listen on (the VIP and this replica's port)")
    s.add_argument("--truncate-ack", action="store_true", help="ack = headers + canary + nonce only")
    s.add_argument("--stats-every", type=float, default=0, help="print counters every N s")
    s.add_argument("--duration", type=float, default=0, help="exit after N s (0 = run until Ctrl-C / SIGTERM)")
    s.add_argument("-v", "--verbose", action="store_true")

    p = sub.add_parser("append", help="closed-loop appends")
    p.add_argument("--dst", required=True, help="IP:PORT the client sends to (VIP:port)")
    p.add_argument("--bind-ip", default="0.0.0.0")
    p.add_argument("--src-port", type=int, default=6001, help="local port; responses come back here")
    p.add_argument("-n", type=int, default=1)
    p.add_argument("--payload-size", type=int, default=33)
    p.add_argument("--exp-type", type=int, default=EXP_TYPE_STORAGE)
    p.add_argument("--stream-id", type=int, default=0)
    p.add_argument("--timeout", type=float, default=1.0)
    p.add_argument("--gap", type=float, default=0.0, help="sleep between appends (s)")
    p.add_argument("--direct", action="store_true", help="no switch: the client sets the GSN itself (client-id<<32 | nonce)")
    p.add_argument("--client-id", type=int, default=1)
    p.add_argument("--nonce-base", type=int, default=None)
    p.add_argument("--save", default="appends.json", help="where to save acked (nonce, gsn) pairs ('' = don't)")
    p.add_argument("--duration", type=float, default=0, help="append for N s instead of -n appends")
    p.add_argument("--json-out", default="", help="write a Stats-style JSON (same fields as measure.cpp) for cluster_orchestration.py")
    p.add_argument("-v", "--verbose", action="store_true")

    r = sub.add_parser("read", help="point reads with replica fallback")
    r.add_argument("--dst", required=True, help="IP the reads go to (the VIP)")
    r.add_argument("--ports", required=True, help="replica ports, comma separated, in replica order")
    r.add_argument("--bind-ip", default="0.0.0.0")
    r.add_argument("--src-port", type=int, default=6002)
    r.add_argument("--from", dest="from_file", help="appends.json from the append command (enables payload checks)")
    r.add_argument("--gsns", help="comma separated GSNs (instead of --from)")
    r.add_argument("--no-fallback", dest="fallback", action="store_false", help="only ask replica GSN mod #ports")
    r.add_argument("--timeout", type=float, default=1.0)
    r.add_argument("-v", "--verbose", action="store_true")

    n = sub.add_parser("sniff", help="decode ring packets on an interface (root)")
    n.add_argument("--iface", required=True)
    n.add_argument("--port", type=int, default=0)
    n.add_argument("--count", type=int, default=0)
    n.add_argument("--all", action="store_true", help="also print UDP packets that are not ring packets")

    sub.add_parser("selftest", help="offline checks, no network needed")
    a = ap.parse_args(argv)
    if quiet and a.cmd in ("append", "read"):
        a.verbose = False
        devnull = open(os.devnull, "w")
        old, sys.stdout = sys.stdout, devnull
        try:
            return {"append": cmd_append, "read": cmd_read}[a.cmd](a)
        finally:
            sys.stdout = old
            devnull.close()
    return {"storage": cmd_storage, "append": cmd_append, "read": cmd_read, "sniff": cmd_sniff, "selftest": cmd_selftest}[a.cmd](a)


if __name__ == "__main__":
    main()
