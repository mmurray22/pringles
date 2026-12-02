/*
 * Contains custom network headers required by certain logging
 * systems. Many use the standard UDP headers, but some require custom
 * headers with custom information.
 *
 * CHANGE Dec 1: every struct below now matches the P4 wire format in
 * code/p4/common/64_bit_headers.p4 (the authoritative layout), and a
 * static_assert per struct stops the build if they ever drift apart again.
 * All multi-byte fields are big-endian on the wire (ntohs / ntohl / be64toh).
 */
#pragma once // ADDED Dec 1
#include <memory>
#include <cstdint>

/*New ethernet header types*/
#define ETH_CLI_SEQ 0x1414
#define ETH_APPEND_PRE 0x0863
#define ETH_APPEND_REQ 0x0860
#define ETH_APPEND_RESP 0x861
#define ETH_READ_REQ 0x870
#define ETH_READ_RESP 0x871
#define ETH_SUBSCRIBE_ENTRY 0x850
#define ETH_TAIL_REQ 0x840
#define ETH_TAIL_RESP 0x841

#define P4_CANARY 0xA5
#define P4_EXP_TYPE_STORAGE 3
#define P4_EXP_TYPE_STREAM 3

#define ETH_APPEND_STREAM_REQ 0x0760
#define ETH_APPEND_STREAM_RESP 0x761
#define ETH_READ_STREAM_REQ 0x770
#define ETH_READ_STREAM_RESP 0x771
#define ETH_SUBSCRIBE_STREAM_ENTRY 0x750

// The type indicator header
// REQUIRED FOR ALL PACKETS
// P4: ring_type_t (8 B)
struct __attribute__((packed)) ring_type {
    uint16_t type;
    uint16_t shard_id;
    uint16_t pipe_ts;
    uint16_t start_ts;
};


// Append request - from client
// P4: append_entry_t (26 B). Followed on the wire by the 1-byte canary, then the payload (offset 35).
struct __attribute__((packed)) ring_append_entry {
    uint32_t stream_id;
    uint32_t upper_g_idx; 
    uint32_t lower_g_idx; 
    uint32_t local_seq_cntr;
    // REMOVED: uint32_t cntrl_pkt_it;
    uint16_t cntrl_pkt_it; // CHANGE Dec 1: bit<16> in the P4 (the 32-bit version shifted every later field by 2 bytes)
    uint8_t exp_type;
    uint8_t seq_recirc;
    uint32_t start_ts;
    uint16_t payload_size;
};

// Read request - from client
// P4: read_entry_t (22 B). Followed on the wire by the 1-byte canary, then the payload (offset 31).
struct __attribute__((packed)) ring_read_entry { // CHANGE Dec 1: field order and widths from the P4
    uint16_t nonce;
    uint32_t payload_size;
    uint32_t stream_id;
    uint64_t g_idx;      // one 64-bit field on the wire: use be64toh() / htobe64()
    uint16_t ring_view;  // set by the switches
    uint16_t recv_port;  // set by the switches
};

// Subscribe
// P4: subscribe_req_t (12 B)
struct __attribute__((packed)) ring_subscribe_entry {
    uint32_t g_idx;
    uint32_t stream_id;
    uint16_t recv_port;      // ADDED Dec 1: present in the P4
    uint16_t subscribe_port; // ADDED Dec 1: present in the P4
};

// Tail requests
// P4: tail_req_t (14 B)
struct __attribute__((packed)) ring_tail_req {
    uint16_t nonce;          // ADDED Dec 1: first field in the P4
    uint8_t hops;
    uint8_t start_switch_id;
    uint32_t upper_tail_seq_no;
    uint32_t lower_tail_seq_no;
    uint16_t recv_port;      // ADDED Dec 1: last field in the P4
};

// Canary
// P4: canary_t (1 B)
struct __attribute__((packed)) canary {
    uint8_t magic; // Will be defined as P4 Canary value
};

// ADDED Dec 1: compile-time checks against the P4 wire sizes (64_bit_headers.p4)
static_assert(sizeof(struct ring_type) == 8, "ring_type must match P4 ring_type_t (8 B)");
static_assert(sizeof(struct ring_append_entry) == 26, "ring_append_entry must match P4 append_entry_t (26 B)");
static_assert(sizeof(struct ring_read_entry) == 22, "ring_read_entry must match P4 read_entry_t (22 B)");
static_assert(sizeof(struct ring_subscribe_entry) == 12, "ring_subscribe_entry must match P4 subscribe_req_t (12 B)");
static_assert(sizeof(struct ring_tail_req) == 14, "ring_tail_req must match P4 tail_req_t (14 B)");
static_assert(sizeof(struct canary) == 1, "canary must be 1 B");


inline size_t get_ring_append_size() {
    return sizeof(struct ring_append_entry);
}

inline size_t get_ring_type_size() {
    return sizeof(struct ring_type);
}

inline size_t get_ring_read_size() {
    return sizeof(struct ring_read_entry);
}

inline size_t get_ring_subscribe_size() {
    return sizeof(struct ring_subscribe_entry);
}

inline size_t get_ring_tail_size() {
    return sizeof(struct ring_tail_req);
}
