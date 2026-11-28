/*
 * Contains custom network headers required by certain logging
 * systems. Many use the standard UDP headers, but some require custom
 * headers with custom information.
 */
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
struct __attribute__((packed)) ring_type {
    uint16_t type;
    uint16_t shard_id;
    uint16_t pipe_ts;
    uint16_t start_ts;
};


// Append request - from client
struct __attribute__((packed)) ring_append_entry {
    uint32_t stream_id;
    uint32_t upper_g_idx; 
    uint32_t lower_g_idx; 
    uint32_t local_seq_cntr;
    uint32_t cntrl_pkt_it;
    uint8_t exp_type;
    uint8_t seq_recirc;
    uint32_t start_ts;
    uint16_t payload_size;
};

// Read request - from client
struct __attribute__((packed)) ring_read_entry {
    uint32_t stream_id;
    uint32_t upper_g_idx; 
    uint32_t lower_g_idx; 
    uint8_t exp_type;
    uint32_t start_ts;
    uint16_t payload_size;
};

// Subscribe 
struct __attribute__((packed)) ring_subscribe_entry {
    uint32_t g_idx;
    uint32_t stream_id;
};

// Tail requests
struct __attribute__((packed)) ring_tail_req {
    uint8_t hops;
    uint8_t start_switch_id;
    uint32_t upper_tail_seq_no;
    uint32_t lower_tail_seq_no;
};

// Canary
struct __attribute__((packed)) canary {
    uint8_t magic; // Will be defined as P4 Canary value
};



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
