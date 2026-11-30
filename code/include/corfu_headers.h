#pragma once

#include <memory>
#include <cstdint>

/*New ethernet header types*/
#define CORFU_APPEND_PROTO_TYPE 1
#define CORFU_READ_PROTO_TYPE 2
#define CORFU_TRIM_PROTO_TYPE 3
#define CORFU_SEAL_PROTO_TYPE 4
#define CORFU_GETTOKEN_PROTO_TYPE 5

#define CORFU_ACK_PROTO_TYPE 6
#define CORFU_SEALED_PROTO_TYPE 7
#define CORFU_UNWRITTEN_PROTO_TYPE 8 // error type
#define CORFU_WRITTEN_PROTO_TYPE 9 // error type
#define CORFU_STORE_READ_PROTO_TYPE 10
#define CORFU_DELETED_PROTO_TYPE 11 // error type
#define CORFU_ERR_SEALED_PROTO_TYPE 12 // error type

#define CORFU_GETTOKEN_REPLY_PROTO_TYPE 13

// packet headers
struct corfu_cli_header {
    uint16_t proto_type;
    uint32_t client_ip;
    uint32_t thread_id;
    uint16_t recv_port;
    uint32_t req_id;
};

struct corfu_seq_header {
    uint16_t proto_type;
    uint32_t req_id;
};

struct corfu_storage_header {
    uint16_t proto_type;
    uint32_t req_id;
};

// client packet headers:
struct corfu_append {
    uint32_t log_idx;
    uint32_t curr_epoch;
    uint32_t entry_size;
};

struct corfu_read {
    uint32_t log_idx;
    uint32_t curr_epoch;
};

struct corfu_trim {
    uint32_t log_idx;
};

struct corfu_seal {
    uint32_t curr_epoch;
};

// sequencer packet headers:
struct corfu_gettoken_reply {
    uint32_t log_idx;
};

// storage packet headers:
struct corfu_seal_reply {
    int32_t ssid;
    uint32_t sealed_epoch; // s_epoch
    uint32_t highest_addr; // the mark
};

struct corfu_read_reply {
    uint32_t entry_size;
};

// auxiliary stuff
struct corfu_projection_layout {
    uint32_t epoch;
    uint32_t num_extents;
    uint32_t num_machines_per_extent;
    uint32_t num_storage_ips;
};

struct corfu_extent_layout {
    uint32_t range_start;
    uint32_t range_end;
    uint32_t num_rep_sets;
};

struct ReconfigChanges {
    std::vector<uint64_t> remove_ssids;       // failed or decommissioned storage server IDs
    std::vector<std::string> add_storage_ips; // optional new/replacement server IPs to add
    bool add_new_extent = true;               // open a new writable extent past the sealed tail
};

inline size_t get_corfu_read_reply_size() {
    return sizeof(struct corfu_read_reply);
}

inline size_t get_corfu_extent_layout_size() {
    return sizeof(struct corfu_extent_layout);
}

inline size_t get_corfu_gettoken_reply_size() {
    return sizeof(struct corfu_gettoken_reply);
}

inline size_t get_corfu_seal_reply_size() {
    return sizeof(struct corfu_seal_reply);
}

inline size_t get_corfu_cli_header_size() {
    return sizeof(struct corfu_cli_header);
}

inline size_t get_corfu_append_header_size() {
    return sizeof(struct corfu_append);
}

inline size_t get_corfu_read_header_size() {
    return sizeof(struct corfu_read);
}

inline size_t get_corfu_trim_header_size() {
    return sizeof(struct corfu_trim);
}

inline size_t get_corfu_seal_header_size() {
    return sizeof(struct corfu_seal);
}

inline size_t get_corfu_seq_header_size() {
    return sizeof(struct corfu_seq_header);
}

inline size_t get_corfu_storage_header_size() {
    return sizeof(struct corfu_storage_header);
}

inline size_t get_corfu_layout_header_size() {
    return sizeof(struct corfu_projection_layout);
}