#include "pringles_storage.h"
#include "spdlog/spdlog.h"
#include "ringclient.pb.h"
#include "ring_headers.h"
#include "yaml-cpp/yaml.h"
#include "utils.h"

#include <errno.h>
#include <numeric>
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>
#include <netinet/if_ether.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <net/if.h>
#include <net/ethernet.h>
#include <sys/ioctl.h>
#include <linux/ip.h>
#include <linux/if_packet.h>
#include <sys/epoll.h>
#include <unistd.h>
#include <iostream>
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <fcntl.h>
#include <stdexcept>
#include <cstring>
#include <sched.h>

LogStorage::LogStorage(std::string input_file, uint64_t storage_id) {
    spdlog::critical("Pringles Storage is starting!");
    YAML::Node config = YAML::LoadFile(input_file);
    
    // Shards
    this->shard_id = get_shard_id(config);
    this->use_shards = get_use_shards(config);

    // Streams
    this->use_streams = get_use_streams(config);

    // Create network
    /*this->net = std::make_shared<Network>(std::to_string(get_send_port(config)), 
                                   get_stor_receive_port(config),
				   get_socket_type(config),
                                   get_log_level(config),
				   get_batch_size(config), 
				   get_batch_on(config),
				   get_batch_timeout(config),
				   get_interface(config),
				   get_self_ip(config),
				   get_multicast_addr(config),
				   use_shards,
				   false); */
    
    this->num_append_stor_threads = get_append_store_threads(config);
    //this->num_read_stor_threads = get_read_store_threads(config);
    for (uint64_t i = 0; i < num_append_stor_threads; i++) {
	std::unique_ptr<Network> append_net = std::make_unique<Network>( 
				   get_socket_type(config),
                                   get_log_level(config),
				   get_batch_size(config), 
				   get_batch_on(config),
				   get_batch_timeout(config),
				   get_interface(config),
				   get_self_ip(config));
        append_stor_threads.emplace_back(std::thread(&LogStorage::append_server, this, std::stoi(get_stor_receive_port(config)), std::move(append_net)));
    }
    /*for (uint64_t i = 0; i < num_read_stor_threads; i++) {
	std::unique_ptr<Network> read_net = std::make_unique<Network>( 
				   get_socket_type(config),
                                   get_log_level(config),
				   get_batch_size(config), 
				   get_batch_on(config),
				   get_batch_timeout(config),
				   get_interface(config),
				   get_self_ip(config));
        read_stor_threads.emplace_back(std::thread(&LogStorage::read_server, this, std::stoi(get_stor_receive_port(config)), std::move(read_net)));
    }*/

    // Initialize storage server identity variables

    this->shard_switch_id = get_shard_switch_id(config);
    this->view_num = 1;
    this->max_duration = get_experiment_duration(config);
    this->ssid = storage_id;
    this->use_switch = get_use_switch(config);
    set_spdlog_level(get_log_level(config));

    // Routing
    this->use_switch = get_use_switch(config);
    this->switch_mac = get_switch_mac(config);
    this->switch_ip = get_switch_ip(config);
    this->switch_recv_port = get_switch_receive_port(config);

    // Thread
    //recv_thread = std::thread(&LogStorage::receiver, this);
    //append_thread = std::thread(&LogStorage::append_server, this);
    this->append_cntr = 0;
    spdlog::critical("Done with the constructor!");
}

LogStorage::~LogStorage() {
    for (uint64_t i = 0; i < append_stor_threads.size(); i++) {
        append_stor_threads[i].join();
    }

    /*recv_thread.join();
    append_req_cv.notify_all();
    read_req_cv.notify_all();
    append_thread.join();
    read_thread.join();
    net->done();*/
}

bool LogStorage::store(uint64_t idx, std::string entry) {
    tbb::concurrent_hash_map<uint64_t, std::string>::accessor accessor;
    bool insert_succ = concurrent_stor.insert(accessor, idx);
    if (insert_succ) {
        accessor->second = entry;
    }
    accessor.release();
    return insert_succ;
}

int LogStorage::store_checked(uint64_t idx, const std::string& entry) { // ADDED Dec 1
    tbb::concurrent_hash_map<uint64_t, std::string>::accessor accessor;
    if (concurrent_stor.insert(accessor, idx)) {
        accessor->second = entry;
        return 1;                                  // stored
    }
    return accessor->second == entry ? 2 : 0;      // 2 = identical duplicate (re-ack), 0 = conflict (no ack)
}

std::string LogStorage::get(uint64_t idx) {
    std::string entry = "";
    tbb::concurrent_hash_map<uint64_t, std::string>::accessor accessor;
    // 2. Attempt to find the key
    if (concurrent_stor.find(accessor, idx)) {
	entry = accessor->second;
    } else {
	spdlog::warn("Key {} not found!!!", idx);
    }
    return entry;
}

void LogStorage::change_view(uint64_t new_view_num) {
    view_num = new_view_num;
}

void LogStorage::wait_to_finish() {
    std::chrono::seconds sleep_duration(max_duration);
    std::this_thread::sleep_for(sleep_duration);
    end_thread = true;
}

#if 0
void LogStorage::receiver() {
    spdlog::critical("Storage receiver thread starting with tid = {}", gettid());
    pin_current_thread_linux(0);
    while (!end_thread) {
        char* recv_ptr = net->recv_packet();
	if (!recv_ptr) {
	    continue;
	}
	spdlog::debug("Received a packet in the storage!");
	struct ring_type* type_hdr = (struct ring_type*)recv_ptr;
	if (ntohs(type_hdr->type) == ETH_APPEND_REQ) {
	    spdlog::debug("ETH_APPEND_REQ");
            struct ring_append_entry* ring = (struct ring_append_entry*)(recv_ptr + sizeof(struct ring_type));
	    uint64_t pkt_size = ntohs(type_hdr->num_entries)*(sizeof(struct ring_type) + sizeof(struct ring_append_entry) + ntohl(ring->payload_size) + 1);
            char* pkt = (char*)std::malloc(pkt_size);
            memcpy(pkt, recv_ptr, pkt_size); 
	    append_req_q.push(pkt);
            {
	        std::unique_lock<std::mutex> lock(append_req_q_mutex);
            }
	    append_req_cv.notify_all();
	} else if (ntohs(type_hdr->type) == ETH_READ_REQ) {
	    spdlog::debug("ETH_READ_REQ");
            struct ring_read_entry* ring = (struct ring_read_entry*)(recv_ptr + sizeof(struct ring_type));
	    uint64_t pkt_size = ntohs(type_hdr->num_entries)*(sizeof(struct ring_type) + sizeof(struct ring_read_entry) + ntohl(ring->payload_size) + 1);
            char* pkt = (char*)std::malloc(pkt_size);
            memcpy(pkt, recv_ptr, pkt_size); 
	    read_req_q.push(pkt);
            {
	        std::unique_lock<std::mutex> lock(read_req_q_mutex);
            }
	    read_req_cv.notify_all();
	} else {
	    spdlog::debug("TYPE UNKNOWN: {}!!!", ntohs(type_hdr->type));
	    continue;
	}
    }
}
#endif

void LogStorage::append_server(int append_port, std::unique_ptr<Network> append_net) {
    uint64_t bad_pkts = 0;      // failed length or canary check: not stored, not acked
    uint64_t unsent_acks = 0;   // sendmmsg sent fewer than requested
    uint64_t dup_same = 0;      // ADDED Dec 1: identical duplicate, re-acked
    uint64_t conflicts = 0;     // ADDED Dec 1: same GSN, different bytes: not acked
    uint64_t append_cntr = 0;   // acks handed to sendmmsg

    spdlog::critical("APPEND SERVER thread starting with tid = {}", gettid());
    int batch_socket = append_net->setup_batch_socket(append_port);
    if (batch_socket < 0) {
        append_net->stop_batch_threads();
        return;
    }
    int rnd_send_socket = append_net->create_random_port_socket();
    if (rnd_send_socket < 0) {
        append_net->stop_batch_threads();
        return;
    }

    const size_t payload_offset = sizeof(struct ring_type) + sizeof(struct ring_append_entry) + sizeof(struct canary); // 35
    std::vector<struct mmsghdr> to_send;   // ADDED Dec 1: only the messages that get an ack
    to_send.reserve(BATCH_SIZE);

    while (!end_thread) {
        int num_received = append_net->recv_many_packets(batch_socket);  // -1 every 2 s with no traffic (SO_RCVTIMEO)
        if (num_received <= 0) {
            continue;
        }
        struct mmsghdr* msgs = append_net->get_msgs();
        struct iovec* iovecs = append_net->get_iovecs();
        to_send.clear();

        for (int i = 0; i < num_received; i++) {
            char* buf = append_net->get_buf(i);
            size_t len = msgs[i].msg_len;
            if (buf == NULL || len < payload_offset || (uint8_t)buf[payload_offset - sizeof(struct canary)] != P4_CANARY) {
                bad_pkts += 1;
                continue;                                     // never ack a malformed packet
            }
            struct ring_type* type_hdr = (struct ring_type*)buf;
            struct ring_append_entry* append_entry = (struct ring_append_entry*)(buf + sizeof(struct ring_type));
            uint64_t sequence_no = ((uint64_t)ntohl(append_entry->upper_g_idx) << 32) | (uint64_t)ntohl(append_entry->lower_g_idx);

            int st = store_checked(sequence_no, std::string(buf + payload_offset, len - payload_offset));
            if (st == 0) {
                conflicts += 1;
                continue;                                     // conflicting duplicate: no ack
            }
            if (st == 2) {
                dup_same += 1;                                // identical duplicate: ack again
            }
            max_append_idx = sequence_no;
            type_hdr->type = htons(ETH_APPEND_RESP);
            iovecs[i].iov_len = len;                          // echo exactly what arrived
            to_send.push_back(msgs[i]);                       // shallow copy: same buffer and source address
            append_cntr += 1;
        }

        if (!to_send.empty()) {
            int num_sent = sendmmsg(rnd_send_socket, to_send.data(), to_send.size(), 0);
            if (num_sent < (int)to_send.size()) {
                unsent_acks += (uint64_t)(to_send.size() - (num_sent < 0 ? 0 : num_sent));
            }
        }
        for (int i = 0; i < num_received; i++) {              // reset for the next recvmmsg
            msgs[i].msg_hdr.msg_namelen = sizeof(struct sockaddr_in);
            iovecs[i].iov_len = MAX_PACKET_SIZE;
        }
    }
    append_net->stop_batch_threads();
    close(batch_socket);
    close(rnd_send_socket);                                   // ADDED Dec 1
    spdlog::critical("Storage server counter: {}", append_cntr);
    spdlog::critical("Storage bad packets: {}, unsent acks: {}", bad_pkts, unsent_acks);
    spdlog::critical("Storage duplicates re-acked: {}, conflicts not acked: {}", dup_same, conflicts); // ADDED Dec 1
}

#if 0
void LogStorage::read_server(int read_port, std::unique_ptr<Network> append_net) {
    spdlog::critical("Network Storage Thread starting with TID = {}", gettid());
    spdlog::info("Simple Net Server, about to start with {}!", !end_thread);
    uint64_t bad_pkts = 0;
    uint64_t unsent_acks = 0;
    uint64_t misses = 0;
    uint64_t truncated = 0;
    uint64_t read_cntr = 0;

    spdlog::critical("APPEND SERVER thread starting with tid = {}", gettid());
    int batch_socket = read_net->setup_batch_socket(read_port);
    if (batch_socket < 0) {
        read_net->stop_batch_threads();
	return;
    }
    int rnd_send_socket = read_net->create_random_port_socket();
    if (rnd_send_socket < 0) {
        read_net->stop_batch_threads();
	return;
    }

    spdlog::debug("Created batch socket {}!", batch_socket);
    size_t payload_offset = sizeof(struct ring_type) + sizeof(struct ring_read_entry) + sizeof(struct canary);
    while (!end_thread) {
	int num_received = read_net->recv_many_packets(batch_socket);
	if (num_received < 0) {
	    continue;
	}
	struct mmsghdr* msgs = read_net->get_msgs();
	struct iovec* iovecs = read_net->get_iovecs();

	spdlog::debug("Received {} packets!", num_received);
	std::vector<char*> pkts_to_send;
        for (int i = 0; i < num_received; i++) {
	    char* buf = read_net->get_buf(i);
	    if (buf == NULL || msgs[i].msg_len < payload_offset || (uint8_t)buf[payload_offset - sizeof(struct canary)] != P4_CANARY) {
	        bad_pkts += 1;
		continue;
	    }
	    struct ring_type* type_hdr = (struct ring_type*)(buf);
	    type_hdr->type = htons(ETH_READ_RESP);

	    struct ring_read_entry* read_entry = (struct ring_read_entry*)(buf + sizeof(struct ring_type));
	    uint64_t sequence_no = ((uint64_t)ntohl(read_entry->upper_g_idx) << 32) | (uint64_t)ntohl(read_entry->lower_g_idx);
	    std::string entry = get(ntohl(sequence_no));
	    uint64_t reply_pkt_size = payload_offset + sizeof(entry);
	    std::unique_ptr<char[]> reply_packet = std::make_unique<char[]>(reply_pkt_size);
	    // Copy both the type header, read entry header, and payload into the reply packet buffer
	    memcpy(reply_packet.get(), recv_ptr, payload_offset);
	    memcpy(reply_packet.get() + payload_offset, entry.c_str(), sizeof(entry));
	    
	    if (msg.msg_len > 0) {
	        struct iovec* iovecs = read_net->get_iovecs();
	        iovecs[i].iov_len = msg.msg_len;
	    }
	    read_cntr += 1;
	}

	struct mmsghdr* msgs = read_net->get_msgs(); // TODO This is wrong??
	struct iovec* iovecs = read_net->get_iovecs();
	spdlog::debug("Sending the batch of processed messages out!");
        int num_sent = sendmmsg(rnd_send_socket, msgs, num_received, 0);
	if (num_sent < num_received) {
	    unsent_acks += (uint64_t)(num_received - (num_sent < 0 ? 0 : num_set))
	}
        for (int i = 0; i < num_received; i++) {
            msgs[i].msg_hdr.msg_namelen = sizeof(struct sockaddr_in);
            iovecs[i].iov_len = MAX_PACKET_SIZE;
        }
    }
    read_net->stop_batch_threads();
    close(batch_socket);
    spdlog::critical("Storage server counter: {}", read_cntr);
    spdlog::critical("Storage bad packets: {}, unsent acks: {}", bad_pkts, unsent_acks);
}
#endif

std::string LogStorage::get_quad_ip(uint32_t ip_addr) { // TODO DEDUPLICAT
    // INET_ADDRSTRLEN is a standard constant (usually 16)
    char buffer[INET_ADDRSTRLEN];
 
    // Convert the 4 bytes into a dotted-quad string
    if (inet_ntop(AF_INET, &ip_addr, buffer, INET_ADDRSTRLEN) == nullptr) {
         spdlog::critical("UH OH UNABLE TO GET DOTTED_QUAD STRING");
         return "";
    }	
    std::string client_ip(buffer);
    return client_ip;
}

