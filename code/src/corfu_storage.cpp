#include "corfu_storage.h"
#include "structs.h"
#include "spdlog/spdlog.h"
#include <chrono>
#include <algorithm>
#include <cstring>

// const uint64_t MAX_WAIT_TIME = 100;

CorfuStorage::CorfuStorage(int64_t ssid, std::string input_file)
    : ssid(ssid), s_epoch(0), mark(0), terminate(false)
{
    YAML::Node config = YAML::LoadFile(input_file);

    this->cli_ips = get_cli_ip(config);
    this->max_num_threads = get_num_client_threads(config);

    std::string multicast_ip = "";
    this->stor = StorageType(0); // NOTE: this is hardcoded to be the KV store!!

    this->send_port = get_recv_port(config);
    this->max_duration = get_experiment_duration(config);
    this->just_storage = get_just_storage(config);

    curr_idx.store(0);

    terminate = false;

    int append_req_port = std::stoi(get_stor_recv_port(config));
    if (ssid == -1) {
        append_req_port = std::stoi(get_aux_recv_port(config));
    }
    this->num_append_req_threads = get_store_append_req_threads(config);
    spdlog::debug("append req threads: {}", num_append_req_threads);
    for (uint64_t i = 0; i < num_append_req_threads; i++) {
        std::unique_ptr<Network> append_net = std::make_unique<Network>( 
            get_socket_type(config),
            get_log_level(config),
            get_batch_size(config), 
            get_batch_on(config),
            get_batch_timeout(config),
            get_interface(config),
            get_self_ip(config));
        int random_socket = append_net->create_random_port_socket();
        if (random_socket < 0) {
            append_net->stop_batch_threads();
            return;
        }
	    append_socket.push_back(random_socket);
        append_req_threads.emplace_back(std::thread(&CorfuStorage::server, this, append_req_port, std::move(append_net), i));
    }
}

CorfuStorage::~CorfuStorage() {
    terminate.store(true);
    for (auto& t : append_req_threads) {
        if (t.joinable()) {
            t.join();
        }
    }
    for (int fd : append_socket) {
        if (fd >= 0) {
            close(fd);
        }
    }
}

bool CorfuStorage::store(uint64_t idx, std::string entry) {
    if (stor == StorageType::MEM_KV) {
        KVMap::accessor acc;
        if (just_storage && ssid != -1) {
            idx = curr_idx.load();
            curr_idx.fetch_add(1);
            kv_store.insert(acc, idx);
            acc->second = std::make_pair(entry, false);
            return true;
        } else {
            if (kv_store.insert(acc, std::make_pair(idx, std::make_pair(entry, false)))) {
                return true;
            }
        }
    } else {
        spdlog::critical("Storage type is not supported!");
    }
    return false;
}

void CorfuStorage::server(int append_port, std::unique_ptr<Network> append_net, uint64_t thread_id) {
    spdlog::info("CorfuStorage server running (ssid={}, tid={})", ssid, thread_id);
    // int perf_fd;
    // perf_fd = setup_perf(gettid());
    // if (perf_fd < 0) {
    //     perror("Error opening perf event");
    //     exit(EXIT_FAILURE);
    // }

    pin_current_thread_linux(thread_id);

    // uint64_t wait_time = 10;

    int comms_socket = append_net->setup_batch_socket(append_port);
    if (comms_socket < 0) {
        append_net->stop_batch_threads();
	    return;
    }
    int send_socket = append_socket[thread_id];
    spdlog::debug("Created communication socket {}!", comms_socket);
    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    int num_received = 0;

    while (!terminate.load()) {
        char* buf = append_net->recv_packet(comms_socket);
        if (!buf) {
            continue;
        }
        spdlog::debug("got a packet");

        struct corfu_cli_header* recv_header = (struct corfu_cli_header*)buf;
        uint16_t recv_port = ntohs(recv_header->recv_port);
        uint32_t client_ip = recv_header->client_ip;
        uint32_t req_id = ntohl(recv_header->req_id);
        server_addr.sin_port = htons(recv_port);
        server_addr.sin_addr.s_addr = client_ip;
        
        switch (ntohs(recv_header->proto_type)) {
            case CORFU_APPEND_PROTO_TYPE: {
                spdlog::info("storage {} got an append req from client", ssid);

                auto* append_entry = reinterpret_cast<struct corfu_append*>(buf + sizeof(struct corfu_cli_header));
                uint32_t log_idx = ntohl(append_entry->log_idx);
                uint32_t curr_epoch = ntohl(append_entry->curr_epoch);
                uint32_t entry_size = ntohl(append_entry->entry_size);
                char* entry = buf + sizeof(struct corfu_cli_header) + sizeof(struct corfu_append);

                size_t size_of_hdr = get_corfu_storage_header_size();

                std::string existing_content;
                bool is_sealed = false;
                bool is_written = false;
                bool is_deleted = false;

                {
                    std::shared_lock<std::shared_mutex> lock(epoch_mu);

                    if (curr_epoch != s_epoch.load(std::memory_order_acquire)) {
                        is_sealed = true;
                    } else {
                        uint64_t target_idx = (just_storage && ssid != -1)
                                                ? curr_idx.fetch_add(1, std::memory_order_relaxed)
                                                : static_cast<uint64_t>(log_idx);

                        KVMap::accessor acc;
                        if (kv_store.insert(acc, target_idx)) {
                            acc->second = std::make_pair(std::string(entry, entry_size), false);
                            acc.release();

                            uint64_t next_addr = target_idx + 1;
                            uint64_t current_mark = mark.load(std::memory_order_relaxed);
                            while (next_addr > current_mark &&
                                !mark.compare_exchange_weak(current_mark, next_addr, std::memory_order_acq_rel)) {}
                        } else if (acc->second.second) {
                            is_deleted = true;
                        } else {
                            is_written = true;
                            existing_content = acc->second.first;
                        }
                    }
                } // release epoch_mu before sendto()

                auto* hdr = reinterpret_cast<struct corfu_storage_header*>(buf);
                hdr->req_id = htonl(req_id);

                if (is_sealed) {
                    hdr->proto_type = htons(CORFU_ERR_SEALED_PROTO_TYPE);
                    sendto(send_socket, hdr, size_of_hdr, 0, (struct sockaddr*)&server_addr, sizeof(server_addr));
                } else if (is_deleted) {
                    hdr->proto_type = htons(CORFU_DELETED_PROTO_TYPE);
                    sendto(send_socket, hdr, size_of_hdr, 0, (struct sockaddr*)&server_addr, sizeof(server_addr));
                } else if (is_written) {
                    hdr->proto_type = htons(CORFU_WRITTEN_PROTO_TYPE);
                    size_t size_of_reply = get_corfu_read_reply_size();
                    struct corfu_read_reply read_reply{};
                    read_reply.entry_size = htonl(static_cast<uint32_t>(existing_content.size()));

                    uint64_t out_size = size_of_hdr + size_of_reply + existing_content.size();
                    std::unique_ptr<char[]> out_packet = std::make_unique<char[]>(out_size);
                    memcpy(out_packet.get(), hdr, size_of_hdr);
                    memcpy(out_packet.get() + size_of_hdr, &read_reply, size_of_reply);
                    memcpy(out_packet.get() + size_of_hdr + size_of_reply, existing_content.data(), existing_content.size());
                    sendto(send_socket, out_packet.get(), out_size, 0, (struct sockaddr*)&server_addr, sizeof(server_addr));
                } else {
                    hdr->proto_type = htons(CORFU_ACK_PROTO_TYPE);
                    sendto(send_socket, hdr, size_of_hdr, 0, (struct sockaddr*)&server_addr, sizeof(server_addr));
                }

                num_received += 1;
                break;
            }
            case CORFU_READ_PROTO_TYPE: {
                spdlog::info("storage {} got a read req from client", ssid);
                struct corfu_read* read_entry = (struct corfu_read*)(buf + sizeof(struct corfu_cli_header));
                uint32_t log_idx = ntohl(read_entry->log_idx);
                uint32_t curr_epoch = ntohl(read_entry->curr_epoch);

                // create return packet
                size_t size_of_hdr = get_corfu_storage_header_size();
                struct corfu_storage_header* hdr = (struct corfu_storage_header*)(buf); // CHANGED: reuse buf in place
                hdr->req_id = htonl(req_id);

                uint16_t status = CORFU_STORE_READ_PROTO_TYPE;
                std::string content;

                {
                    std::shared_lock<std::shared_mutex> lock(epoch_mu);

                    if (curr_epoch != s_epoch.load(std::memory_order_acquire)) {
                        status = CORFU_ERR_SEALED_PROTO_TYPE;
                    } else {
                        KVMap::const_accessor acc;
                        if (!kv_store.find(acc, log_idx)) {
                            status = CORFU_UNWRITTEN_PROTO_TYPE;
                        } else if (acc->second.second) {
                            status = CORFU_DELETED_PROTO_TYPE;
                        } else {
                            content = acc->second.first;
                        }
                    }
                }

                hdr->proto_type = htons(status);
                if (status != CORFU_STORE_READ_PROTO_TYPE) {
                    sendto(send_socket, hdr, size_of_hdr, 0, (struct sockaddr*)&server_addr, sizeof(server_addr));
                } else {
                    size_t size_of_reply = get_corfu_read_reply_size();
                    struct corfu_read_reply read_reply{};
                    read_reply.entry_size = htonl(static_cast<uint32_t>(content.size()));

                    uint64_t out_size = size_of_hdr + size_of_reply + content.size();
                    std::unique_ptr<char[]> out_packet = std::make_unique<char[]>(out_size);
                    memcpy(out_packet.get(), hdr, size_of_hdr);
                    memcpy(out_packet.get() + size_of_hdr, &read_reply, size_of_reply);
                    memcpy(out_packet.get() + size_of_hdr + size_of_reply, content.data(), content.size());
                    sendto(send_socket, out_packet.get(), out_size, 0, (struct sockaddr*)&server_addr, sizeof(server_addr));
                }
                break;
            }
            case CORFU_TRIM_PROTO_TYPE: {
                spdlog::info("storage {} got a trim req from client", ssid);
                struct corfu_trim* trim_entry = (struct corfu_trim*)(buf + sizeof(struct corfu_cli_header));
                uint32_t log_idx = ntohl(trim_entry->log_idx);
                
                KVMap::accessor acc;
                if (kv_store.find(acc, log_idx)) {
                    acc->second.second = true;
                }

                size_t size_of_hdr = get_corfu_storage_header_size();
                struct corfu_storage_header* hdr = (struct corfu_storage_header*)(buf);
                hdr->proto_type = htons(CORFU_ACK_PROTO_TYPE);
                hdr->req_id = htonl(req_id);
                
                sendto(send_socket, buf, size_of_hdr + 1, 0, (struct sockaddr*)&server_addr, sizeof(server_addr));
                break;
            }
            case CORFU_SEAL_PROTO_TYPE: {
                spdlog::info("storage {} got a seal req from client", ssid);
                auto* seal_entry = reinterpret_cast<struct corfu_seal*>(buf + sizeof(struct corfu_cli_header));
                uint32_t new_epoch = ntohl(seal_entry->curr_epoch);

                uint32_t final_epoch = 0;
                uint64_t final_mark = 0;
                {
                    // Exclusive lock: waits for all in-flight appends/reads to finish
                    std::unique_lock<std::shared_mutex> lock(epoch_mu);

                    uint32_t cur = s_epoch.load(std::memory_order_relaxed);
                    if (new_epoch > cur) {
                        s_epoch.store(new_epoch, std::memory_order_release);
                        cur = new_epoch;
                    }
                    final_epoch = cur;
                    final_mark = mark.load(std::memory_order_acquire);
                }

                size_t size_of_hdr = get_corfu_storage_header_size();
                size_t size_of_reply = get_corfu_seal_reply_size();
                auto* hdr = reinterpret_cast<struct corfu_storage_header*>(buf);
                auto* seal_reply = reinterpret_cast<struct corfu_seal_reply*>(buf + size_of_hdr);

                hdr->proto_type = htons(CORFU_SEALED_PROTO_TYPE);
                hdr->req_id = htonl(req_id);
                seal_reply->ssid = htonl(static_cast<int32_t>(ssid));
                seal_reply->sealed_epoch = htonl(final_epoch);
                seal_reply->highest_addr = htonl(static_cast<uint32_t>(final_mark));

                sendto(send_socket, buf, size_of_hdr + size_of_reply, 0, (struct sockaddr*)&server_addr, sizeof(server_addr));
                break;
            }
            default: {
                spdlog::warn("Unknown packet type received");
                break;
            }
        }
    }

    append_net->stop_batch_threads();
    close(comms_socket);
    spdlog::critical("Total num received: {}", num_received);
}

std::string CorfuStorage::get(uint64_t /*idx*/) {
    return "";
}

void CorfuStorage::wait_to_finish() {
    std::chrono::seconds sleep_duration(max_duration);
    std::this_thread::sleep_for(sleep_duration);
    terminate = true;
}