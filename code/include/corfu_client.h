#pragma once

#include "corfu_storage.h"
#include "corfu_sequencer.h"
#include "network.h"
#include "utils.h"
#include "structs.h"
#include <vector>
#include <map>
#include <cstdint>
#include <cstddef>
#include <chrono>
#include "measure.h"

#define TIMEOUT std::chrono::seconds(10)
const std::chrono::seconds MAX_WAIT_TIME(5);

enum SequencerType {
	DUMMY,
	NETWORK,
	MACHINE
};

enum PacketType {
    	append,
    	readentry,
		trim,
        seal,
        gettoken
};

class CorfuClient {
protected:
	uint32_t cid;
	std::atomic<uint32_t> curr_epoch{0};
	bool update_projection();

	std::shared_ptr<Network> net;

	// ports
	std::string send_port;
	uint64_t recv_port;
	std::string seq_recv_port;
	std::string stor_recv_port;
	std::string aux_recv_port;

	// ips
	std::string seq_ip;
	std::string aux_ip;
	std::vector<std::string> storage_ips;

	std::thread recv_thread;
	std::thread append_thread;
	std::thread duration_thread;

	uint32_t thread_id;
	uint32_t global_thread_id;
	std::atomic<uint32_t> req_id{0};

	std::unique_ptr<struct corfu_cli_header> corfu_hdr;
	std::unique_ptr<struct corfu_append> corfu_append_hdr;
	std::unique_ptr<struct corfu_read> corfu_read_hdr;
	std::unique_ptr<struct corfu_trim> corfu_trim_hdr;
	std::unique_ptr<struct corfu_seal> corfu_seal_hdr;

	// auxiliary variables
	uint64_t num_m_per_extent;
	uint64_t num_m_per_rep_set;
	uint64_t extent_size;
	// map from map[epoch --> map[ranges --> replica sets in that extent (by ssid)]]
	std::map<uint64_t, std::map<std::pair<uint64_t, uint64_t>, std::vector<std::vector<uint64_t>>>> auxiliary;
    bool projection_sealed = false;

	// auxiliary functions
	void setup_auxiliary();
	std::pair<uint64_t, std::vector<std::vector<uint64_t>>> map(uint64_t log_idx);

	// experiment stuff
	uint64_t cnt;
	bool full_append;
	bool just_storage;

	// new auxiliary stuff
	using EpochMap = std::map<std::pair<uint64_t, uint64_t>, std::vector<std::vector<uint64_t>>>;

	std::string serialize_projection(
		uint32_t epoch,
		uint32_t m_per_extent,
		const std::vector<std::string>& ips,
		const EpochMap& epoch_ranges);

	bool deserialize_projection(
		const std::string& data,
		uint32_t& out_epoch,
		uint32_t& out_m_per_extent,
		std::vector<std::string>& out_ips,
		EpochMap& out_epoch_ranges);

	std::string read_aux(uint32_t epoch);
	bool write_aux(uint32_t epoch, const std::string& layout_bytes, std::string& winning_layout);
	void reconfigure(const ReconfigChanges&);

public:
	CorfuClient(std::string input_file, uint64_t thread_id);
	// CorfuClient(std::vector<uint32_t> layout_servers);
	~CorfuClient();

	uint32_t append(const std::string& entry);
	std::string read(uint64_t log_idx);
	bool trim(uint64_t log_idx);
	uint64_t fill(uint64_t idx);

	void launch_append_execute();
	void wait_to_warmup();
	void wait_to_cooldown();
	void wait_to_finish(bool is_append);
	bool experiment_status();
	void execute(uint64_t thread_id);

	uint64_t getTail();
    void subscribe(uint64_t idx);

	uint64_t append_cntr;
	uint64_t payload_size;
	uint64_t batch_size;
	uint64_t num_work_threads;
	std::unique_ptr<Stats> stat;
	uint64_t max_duration;
	uint64_t warm_up;
	uint64_t cool_down;
	bool collect_stats;
	bool testing_append;
	bool end_thread;
	std::thread execution_thread;
};