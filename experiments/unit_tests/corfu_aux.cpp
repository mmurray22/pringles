#include <chrono>
#include <thread>
#include <iostream>
#include <cstring>
#include <utility>
#include <cassert>
#include <fstream>
#include "spdlog/spdlog.h"
#include "corfu_client.h"

#include "corfu_sequencer.h"
#include "utils.h"

int main(int argc, char* argv[]) {
    if (argc < 2) {
        spdlog::critical("Not enough arguments provided! Need YAML file");
    }
    std::string input_file = std::string(argv[1]);
    YAML::Node config = YAML::LoadFile(input_file);
    set_spdlog_level(get_log_level(config));

    int64_t stor_id = -1;
    CorfuStorage corfu_stor = CorfuStorage(stor_id, input_file);
    spdlog::debug("Corfu auxiliary created and started!");
    corfu_stor.wait_to_finish();
    return 0;
}