# ============================================================
# Laptop (runs orchestration.py, cluster_orchestration.py, the dashboards)
# ============================================================
python3 -m venv /home/mic/Programming/PhD/pringles/experiments/e2e_cluster_tests # CHANGE: venv needs a target directory
source /home/mic/Programming/PhD/pringles/experiments/e2e_cluster_tests/bin/activate
pip install colorama
pip install pyyaml
pip install "tomli; python_version < '3.11'"             # ADDED: TOML reader (built in as tomllib from 3.11)
pip install plotly                                        # ADDED: make_dashboard.py / make_cluster_dashboard.py

# ============================================================
# Each CloudLab host (c6525): run once
# ============================================================
sudo apt-get update
sudo apt-get install -y python3-venv                      # ADDED: Ubuntu ships python3 without venv
sudo apt-get install -y iproute2 ethtool                  # ADDED: ip, nstat (snapshots/host prep), ethtool -S
sudo apt-get install -y tcpdump                           # ADDED: scapy compiles sniff filters with it

python3 -m venv /home/micah/pringles/experiments/e2e_cluster_tests # CHANGE: venv needs a target directory
source /home/micah/pringles/experiments/e2e_cluster_tests # ADDED
pip install scapy                                         # ADDED: pringles_pkt.py

# C++ binaries (pringles_storage / pringles_client), if you build on the hosts:
sudo apt-get install -y build-essential cmake pkg-config \
    libspdlog-dev libfmt-dev libyaml-cpp-dev libtbb-dev \
    libprotobuf-dev protobuf-compiler                     # ADDED: spdlog, yaml-cpp, TBB, protobuf
