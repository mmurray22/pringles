import pandas as pd
import os
import sys
import glob
import logging

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "script_libs")))
from json_parsing import *
from graphs import *


# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger("BenchmarkPlotter")

# (column in the timeseries dataframe, graph title) for each per-ring graph
TIMESERIES_METRICS = [
    ("queue_count_timeseries",       "Queue Count Over Time"),
    ("avg_lat_timeseries",           "Average Latency"),
    ("tput_timeseries",              "Throughput"),
    ("true_gen_pkt_rate_timeseries", "Packet Generation Rate"),
    ("num_pkts_timeseries",          "Number of Packets Over Time")
#    ("pipeline_time",                "Time Spent from Ingress to Egress"),
]


def main():
    # Get JSON files
    args = sys.argv[1:]
    if not args:
        logger.critical("No JSON input pattern provided!")
        print("Usage: ./plot.py <path_to_json_files_or_wildcard> OR ./plot.py <json_file>")
        print("Example: ./plot.py /results/common_name*.json")
        sys.exit(1)

    target_files = []
    for argument in args:
        matched = glob.glob(argument)
        if matched:
            target_files.extend(matched)
        else:
            target_files.append(argument)

    target_files = list(set(target_files))
    logger.info(f"Discovered {len(target_files)} target files matching invocation footprint.")

    # Parse JSON filenames, then JSON contents into dataframes
    datastore, json_files = parse_filename_metadata(target_files, logger)
    parse_jsons(json_files, datastore, logger)

    pktgenGraphs = PktgenGraphs()
    pktgenGraphs.initialize(sys.argv[0])

    # Datastore keys come from whatever order the files were found in,
    # so sort ring sizes explicitly
    ring_sizes = sorted(datastore)

    ########### TIMESERIES GRAPHS (one set per ring size) ###########
    for ring in ring_sizes:
        # [(switch_id, pipe_id, timeseries_df), ...]
        for column, title in TIMESERIES_METRICS:
            if column == "queue_count_timeseries":
                # CHANGED: the queue graph no longer reads pipe[1] (the flat
                # timeseries dataframe). Queue counts are now per port and live in
                # pipe[2] = {port: dataframe} (see json_parsing.parse_jsons), so we
                # flatten them into ONE entry per (switch, pipe, port); graph_queue_lines
                # draws each entry as its own line on a single plot for this ring size.
                queue_dfs = [
                    (switch_id, pipe_id, port, port_df)
                    for switch_id, switch in datastore[ring].items()
                    for pipe_id, pipe in switch.items()
                    if len(pipe) >= 3       # skip pipes whose JSON failed to parse (no pipe[2])
                    for port, port_df in pipe[2].items()
                ]
                pktgenGraphs.graph_queue_lines(queue_dfs, column, "time", title, ring)
            else:
                # UNCHANGED logic (re-indented with spaces: the original lines mixed
                # tabs and spaces, which Python 3 rejects with a TabError)
                timeseries_dfs = [
                    (switch_id, pipe_id, pipe[1])
                    for switch_id, switch in datastore[ring].items()
                    for pipe_id, pipe in switch.items()
                    if len(pipe) >= 2       # skip pipes whose JSON failed to parse
                ]
                pktgenGraphs.graph_grid(timeseries_dfs, column, "time", title, ring)

    ########### AGGREGATE GRAPHS (across ring sizes) ###########
    rows = []
    for ring in ring_sizes:
        tput = 0
        lat = 0
        num_pipes = 0
        for switch in datastore[ring].values():
            for pipe in switch.values():
                if not pipe:
                    continue
                summary = pipe[0]
                if summary["throughput_pps"][0] != 0 and summary["average_latency_us"][0] != 0:
                    tput += summary["throughput_pps"][0]         # total across pipes
                    lat += summary["average_latency_us"][0]
                    num_pipes += 1
        if num_pipes:
            rows.append({
                "Ring size": ring,
                "Throughput (pps)": tput,
                "Latency (us)": lat / num_pipes,            # mean across pipes
            })

    tput_lat_df = pd.DataFrame(rows)
    print(tput_lat_df)

    pktgenGraphs.graph(tput_lat_df, "Latency (us)", "Throughput (pps)",
                       "Throughput vs. Latency as ring size increases",
                       point_labels="Ring size")
    pktgenGraphs.graph(tput_lat_df, "Throughput (pps)", "Ring size",
                       "Total Throughput by Ring Size")
    pktgenGraphs.graph(tput_lat_df, "Latency (us)", "Ring size",
                       "Average Latency by Ring Size")

    pktgenGraphs.write_dashboard()


if __name__ == "__main__":
    main()
