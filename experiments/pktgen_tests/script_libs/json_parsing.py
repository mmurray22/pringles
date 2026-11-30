import pandas as pd
import numpy as np
import os
import sys
import json
import glob
import re
import logging

# Matches orchestration.py's generated filename convention, e.g.:
#   ringsize_6_switch_2_pipe0_1_nsperpkt.json
# ring_size here is the TRUE total active-pipeline count across the whole
# distributed ring for this run -- NOT the same thing as the JSON's own
# 'num_pipelines' field, which reflects only how many pipes THIS ONE SWITCH
# configured (always 2, since the "always configure both pipes" fix), not how
# many were active across the whole multi-switch experiment.
FILENAME_RE = re.compile(r'ringsize_(\d+)_switch_(\d+)_pipe(\d+)_\d+_nsperpkt\.json$')


def normalize_per_pipe_lists(data):
    """The test keeps per-pipe lists as {0: [...], 1: [...]}. If the JSON writer dumped the
    WHOLE dict instead of this pipe's list, the file has {"0": [...], "1": [...]} (JSON
    object keys are always strings) and every x[0] / len() below goes wrong. Pick this
    pipe's own list using the file's "pipe_id". Files with plain lists are untouched."""
    pid = str(data.get("pipe_id"))
    for key in ("timestamps", "queue_timestamps"):
        v = data.get(key)
        if isinstance(v, dict):
            if pid not in v:
                raise ValueError(f"'{key}' is a dict with keys {sorted(v)} but this file is pipe {pid}")
            data[key] = v[pid]


def fix_shared_timestamps(data, logger=None, path=""):
    """Legacy two-pipe runs wrote ONE shared 'timestamps' list that both pipe threads
    appended to, so it has 2x the samples of every per-pipe series, in (pipe, pipe)
    pairs taken at almost the same moment. Collapse each pair to its mean so the
    list lines up with the per-pipe series again. Error is at most half the gap
    inside a pair (a fraction of a second). New files (equal lengths) are untouched."""
    ts = data["timestamps"]
    n = len(data.get("num_pkts_timeseries", []))
    if n and len(ts) == 2 * n:
        fixed = [(a + b) / 2.0 for a, b in zip(ts[0::2], ts[1::2])]
        if logger:
            logger.warning(f"{os.path.basename(path)}: timestamps had {len(ts)} entries for {n} samples "
                           f"(shared between pipes); collapsed pairs to their mean")
        data["timestamps"] = fixed


def parse_filename(path):
    """Extracts (switch_id, ring_size, pipe_number) from the standard
    orchestration.py filename convention. Returns None if the filename doesn't
    match (e.g. an older or manually-created file), so callers can fall back
    to a legacy grouping strategy for just that file rather than failing outright."""

    m = FILENAME_RE.search(os.path.basename(path))
    if not m:
        return None
    ring_size, switch_id, pipe_number = m.groups()
    return {
        'switch_id': int(switch_id),
        'ring_size': int(ring_size),
        'pipe_number': int(pipe_number)
    }


def parse_filename_metadata(target_files, logger):
    datastore = {}
    json_files = []
    for path in target_files:
        if not os.path.exists(path):
            logger.warning(f"File path not found, skipping: {path}")
            continue

        try:
            data = {}
            with open(path, 'r') as f:
                data = parse_filename(path)
            if data is None:
                continue
            if data['ring_size'] not in datastore.keys():
                print("New ring!")
                datastore[data['ring_size']] = {}
                datastore[data['ring_size']][data['switch_id']] = {}
                datastore[data['ring_size']][data['switch_id']][data['pipe_number']] = []
            elif data['switch_id'] not in datastore[data['ring_size']].keys():
                print("New switch!")
                datastore[data['ring_size']][data['switch_id']] = {}
                datastore[data['ring_size']][data['switch_id']][data['pipe_number']] = []
            elif data['pipe_number'] not in datastore[data['ring_size']][data['switch_id']].keys():
                print("New pipe!")
                datastore[data['ring_size']][data['switch_id']][data['pipe_number']] = []
            
            json_files.append(path)
        except (json.JSONDecodeError, IOError) as e:
            logger.error(f"Failed parsing file {path}: {str(e)}")
    return datastore, json_files

def parse_jsons(target_files, datastore, logger):
    for path in target_files:
        if not os.path.exists(path):
            logger.warning(f"File path not found, skipping: {path}")
            continue

        try:
            data = {}
            filename_data = {}
            with open(path, 'r') as f:
                data = json.load(f)
                filename_data = parse_filename(path)
            normalize_per_pipe_lists(data)
            fix_shared_timestamps(data, logger, path)

            timeseries_df = pd.DataFrame()
            final_data_df = pd.DataFrame()

            interval_s = float(data["timeseries_interval_ms"])/1000
            duration = data["duration"]
            timeseries_df["time"] = data["timestamps"] #list(np.arange(0, duration, interval_s))
            print(len(timeseries_df["time"]))

            # NEW: queue_count_timeseries is now a DICT {port: [count, count, ...]}
            # (one list of samples per port) instead of one flat list, so it can't go
            # through the generic "list -> timeseries_df column" handling below
            # (a dict would otherwise land in final_data_df as a single dict cell).
            # pop() removes it from `data` so the generic loop skips it, and we build
            # one small dataframe per port instead: columns "time" and
            # "queue_count_timeseries", which is the shape graph_queue_lines expects.
            queue_data = data.pop("queue_count_timeseries", {})
            # NEW: the queue monitor thread's own sample times (one per iteration, shared by all
            # ports). pop() it so the generic loop below doesn't try to add it to timeseries_df.
            queue_ts = data.pop("queue_timestamps", None)
            if isinstance(queue_data, list):
                # Older files (like the earlier sample) still have a flat list with no
                # port information. Wrap it as a single pseudo-port so those files
                # keep plotting; delete these two lines once all data is the new format.
                queue_data = {"legacy": queue_data}
            queue_dfs = {}
            for port, counts in queue_data.items():
                # CHANGED (found when running on real data): each port has ~160 queue
                # samples while "timestamps" has only 15 (the queue is sampled much
                # faster than the 1 s metrics), so the queue samples can't share the
                # "timestamps" column and pandas raised "Length of values (160) does
                # not match length of index (15)".
                # ASSUMPTION -- the JSON has no timestamps for the queue samples, so
                # we spread them evenly across the same time span as the other
                # timeseries (first timestamp .. last timestamp). The x-axis of the
                # queue graph is therefore reconstructed, not measured. If the sampler
                # records real times, store them in the JSON and use those instead.
                n_samples = len(counts)
                if queue_ts and len(queue_ts) == n_samples:
                    # NEW: real, measured sample times for the queue samples
                    queue_times = queue_ts
                elif n_samples == len(data["timestamps"]):
                    # NEW: if the queue was sampled once per timeseries interval, the
                    # sample count matches and we can use the REAL timestamps -- nothing
                    # reconstructed.
                    queue_times = data["timestamps"]
                else:
                    # Otherwise fall back to the even spread described above.
                    queue_times = np.linspace(data["timestamps"][0], data["timestamps"][-1], n_samples)
                queue_df = pd.DataFrame({
                    "time": queue_times,
                    "queue_count_timeseries": counts,
                })
                queue_dfs[port] = queue_df   # key is the port as a string (JSON keys always are)

            for key in data.keys():
                # Get type of the value
                print(key)
                if type(data[key]) is list and len(data[key]) == 0:
                    # NEW (found when running on real data): "elapsed_time_timeseries"
                    # is an empty list, which can't be added as a column next to the
                    # 15-row "time" column (ValueError). Skip empty lists.
                    continue
                if type(data[key]) is list:
                    # If the value is an array, add to timeseries dataframe
                    #if len(data[key]) < len(timeseries_df["time"]):
                    #    # insert dummy values at the beginning
                    #    num_zeroes = len(timeseries_df["time"]) - len(data[key])
                    #    data[key] = [0]*int(num_zeroes) + data[key]
                    timeseries_df[key] = data[key]
                else:
                    # Else add to general pipe dataframe
                    final_data_df[key] = [data[key]] 

            #print(datastore)
            datastore[filename_data['ring_size']][filename_data['switch_id']][filename_data['pipe_number']].append(final_data_df)
            datastore[filename_data['ring_size']][filename_data['switch_id']][filename_data['pipe_number']].append(timeseries_df)
            # NEW: third element of the per-pipe list. Each pipe is now
            #   [0] final_data_df   (one-row summary)
            #   [1] timeseries_df   (all the flat per-interval metrics)
            #   [2] queue_dfs       ({port: dataframe} of queue counts)
            # plot_1.py reads [2] for the queue graph; everything else still uses [0]/[1].
            datastore[filename_data['ring_size']][filename_data['switch_id']][filename_data['pipe_number']].append(queue_dfs)
        except (json.JSONDecodeError, IOError, ValueError, KeyError) as e:
            logger.error(f"Failed parsing file {path}: {repr(e)}")

