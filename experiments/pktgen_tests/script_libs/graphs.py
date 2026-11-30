import html
import math
import os

import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots

HOVER_Y_ONLY = "%{y:.3s}<extra></extra>"

# NEW: the queue counters are in CELLS (fixed-size buffer chunks), not packets.
# A packet always occupies a WHOLE number of cells, so the rough conversion is
# cells / ceil(packet_bytes / cell_bytes) -- NOT cells * cell_bytes / packet_bytes
# (that would treat a 104 B packet as 1.3 cells and under-count the packets).
# CELL_BYTES is an ASSUMPTION (80 B); change it if your switch uses another cell size.
PACKET_BYTES = 104
CELL_BYTES = 80
CELLS_PER_PACKET = math.ceil(PACKET_BYTES / CELL_BYTES)   # 104 / 80 -> 2 cells per packet


# NEW: sort key for port identifiers. Port numbers come from JSON object keys, so
# they are strings ("2", "10"). Numeric-looking ports sort numerically; anything
# else (e.g. the "legacy" placeholder used for old flat-list files, see
# json_parsing.py) sorts after them alphabetically, so sorting never raises.
def _port_sort_key(port):
    try:
        return (0, int(port), "")
    except (TypeError, ValueError):
        return (1, 0, str(port))


class PktgenGraphs:

    def initialize(self, executable, graph_dir="pktgen_graphs"):
        # Put the output folder next to the running script
        executable_dir = os.path.dirname(os.path.abspath(executable))
        self.graph_dir = os.path.join(executable_dir, graph_dir)
        os.makedirs(self.graph_dir, exist_ok=True)

        # Figures waiting to go into the dashboard
        self.aggregate = []     # [(label, fig)] -- trends across all ring sizes
        self.timeseries = {}    # {ring_size: [(label, fig)]}

    def write_graph_to_file(self, graph_filename, contents):
        path = os.path.join(self.graph_dir, graph_filename)
        with open(path, "w") as f:
            f.write(contents)
        print(f"Your graph is at {path}")

    # ------------------------------------------------------------------ #
    # Aggregate (cross-ring-size) graphs
    # ------------------------------------------------------------------ #
    def graph(self, df, column_y, column_x, title, graph_type="line", point_labels=None):
        """Single plot added to the Aggregate section of the dashboard.

        point_labels: optional column name whose values are written next to
        each point (e.g. the ring size), which makes curves that bend back
        on themselves readable.
        """
        if graph_type == "bar":
            fig = px.bar(df, x=column_x, y=column_y, title=title)
        else:
            fig = px.line(df, x=column_x, y=column_y, title=title,
                          markers=True, text=point_labels)
            if point_labels:
                fig.update_traces(textposition="top left")

        fig.update_xaxes(exponentformat="SI")
        fig.update_yaxes(exponentformat="SI")
        fig.update_traces(hovertemplate=HOVER_Y_ONLY)
        fig.update_layout(template="seaborn", height=550)
        self.aggregate.append((title, fig))
    
    # ------------------------------------------------------------------ #
    # Queue-count lines: ALL ports from a ring size on ONE plot
    # ------------------------------------------------------------------ #
    # CHANGED: (1) the input is now a LIST of (switch_id, pipe_id, port, df)
    #   tuples -- the same list-of-tuples convention graph_grid() uses -- rather
    #   than a dict keyed by port. The old dict was keyed by port number alone,
    #   so the same port number on two different switches/pipes would silently
    #   overwrite each other. (2) Each line is labelled with switch + pipe + port.
    # CHANGED: this whole method was indented with TABS while the rest of the
    #   class uses spaces; Python 3 refuses to run that (TabError), so it has
    #   been re-indented with 4 spaces. The logic below is otherwise unchanged.
    def graph_queue_lines(self, port_df_tuples, column_y, column_x, title, ring_size,
                          duration=None):
        """All ports on ONE plot: one colored line per (switch, pipe, port), with a legend.

        port_df_tuples: [(switch_id, pipe_id, port, dataframe), ...]
                        (built in plot_1.py from the per-port queue dataframes
                        that json_parsing.parse_jsons stores in pipe[2])
        duration: optional x-axis upper bound; None lets Plotly fit the data.
        """
        palette = px.colors.qualitative.Dark24     # 24 distinct colors (the template default has only 10)
        fig = go.Figure()

        # CHANGED: sort by (switch, pipe, port). JSON object keys are always
        # strings, so ports arrive as "10", "2", ... and a plain sort would put
        # "10" before "2"; _port_sort_key (defined at the top of this file)
        # sorts numeric ports numerically.
        ordered = sorted(port_df_tuples,
                         key=lambda t: (t[0], t[1], _port_sort_key(t[2])))

        y_max_cells = 0     # NEW: tallest queue value drawn, used to size both y axes below
        for i, (switch_id, pipe_id, port, df) in enumerate(ordered):
            if df is None or df.empty:
                continue
            y_max_cells = max(y_max_cells, df[column_y].max())
            fig.add_trace(go.Scatter(
                x=df[column_x], y=df[column_y], mode="lines",
                # CHANGED: name includes switch and pipe (same wording as
                # graph_grid) so equal port numbers on different pipes stay distinguishable
                name=f"Switch {switch_id}, Pipe {pipe_id}, Port {port}",
                line=dict(color=palette[i % len(palette)]),
                # NEW: customdata carries the approximate packet count for the hover text
                customdata=df[column_y] / CELLS_PER_PACKET,
                hovertemplate="%{fullData.name}: %{y} cells (~%{customdata:.1f} packets)<extra></extra>",
            ))

        fig.update_xaxes(title_text=column_x, dtick=1)
        if duration is not None:
            fig.update_xaxes(range=[0, duration])
        # CHANGED: say "cells" on the axis itself so it can't be mistaken for packets
        fig.update_yaxes(title_text=f"{column_y} (cells)", exponentformat="SI")

        # NEW: right-hand axis showing the same values as approximate PACKETS.
        # Both axes get explicit ranges that are scaled copies of each other so the
        # tick marks stay aligned. Side effect: hiding a port in the legend no longer
        # rescales the y axis. max(..., 1) avoids a zero-height range if all queues are 0.
        top = max(y_max_cells, 1)
        cells_range = [-0.05 * top, 1.05 * top]
        packets_range = [r / CELLS_PER_PACKET for r in cells_range]
        fig.update_yaxes(range=cells_range)
        # Plotly only draws an axis that has a trace on it, so add one invisible dummy point
        fig.add_trace(go.Scatter(x=[None], y=[None], yaxis="y2", showlegend=False, hoverinfo="skip"))

        fig.update_layout(
            title=title,
            template="seaborn",
            height=500,
            showlegend=True,
            # x=1.08 moves the legend right so it doesn't sit on top of the new axis
            legend=dict(title="Queue port", x=1.08),
            yaxis2=dict(title=f"≈ packets (1 packet ≈ {CELLS_PER_PACKET} cells)",
                        overlaying="y", side="right", range=packets_range,
                        showgrid=False),
            margin=dict(l=90, r=60),
            hovermode="closest",
        )
        self.timeseries.setdefault(ring_size, []).append((title, fig))
    

    # NEW: one figure per (switch, pipe): a metric on top, that pipe's queue lines underneath,
    # sharing ONE x axis. Each trace carries its own x array, so the two series may be sampled
    # at different times -- as long as both are measured from the same t0.
    def graph_queue_vs_metric(self, switch_id, pipe_id, ts_df, queue_dfs, metric_col, title, ring_size):
        palette = px.colors.qualitative.Dark24
        fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.08)
        fig.add_trace(go.Scatter(x=ts_df["time"], y=ts_df[metric_col], mode="lines",
                                 name=metric_col, line=dict(color="black")), row=1, col=1)
        for i, port in enumerate(sorted(queue_dfs, key=_port_sort_key)):
            df = queue_dfs[port]
            if df.empty or df["queue_count_timeseries"].max() == 0:    # skip idle ports
                continue
            fig.add_trace(go.Scatter(x=df["time"], y=df["queue_count_timeseries"], mode="lines",
                                     name=f"Port {port}", line=dict(color=palette[i % len(palette)])),
                          row=2, col=1)
        fig.update_xaxes(title_text="time (s)", row=2, col=1)
        fig.update_yaxes(title_text=metric_col, exponentformat="SI", row=1, col=1)
        fig.update_yaxes(title_text="queue (cells)", row=2, col=1)
        fig.update_layout(title=f"{title}: Switch {switch_id}, Pipe {pipe_id}", template="seaborn",
                          height=600, hovermode="x unified", legend=dict(title="Queue port"))
        self.timeseries.setdefault(ring_size, []).append((f"{title} (S{switch_id} P{pipe_id})", fig))

    # ------------------------------------------------------------------ #
    # Per-ring-size timeseries grids
    # ------------------------------------------------------------------ #
    def graph_grid(self, df_tuples, column_y, column_x, title, ring_size,
                   graph_type="line", cols=1, duration=None):
        """One subplot per (switch, pipe), added under this ring size.

        df_tuples: [(switch_id, pipe_id, dataframe), ...]
        duration:  optional x-axis upper bound; None lets Plotly fit the data.
        """
        df_tuples = sorted(df_tuples, key=lambda t: (t[0], t[1]))
        rows = max(1, math.ceil(len(df_tuples) / cols))

        fig = make_subplots(rows=rows, cols=cols, shared_xaxes=True,
                            vertical_spacing=min(0.08, 0.3 / rows))

        for j, (switch_id, pipe_id, df) in enumerate(df_tuples):
            row, col = divmod(j, cols)
            name = f"Switch {switch_id}, Pipe {pipe_id}"
            if graph_type == "bar":
                trace = go.Bar(x=df[column_x], y=df[column_y], name=name,
                               hovertemplate=HOVER_Y_ONLY)
            else:
                trace = go.Scatter(x=df[column_x], y=df[column_y], mode="lines",
                                   name=name, hovertemplate=HOVER_Y_ONLY)
            fig.add_trace(trace, row=row + 1, col=col + 1)

            # Right-side label, positioned on the axes this trace landed on
            t = fig.data[-1]
            fig.add_annotation(
                text=name, textangle=90, showarrow=False,
                xref=f"{t.xaxis} domain", yref=f"{t.yaxis} domain",
                x=1.01, y=0.5, xanchor="left", yanchor="middle",
            )

        fig.update_xaxes(dtick=1)
        if duration is not None:
            fig.update_xaxes(range=[0, duration])
        fig.update_yaxes(exponentformat="SI")
        for c in range(1, cols + 1):
            fig.update_xaxes(title_text=column_x, row=rows, col=c)

        # Shared y label (Plotly has no supylabel)
        fig.add_annotation(
            text=column_y, textangle=-90, showarrow=False,
            xref="paper", yref="paper", x=-0.06, y=0.5, font=dict(size=14),
        )
        fig.update_layout(
            title=title,
            template="seaborn",
            height=max(400, 260 * rows),
            showlegend=False,
            margin=dict(l=90, r=60),
            hovermode="closest",
        )
        self.timeseries.setdefault(ring_size, []).append((title, fig))

    # ------------------------------------------------------------------ #
    # Dashboard
    # ------------------------------------------------------------------ #
    def write_dashboard(self, filename="dashboard.html"):
        """Two-level dashboard: pick a section (Aggregate or a ring size) on
        the top row, then a graph within that section on the second row."""
        groups = []
        if self.aggregate:
            groups.append(("agg", "Aggregate", self.aggregate))
        for ring in sorted(self.timeseries):
            groups.append((f"ring{ring}", f"Ring size {ring}", self.timeseries[ring]))

        if not groups:
            print("No graphs to write to the dashboard.")
            return

        group_buttons, graph_rows, panels = [], [], []
        first_fig = True
        for gid, glabel, figs in groups:
            group_buttons.append(
                f'<button data-group="{gid}" onclick="selectGroup(\'{gid}\')">'
                f'{html.escape(glabel)}</button>'
            )
            row_buttons = []
            for i, (label, fig) in enumerate(figs):
                # Load plotly.js once, with the first figure on the page
                fig_html = fig.to_html(full_html=False,
                                       include_plotlyjs="cdn" if first_fig else False)
                first_fig = False
                safe = html.escape(label, quote=True)
                row_buttons.append(
                    f'<button data-group="{gid}" data-idx="{i}" data-label="{safe}" '
                    f'onclick="show(\'{gid}\', {i})">{safe}</button>'
                )
                panels.append(
                    f'<div class="view" data-group="{gid}" data-idx="{i}">{fig_html}</div>'
                )
            graph_rows.append(
                f'<div class="tabs graph-tabs" data-group="{gid}">{"".join(row_buttons)}</div>'
            )

        page = (
            "<!DOCTYPE html>\n<html><head><meta charset=\"utf-8\">\n"
            "<title>Pktgen dashboard</title>\n"
            + DASHBOARD_CSS
            + "</head><body>\n"
            + f'<div class="tabs group-tabs">{"".join(group_buttons)}</div>\n'
            + "\n".join(graph_rows) + "\n"
            + "\n".join(panels) + "\n"
            + DASHBOARD_JS.replace("__FIRST_GROUP__", groups[0][0])
            + "</body></html>\n"
        )
        self.write_graph_to_file(filename, page)


DASHBOARD_CSS = """<style>
  body { font-family: sans-serif; margin: 20px; }
  .tabs { margin-bottom: 10px; display: flex; flex-wrap: wrap; gap: 6px; }
  .tabs button { padding: 8px 14px; cursor: pointer; border: 1px solid #bbb;
                 background: #f4f4f4; border-radius: 4px; }
  .group-tabs { padding-bottom: 10px; border-bottom: 1px solid #ddd; }
  .group-tabs button { font-weight: bold; }
  .tabs button.active { background: #636efa; border-color: #636efa; color: white; }
  .graph-tabs, .view { display: none; }
</style>
"""

DASHBOARD_JS = """<script>
let currentGroup = null;

// Show graph `idx` within section `group`
function show(group, idx) {
  currentGroup = group;
  document.querySelectorAll('.group-tabs button').forEach(b =>
    b.classList.toggle('active', b.dataset.group === group));
  document.querySelectorAll('.graph-tabs').forEach(r =>
    r.style.display = (r.dataset.group === group) ? 'flex' : 'none');
  document.querySelectorAll('.graph-tabs button').forEach(b =>
    b.classList.toggle('active', b.dataset.group === group && +b.dataset.idx === idx));
  document.querySelectorAll('.view').forEach(v => {
    const visible = v.dataset.group === group && +v.dataset.idx === idx;
    v.style.display = visible ? 'block' : 'none';
    // plots drawn while hidden have zero width; resize when shown
    if (visible) v.querySelectorAll('.plotly-graph-div').forEach(p => Plotly.Plots.resize(p));
  });
}

// Switch section, keeping the same graph (e.g. Throughput) if the new
// section has one with the same name -- handy for comparing ring sizes
function selectGroup(group) {
  const active = document.querySelector('.graph-tabs button.active');
  let idx = 0;
  if (active) {
    const match = document.querySelector(
      `.graph-tabs button[data-group="${group}"][data-label="${CSS.escape(active.dataset.label)}"]`);
    if (match) idx = +match.dataset.idx;
  }
  show(group, idx);
}

window.addEventListener('load', () => show('__FIRST_GROUP__', 0));
</script>
"""
