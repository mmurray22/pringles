import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt
import numpy as np
import mplcursors
from matplotlib.ticker import MultipleLocator, EngFormatter
import logging
import os

class PktgenGraphs:

    def initialize(self, executable, graph_dir="pktgen_graphs"):
        sns.set_theme()
        self.graph_dir = graph_dir
        
        # Get the directory where the running script/executable is located
        executable_dir = os.path.dirname(os.path.abspath(executable))
        
        # Define the new folder name
        graph_path = os.path.join(executable_dir, self.graph_dir)
        
        # Create the directory safely
        os.makedirs(graph_path, exist_ok=True)
		
		# List of figures for dashboard

    def write_graph_to_file(self, graph_filename, fig):
        graph_filename = self.graph_dir + "/" + graph_filename
        fig.savefig(graph_filename)
        print(f"Your graph is at {graph_filename}")

    # Generate single plots
    def graph(self, df, column_y, column_x, title, graph_filename, graph_type, duration):
        f = plt.figure()
        sp = f.add_subplot()
        if graph_type == "line":
            graph = sns.lineplot(x=column_x, y=column_y, data=df)
        elif graph_type == "bar":
            graph = sns.barplot(x=column_x, y=column_y, data=df)

        sp.set_xticks(np.arange(0, duration + 1, 1))
        sp.set_xlabel(column_x, fontsize = 12, labelpad = 7)
        sp.set_ylabel(column_y, fontsize = 12)
        f.suptitle(title)
        f.tight_layout()
		dashboard.append((title, f))

    def graph_grid(self, df_tuples, column_y, column_x, title, graph_filename, graph_type, y, x, duration):
        f = plt.figure(figsize=(14, 3.5 * x), layout="constrained")
        gs = f.add_gridspec(x, y)
        if len(df_tuples) > (x*y):
            print(f"==================Grid space is too small! Number of dfs: {len(df_array)} but the grid is {x*y}")
            return
        j = 0
        axes = []
        for df_tuple in df_tuples:
            sp = f.add_subplot(gs[j, 0], sharex=axes[0] if axes else None)
            j += 1
            if graph_type == "line":
                graph = sns.lineplot(x=column_x, y=column_y, data=df_tuple[2], ax=sp)
            elif graph_type == "bar":
                graph = sns.barplot(x=column_x, y=column_y, data=df_tuple[2], ax=sp)
            #sp.xaxis.set_major_locator(MultipleLocator(1))
            sp.set_xticks(np.arange(0, duration + 1, 1))
            sp.yaxis.set_major_formatter(EngFormatter())
            sp.text(1.01, 0.5, f"Switch {df_tuple[0]}, Pipe {df_tuple[1]}", transform=sp.transAxes, va="center", ha="left", rotation=270)
            sp.set_xlabel("")
            sp.set_ylabel("")
            axes.append(sp)
            #sp.label_outer()   # hides tick labels on inner plots

        f.supxlabel(column_x, fontsize=12)
        f.supylabel(column_y, fontsize=12)
        f.suptitle(title)
		dashboard.append((title, f))
        #self.write_graph_to_file(graph_filename, f)

	def write_dashboard(self, filename="dashboard.html"):
	    """figures: list of (button_label, plotly_figure) pairs"""
	    buttons, panels = [], []
	    for i, (label, fig) in enumerate(self.dashboard):
	        # include plotly.js only once, in the first figure
	        html = fig.to_html(full_html=False,
	                           include_plotlyjs="cdn" if i == 0 else False)
	        display = "block" if i == 0 else "none"
	        buttons.append(f'<button onclick="showView({i})">{label}</button>')
	        panels.append(f'<div class="view" id="view{i}" style="display:{display}">{html}</div>')
	
	    page = f"""<!DOCTYPE html>
		<html><head><meta charset="utf-8">
		<style>
		  body {{ font-family: sans-serif; margin: 20px; }}
		  .tabs button {{ padding: 8px 14px; margin-right: 6px; cursor: pointer; }}
		</style></head>
		<body>
		<div class="tabs">{''.join(buttons)}</div>
		{''.join(panels)}
		<script>
		function showView(i) {{
		  document.querySelectorAll('.view').forEach((el, j) => {{
		    el.style.display = (i === j) ? 'block' : 'none';
		  }});
		  // plots drawn while hidden have zero width; resize them when shown
		  document.querySelectorAll('#view' + i + ' .plotly-graph-div')
		          .forEach(p => Plotly.Plots.resize(p));
		}}
		</script>
		</body></html>"""
	
	    with open(filename, "w") as f:
	        f.write(page)

