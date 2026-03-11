"""
generate_diagrams.py
Generates etl_vs_elt_pipeline.png for Module 9: Data Pipelines and ETL Concepts.
Run from the assets/ directory: python3 generate_diagrams.py
"""

import matplotlib
matplotlib.use("Agg")  # use non-interactive backend for file output
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
import os

# ---------------------------------------------------------------------------
# Color palette
# ---------------------------------------------------------------------------
BG     = "#0D1117"
CARD   = "#161B22"
BORDER = "#30363D"
BLUE   = "#58A6FF"
GREEN  = "#3FB950"
ORANGE = "#F78166"
PURPLE = "#BC8CFF"
YELLOW = "#E3B341"
WHITE  = "#E6EDF3"
MUTED  = "#8B949E"

# ---------------------------------------------------------------------------
# Helper: draw a labelled rounded box
# ---------------------------------------------------------------------------
def draw_box(ax, x, y, w, h, label, sublabel=None,
             facecolor=CARD, edgecolor=BORDER, fontsize=10, label_color=WHITE):
    box = FancyBboxPatch(
        (x - w / 2, y - h / 2), w, h,
        boxstyle="round,pad=0.02",
        facecolor=facecolor, edgecolor=edgecolor, linewidth=1.5, zorder=3
    )
    ax.add_patch(box)
    if sublabel:
        ax.text(x, y + h * 0.14, label, ha="center", va="center",
                fontsize=fontsize, color=label_color, fontweight="bold", zorder=4)
        ax.text(x, y - h * 0.18, sublabel, ha="center", va="center",
                fontsize=fontsize - 2, color=MUTED, zorder=4)
    else:
        ax.text(x, y, label, ha="center", va="center",
                fontsize=fontsize, color=label_color, fontweight="bold", zorder=4)


def draw_arrow(ax, x1, y1, x2, y2, color=MUTED):
    ax.annotate(
        "", xy=(x2, y2), xytext=(x1, y1),
        arrowprops=dict(arrowstyle="-|>", color=color, lw=1.6),
        zorder=3
    )

# ---------------------------------------------------------------------------
# Figure setup
# ---------------------------------------------------------------------------
fig = plt.figure(figsize=(14, 9), facecolor=BG)

# Title area
fig.text(0.5, 0.965, "ETL vs. ELT — Data Pipeline Architectures",
         ha="center", va="top", fontsize=15, color=WHITE, fontweight="bold")
fig.text(0.5, 0.945, "Module 9 · Data Pipelines and ETL Concepts · Apache Airflow",
         ha="center", va="top", fontsize=9, color=MUTED)

# Thin separator line below title
sep = plt.Line2D([0.05, 0.95], [0.925, 0.925],
                 transform=fig.transFigure, color=BORDER, lw=1)
fig.add_artist(sep)

# ---------------------------------------------------------------------------
# LEFT PANEL — ETL
# ---------------------------------------------------------------------------
ax_etl = fig.add_axes([0.03, 0.18, 0.44, 0.72])
ax_etl.set_facecolor(BG)
ax_etl.set_xlim(0, 10)
ax_etl.set_ylim(0, 10)
ax_etl.axis("off")

# Panel header
ax_etl.text(5, 9.6, "ETL", ha="center", va="center",
            fontsize=14, color=ORANGE, fontweight="bold")
ax_etl.text(5, 9.15, "Extract → Transform → Load",
            ha="center", va="center", fontsize=9, color=MUTED)

# Source icons row
src_labels = ["CSV File", "REST API", "Database"]
src_colors = [GREEN, PURPLE, BLUE]
for i, (lbl, col) in enumerate(zip(src_labels, src_colors)):
    sx = 2.5 + i * 2.5
    draw_box(ax_etl, sx, 8.1, 1.8, 0.7, lbl,
             facecolor=CARD, edgecolor=col, fontsize=8, label_color=col)

# Converging arrows from sources to Extract
for i in range(3):
    sx = 2.5 + i * 2.5
    draw_arrow(ax_etl, sx, 7.72, 5, 7.12, color=MUTED)

# Stage boxes
stages = [
    (5, 6.9,  "EXTRACT",   "Pull raw data from sources",  ORANGE),
    (5, 5.5,  "TRANSFORM", "Clean, validate & reshape",   ORANGE),
    (5, 4.1,  "LOAD",      "Write clean data to target",  ORANGE),
    (5, 2.7,  "DATA WAREHOUSE", "Analysis-ready storage", GREEN),
]

for (x, y, label, sub, col) in stages:
    draw_box(ax_etl, x, y, 5.5, 0.85, label, sublabel=sub,
             facecolor=CARD, edgecolor=col, fontsize=9, label_color=col)

# Arrows between stages
ys = [s[1] for s in stages]
for i in range(len(ys) - 1):
    draw_arrow(ax_etl, 5, ys[i] - 0.43, 5, ys[i + 1] + 0.43, color=ORANGE)

# Transformation callout
ax_etl.text(8.1, 5.5, "⚙ Transform\nhappens\nOUTSIDE\nwarehouse",
            ha="center", va="center", fontsize=7.5, color=ORANGE,
            bbox=dict(boxstyle="round,pad=0.3", facecolor=CARD, edgecolor=ORANGE, lw=1))

# Panel border
rect = FancyBboxPatch((0.01, 0.1), 9.98, 9.6,
                      boxstyle="round,pad=0.05",
                      facecolor="none", edgecolor=ORANGE, linewidth=1.5, zorder=1)
ax_etl.add_patch(rect)

# ---------------------------------------------------------------------------
# RIGHT PANEL — ELT
# ---------------------------------------------------------------------------
ax_elt = fig.add_axes([0.53, 0.18, 0.44, 0.72])
ax_elt.set_facecolor(BG)
ax_elt.set_xlim(0, 10)
ax_elt.set_ylim(0, 10)
ax_elt.axis("off")

# Panel header
ax_elt.text(5, 9.6, "ELT", ha="center", va="center",
            fontsize=14, color=BLUE, fontweight="bold")
ax_elt.text(5, 9.15, "Extract → Load → Transform",
            ha="center", va="center", fontsize=9, color=MUTED)

# Source icons row
for i, (lbl, col) in enumerate(zip(src_labels, src_colors)):
    sx = 2.5 + i * 2.5
    draw_box(ax_elt, sx, 8.1, 1.8, 0.7, lbl,
             facecolor=CARD, edgecolor=col, fontsize=8, label_color=col)

# Converging arrows from sources to Extract
for i in range(3):
    sx = 2.5 + i * 2.5
    draw_arrow(ax_elt, sx, 7.72, 5, 7.12, color=MUTED)

# Stage boxes — ELT order: Extract, Load, Warehouse, Transform (inside warehouse)
stages_elt = [
    (5, 6.9,  "EXTRACT",       "Pull raw data from sources",    BLUE),
    (5, 5.5,  "LOAD",          "Write RAW data to warehouse",   BLUE),
    (5, 4.1,  "DATA WAREHOUSE","Raw + transformed data stored", GREEN),
    (5, 2.7,  "TRANSFORM",     "Transform inside the warehouse", BLUE),
]

for (x, y, label, sub, col) in stages_elt:
    draw_box(ax_elt, x, y, 5.5, 0.85, label, sublabel=sub,
             facecolor=CARD, edgecolor=col, fontsize=9, label_color=col)

ys_elt = [s[1] for s in stages_elt]
for i in range(len(ys_elt) - 1):
    draw_arrow(ax_elt, 5, ys_elt[i] - 0.43, 5, ys_elt[i + 1] + 0.43, color=BLUE)

# Transformation callout
ax_elt.text(8.1, 2.7, "⚙ Transform\nhappens\nINSIDE\nwarehouse",
            ha="center", va="center", fontsize=7.5, color=BLUE,
            bbox=dict(boxstyle="round,pad=0.3", facecolor=CARD, edgecolor=BLUE, lw=1))

# Panel border
rect2 = FancyBboxPatch((0.01, 0.1), 9.98, 9.6,
                       boxstyle="round,pad=0.05",
                       facecolor="none", edgecolor=BLUE, linewidth=1.5, zorder=1)
ax_elt.add_patch(rect2)

# ---------------------------------------------------------------------------
# BOTTOM COMPARISON TABLE
# ---------------------------------------------------------------------------
ax_tbl = fig.add_axes([0.03, 0.01, 0.94, 0.155])
ax_tbl.set_facecolor(CARD)
ax_tbl.set_xlim(0, 1)
ax_tbl.set_ylim(0, 1)
ax_tbl.axis("off")

# Table border
rect3 = FancyBboxPatch((0, 0), 1, 1,
                       boxstyle="round,pad=0.01",
                       facecolor=CARD, edgecolor=BORDER, linewidth=1.2, zorder=1)
ax_tbl.add_patch(rect3)

# Column headers
headers = ["Dimension", "ETL", "ELT"]
col_xs = [0.17, 0.50, 0.83]
ax_tbl.text(col_xs[0], 0.87, headers[0], ha="center", va="center",
            fontsize=9, color=MUTED, fontweight="bold")
ax_tbl.text(col_xs[1], 0.87, headers[1], ha="center", va="center",
            fontsize=9, color=ORANGE, fontweight="bold")
ax_tbl.text(col_xs[2], 0.87, headers[2], ha="center", va="center",
            fontsize=9, color=BLUE, fontweight="bold")

# Header underline
ax_tbl.axhline(0.77, color=BORDER, lw=0.8)

# Table rows
rows = [
    ("Transform Location", "Outside warehouse (ETL server)", "Inside warehouse (SQL / dbt)"),
    ("Best For",           "Sensitive data, small-medium scale", "Cloud-scale analytics, large data"),
    ("Example Tools",      "Talend, Informatica, custom Python", "dbt, BigQuery, Snowflake, Spark SQL"),
]

row_ys = [0.61, 0.42, 0.22]
for (dim, etl_val, elt_val), ry in zip(rows, row_ys):
    ax_tbl.text(col_xs[0], ry, dim, ha="center", va="center",
                fontsize=8, color=WHITE, fontweight="bold")
    ax_tbl.text(col_xs[1], ry, etl_val, ha="center", va="center",
                fontsize=7.5, color=WHITE)
    ax_tbl.text(col_xs[2], ry, elt_val, ha="center", va="center",
                fontsize=7.5, color=WHITE)
    ax_tbl.axhline(ry - 0.12, color=BORDER, lw=0.5)

# Vertical dividers
for vx in [0.335, 0.665]:
    ax_tbl.axvline(vx, color=BORDER, lw=0.8, ymin=0.05, ymax=0.95)

# ---------------------------------------------------------------------------
# Save
# ---------------------------------------------------------------------------
output_path = os.path.join(os.path.dirname(__file__), "etl_vs_elt_pipeline.png")
plt.savefig(output_path, dpi=180, bbox_inches="tight", facecolor=BG)
print(f"Saved: {output_path}")
