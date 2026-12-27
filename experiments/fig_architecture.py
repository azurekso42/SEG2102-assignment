"""Fig. 1: architecture of MinMaxCache with the shared Redis L2 tier."""
import pathlib
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

OUT = pathlib.Path(__file__).resolve().parent.parent / "paper" / "figures" / "fig1_architecture.png"
plt.rcParams.update({"font.family": "Times New Roman", "font.size": 7})
fig, ax = plt.subplots(figsize=(3.4, 2.9))
ax.set_xlim(0, 100); ax.set_ylim(0, 100); ax.axis("off")


def box(x, y, w, h, text, fc, ec="#333", bold=False, size=7):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.5", fc=fc, ec=ec, lw=.7))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=size, fontweight="bold" if bold else "normal", linespacing=1.15)


def arrow(x1, y1, x2, y2, text="", style="-|>", color="#333", ls="-", tx=0, ty=0):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle=style, mutation_scale=7, lw=.7, color=color, linestyle=ls))
    if text:
        ax.text((x1 + x2) / 2 + tx, (y1 + y2) / 2 + ty, text, fontsize=5.8, ha="center", va="center", color=color,
                bbox=dict(fc="white", ec="none", pad=.3))


# users with private L1
for i, x in enumerate([2, 36, 70]):
    lab = "User N" if i == 2 else f"User {i + 1}"
    box(x, 80, 28, 15, f"{lab}: dashboard\nMinMaxCache (L1,\nin-memory interval tree)", "#e8f1fb", size=6)
ax.text(66, 87.5, "...", fontsize=9, ha="center")

# shared L2
box(8, 42, 84, 26, "", "#fff4e5")
ax.text(50, 64.5, "Shared L2: Redis 7.2 API (Memurai 4.1.2)", ha="center", fontsize=7, fontweight="bold")
box(11, 45, 24, 15, "Span index\nZSET per measure\n(score = span start)", "white", size=5.8)
box(38, 45, 24, 15, "Span payloads\nbinary + CRC32\n(ACL: ~mmc:*)", "white", size=5.8)
box(65, 45, 24, 15, "Epoch counter +\ninvalidation log\n(Lua, atomic)", "white", size=5.8)

# database + writer
box(1, 6, 55, 20, "InfluxDB 2.7 (NoSQL time-series DBMS)\nraw points, Flux min/max aggregation", "#eaf6ea", size=6.2)
box(66, 6, 26, 20, "Ingest / update\n(late-arriving\nreadings)", "#f3e8f8", size=6.2)

for x in [16, 50, 84]:
    arrow(x - 4, 80, x - 4, 68.5, color="#1f77b4")
    arrow(x + 4, 68.5, x + 4, 80, color="#1f77b4")
ax.text(50, 73.6, "sync invalidations, fetch unseen spans  |  guarded write-through", ha="center", fontsize=5.6, color="#1f77b4",
        bbox=dict(fc="white", ec="none", pad=.2))
arrow(4, 80, 4, 26.5, color="#2ca02c")
ax.text(5.5, 32, "cache miss:\nerror-bounded\nmin-max query", fontsize=5.6, color="#2ca02c", ha="left")
arrow(65.5, 16, 57, 16, color="#9467bd")
ax.text(61.2, 19, "write", fontsize=5.8, ha="center", color="#9467bd")
arrow(80, 26.5, 80, 42, "invalidate range", color="#9467bd", tx=-1)
fig.tight_layout(pad=.1)
fig.savefig(OUT, dpi=300)
print(OUT)
