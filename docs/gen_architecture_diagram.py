import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

BG = "#0a0d13"
PANEL = "#10141d"
BORDER = "#2a3242"
TEXT = "#e6e9ef"
MUTED = "#7a8699"
AMBER = "#ffb454"
CYAN = "#5ec8d8"
RED = "#ff5c6c"

fig, ax = plt.subplots(figsize=(11, 7), dpi=200)
fig.patch.set_facecolor(BG)
ax.set_facecolor(BG)
ax.set_xlim(0, 11)
ax.set_ylim(0, 7)
ax.axis("off")

nodes = [
    # (x, y, w, h, label, sublabel, color)
    (0.5, 5.6, 2.6, 1.0, "Binance WebSocket", "live crypto trade ticks", CYAN),
    (0.5, 4.0, 2.6, 1.0, "Producer", "producer/binance_ws_client.py\nproducer/kafka_producer.py", AMBER),
    (0.5, 2.4, 2.6, 1.0, "Kafka / Redpanda", "topic: price-ticks\npartitioned by symbol", AMBER),
    (4.0, 2.4, 2.8, 1.0, "Stream Consumer", "consumer/stream_processor.py\nsliding-window aggregation", AMBER),
    (7.6, 2.4, 2.9, 1.0, "ML Scorer", "ml/scorer.py\nIsolation Forest", RED),
    (4.0, 0.6, 2.8, 1.0, "ClickHouse", "consumer/clickhouse_writer.py\nMergeTree, batched writes", CYAN),
    (7.6, 0.6, 2.9, 1.0, "Flask Dashboard", "dashboard/app.py\nKPIs · chart · log console", CYAN),
]

boxes = {}
for x, y, w, h, label, sub, color in nodes:
    box = FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.02,rounding_size=0.08",
        linewidth=1.3, edgecolor=color, facecolor=PANEL, zorder=3,
    )
    ax.add_patch(box)
    ax.text(x + w / 2, y + h - 0.22, label, ha="center", va="top",
             color=TEXT, fontsize=11, fontweight="bold", family="monospace", zorder=4)
    ax.text(x + w / 2, y + h - 0.48, sub, ha="center", va="top",
             color=MUTED, fontsize=7.3, family="monospace", zorder=4, linespacing=1.6)
    boxes[label] = (x, y, w, h)

def arrow(a, b, color=MUTED, curve=0.0):
    ax1, ay1, aw, ah = boxes[a]
    bx1, by1, bw, bh = boxes[b]
    start = (ax1 + aw / 2, ay1)
    end = (bx1 + bw / 2, by1 + bh)
    if ay1 > by1:  # source above target roughly same column -> vertical
        start = (ax1 + aw / 2, ay1)
        end = (bx1 + bw / 2, by1 + bh)
    arr = FancyArrowPatch(start, end, arrowstyle="-|>", mutation_scale=14,
                           color=color, linewidth=1.2, zorder=2,
                           connectionstyle=f"arc3,rad={curve}")
    ax.add_patch(arr)

arrow("Binance WebSocket", "Producer")
arrow("Producer", "Kafka / Redpanda")

# horizontal-ish connections
def harrow(a, b, color=MUTED):
    ax1, ay1, aw, ah = boxes[a]
    bx1, by1, bw, bh = boxes[b]
    start = (ax1 + aw, ay1 + ah / 2)
    end = (bx1, by1 + bh / 2)
    arr = FancyArrowPatch(start, end, arrowstyle="-|>", mutation_scale=14,
                           color=color, linewidth=1.2, zorder=2)
    ax.add_patch(arr)

harrow("Kafka / Redpanda", "Stream Consumer")
harrow("Stream Consumer", "ML Scorer")
arrow("Stream Consumer", "ClickHouse")
harrow("ClickHouse", "Flask Dashboard")

ax.text(5.5, 6.6, "Real-Time Streaming Pipeline with Live ML Scoring",
        ha="center", color=TEXT, fontsize=14, fontweight="bold", family="sans-serif")

plt.tight_layout()
plt.savefig("/home/claude/realtime-ml-pipeline/docs/architecture.png",
            facecolor=BG, bbox_inches="tight")
print("saved")
