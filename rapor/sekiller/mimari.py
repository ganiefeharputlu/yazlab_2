"""Rapordaki genel mimari şeklini (mimari.png) çizer.

Çalıştırma (repo kökünden):  analysis/.venv/Scripts/python rapor/sekiller/mimari.py
"""

from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).with_name("mimari.png")

INK = "#1f2933"
MUTED = "#52606d"
DATA = "#257de0"      # veri akışı (analiz yolu)
CONTROL = "#f47230"   # kontrol akışı (karar yolu)
STORE = "#7b8794"     # saklama / izleme

# (x, y, genişlik, yükseklik, başlık, alt yazı)
BOXES = {
    "sumo":  (0.2, 3.6, 2.6, 1.3, "SUMO + Producer", "TraCI, 15 şerit / sim-sn"),
    "kafka": (4.4, 3.6, 2.6, 1.3, "Kafka (KRaft)", "3 topic"),
    "spark": (8.6, 3.6, 2.6, 1.3, "Spark Structured\nStreaming", "20 sn pencere, 10 sn kayma"),
    "ctrl":  (4.4, 0.9, 2.6, 1.3, "Karar servisi", "eşik + hysteresis"),
    "ch":    (8.6, 0.9, 2.6, 1.3, "ClickHouse", "5 tablo"),
    "graf":  (12.2, 0.9, 2.4, 1.3, "Grafana", "13 panel, 5 sn yenileme"),
}


def box(ax, key, color):
    x, y, w, h, title, sub = BOXES[key]
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.15",
                                linewidth=1.6, edgecolor=color, facecolor="white"))
    ax.text(x + w / 2, y + h * 0.62, title, ha="center", va="center", fontsize=10.5, color=INK, weight="bold")
    ax.text(x + w / 2, y + h * 0.2, sub, ha="center", va="center", fontsize=8.5, color=MUTED)


def arrow(ax, start, end, color, label, label_xy, rad=0.0):
    ax.add_patch(FancyArrowPatch(start, end, arrowstyle="-|>", mutation_scale=14, linewidth=1.6,
                                 color=color, connectionstyle=f"arc3,rad={rad}"))
    ax.text(*label_xy, label, ha="center", va="center", fontsize=8.5, color=INK,
            bbox=dict(boxstyle="round,pad=0.2", facecolor="white", edgecolor="none"))


def main():
    fig, ax = plt.subplots(figsize=(11.5, 4.6), dpi=200)
    ax.set_xlim(0, 14.8)
    ax.set_ylim(0.3, 5.4)
    ax.axis("off")

    box(ax, "sumo", DATA)
    box(ax, "kafka", DATA)
    box(ax, "spark", DATA)
    box(ax, "ctrl", CONTROL)
    box(ax, "ch", STORE)
    box(ax, "graf", STORE)

    # Veri yolu
    arrow(ax, (2.8, 4.45), (4.4, 4.45), DATA, "traffic.raw", (3.6, 4.72))
    arrow(ax, (7.0, 4.45), (8.6, 4.45), DATA, "traffic.raw", (7.8, 4.72))
    arrow(ax, (8.6, 3.95), (7.0, 3.95), DATA, "traffic.metrics", (7.8, 3.68))
    arrow(ax, (9.9, 3.6), (9.9, 2.2), STORE, "pencere özeti\nkayıt/sn", (10.6, 2.9))

    # Kontrol yolu
    arrow(ax, (5.4, 3.6), (5.4, 2.2), CONTROL, "traffic.metrics", (4.55, 2.9))
    arrow(ax, (6.0, 2.2), (6.0, 3.6), CONTROL, "signal.decisions", (6.9, 2.9))
    arrow(ax, (4.4, 3.95), (2.8, 3.95), CONTROL, "signal.decisions", (3.6, 3.68))

    # Producer -> ClickHouse (karar günlüğü, gecikme), kutuların altından dolaşır
    ax.plot([1.5, 1.5, 9.3], [3.6, 0.5, 0.5], color=STORE, linewidth=1.6)
    ax.add_patch(FancyArrowPatch((9.3, 0.5), (9.3, 0.9), arrowstyle="-|>", mutation_scale=14, linewidth=1.6, color=STORE))
    ax.text(3.0, 0.72, "karar günlüğü, uçtan uca gecikme", ha="left", va="center", fontsize=8.5, color=INK)

    # İzleme
    arrow(ax, (11.2, 1.55), (12.2, 1.55), STORE, "SQL", (11.7, 1.82))

    ax.text(0.2, 5.25, "Analiz yolu", color=DATA, fontsize=9, weight="bold")
    ax.text(1.9, 5.25, "Kontrol yolu", color=CONTROL, fontsize=9, weight="bold")
    ax.text(3.7, 5.25, "Saklama ve izleme", color=STORE, fontsize=9, weight="bold")

    fig.tight_layout()
    fig.savefig(OUT, bbox_inches="tight", facecolor="white")
    print(f"yazıldı: {OUT}")


if __name__ == "__main__":
    main()
