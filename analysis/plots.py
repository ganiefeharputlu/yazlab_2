"""Rapor grafikleri (statik PNG, açık zemin).

Renkler: sabit süreli = mavi, adaptif = turuncu (renk körlüğü denetiminden geçmiş çift).
Turuncunun beyaz zemindeki kontrastı düşük olduğu için çubuk değerleri yazı olarak da gösterilir.
"""
import os

import matplotlib

matplotlib.use("Agg")  # ekransız çizim
import matplotlib.pyplot as plt  # noqa: E402

from metrics import METRICS, MODE_LABELS, SCENARIO_LABELS  # noqa: E402

COLORS = {"fixed": "#257de0", "adaptive": "#f47230"}
INK, INK_2 = "#191919", "#666666"
GRID, AXIS, SURFACE = "#e7e7e7", "#c2c2c2", "#ffffff"
DPI = 200

plt.rcParams.update({
    "font.size": 9, "axes.titlesize": 10, "axes.titleweight": "bold",
    "axes.edgecolor": AXIS, "axes.labelcolor": INK_2, "text.color": INK,
    "xtick.color": INK_2, "ytick.color": INK_2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "axes.grid.axis": "y", "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.axisbelow": True, "figure.facecolor": SURFACE, "axes.facecolor": SURFACE,
})


def _fmt(v, metric):
    return f"{v:.0f}" if metric == "throughput" or abs(v) >= 100 else f"{v:.1f}"


def _watermark(fig, fake):
    if fake:
        fig.text(0.5, 0.5, "SAHTE VERİ – TEST", ha="center", va="center", rotation=25,
                 fontsize=42, color="#ec4647", alpha=0.22, weight="bold", zorder=100)


def _metric_axes(ax, runs, summary, metric):
    """Bir göstergenin senaryo x mod çubuk grafiği; çubuk = ortalama, çizgi = std, nokta = tek seed."""
    m = next(x for x in METRICS if x["col"] == metric)
    sm = summary[summary["metric"] == metric]
    width = 0.36
    for i, (_, r) in enumerate(sm.iterrows()):
        for j, mode in enumerate(("fixed", "adaptive")):
            x = i + (j - 0.5) * width
            mean, std = r[f"{mode}_mean"], r[f"{mode}_std"]
            ax.bar(x, mean, width, color=COLORS[mode], edgecolor=SURFACE, linewidth=1.5,
                   label=MODE_LABELS[mode] if i == 0 else None, zorder=2)
            ax.errorbar(x, mean, yerr=std, color=INK, capsize=3, linewidth=1, zorder=3)
            seeds = runs[(runs["scenario"] == r["scenario"]) & (runs["mode"] == mode)][metric]
            ax.scatter([x] * len(seeds), seeds, s=10, color=SURFACE, edgecolor=INK, linewidth=0.7, zorder=4)
            top = max(mean + (0 if std != std else std), seeds.max())
            ax.annotate(_fmt(mean, metric), (x, top), xytext=(0, 3), textcoords="offset points",
                        ha="center", va="bottom", fontsize=7.5, color=INK, zorder=5)
    ax.set_xticks(range(len(sm)), [SCENARIO_LABELS.get(s, s) for s in sm["scenario"]])
    ax.set_ylabel(m["unit"])
    arrow = "↓ daha iyi" if m["better"] == "lower" else "↑ daha iyi"
    ax.set_title(f"{m['label']}  ({arrow})", loc="left")
    ax.margins(y=0.12)
    ax.set_ylim(bottom=0)


def plot_metric(runs, summary, metric, path, fake):
    fig, ax = plt.subplots(figsize=(6, 3.6))
    _metric_axes(ax, runs, summary, metric)
    ax.legend(frameon=False, loc="upper left", bbox_to_anchor=(0, -0.12), ncol=2)
    _watermark(fig, fake)
    fig.tight_layout()
    fig.savefig(path, dpi=DPI)
    plt.close(fig)


def plot_all_metrics(runs, summary, path, fake):
    fig, axes = plt.subplots(2, 3, figsize=(14, 7.5))
    for ax, m in zip(axes.flat, METRICS):
        _metric_axes(ax, runs, summary, m["col"])
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, loc="lower center", ncol=2, fontsize=10)
    fig.suptitle("Sabit süreli ve adaptif kontrol: senaryolara göre göstergeler "
                 "(çubuk = ortalama, çizgi = std, nokta = tek seed)", x=0.01, ha="left", fontsize=11, weight="bold")
    _watermark(fig, fake)
    fig.tight_layout(rect=(0, 0.04, 1, 0.97))
    fig.savefig(path, dpi=DPI)
    plt.close(fig)


def plot_improvement(summary, path, fake):
    """Her senaryo için ayrı panel: göstergelere göre adaptif kontrolün yüzde iyileşmesi."""
    scenarios = list(dict.fromkeys(summary["scenario"]))
    fig, axes = plt.subplots(1, len(scenarios), figsize=(4.2 * len(scenarios), 3.8), sharex=True, squeeze=False)
    err = summary["paired_improvement_std"].fillna(0)
    # Eksen, hata çizgilerinin uçlarını ve yanlarındaki yazıları da içine alacak kadar geniş
    lo = min(0, (summary["improvement_pct"] - err).min())
    hi = max(0, (summary["improvement_pct"] + err).max())
    span = hi - lo
    lo, hi = lo - (0.22 * span if lo < 0 else 0.03 * span), hi + 0.22 * span
    for ax, scenario in zip(axes[0], scenarios):
        sdf = summary[summary["scenario"] == scenario].iloc[::-1]
        y = range(len(sdf))
        vals = sdf["improvement_pct"].tolist()
        errs = sdf["paired_improvement_std"].fillna(0).tolist()
        ax.barh(y, vals, height=0.6, color=COLORS["adaptive"], edgecolor=SURFACE, linewidth=1.5, zorder=2)
        ax.errorbar(vals, y, xerr=errs, fmt="none", color=INK, capsize=2.5, linewidth=0.9, zorder=3)
        for yi, v, e in zip(y, vals, errs):
            # Yazı, hata çizgisinin bittiği yerin ötesine konur; çizgiyle çakışmaz
            end = v + e if v >= 0 else v - e
            ax.annotate(f"{v:+.1f}%", (end, yi), xytext=(4 if v >= 0 else -4, 0), textcoords="offset points",
                        va="center", ha="left" if v >= 0 else "right", fontsize=8, color=INK, zorder=4)
        ax.axvline(0, color=AXIS, linewidth=1, zorder=1)
        ax.set_yticks(list(y), sdf["label"].tolist())
        ax.set_title(SCENARIO_LABELS.get(scenario, scenario), loc="left")
        ax.grid(axis="x", color=GRID, linewidth=0.6)
        ax.grid(axis="y", visible=False)
        ax.set_xlim(lo, hi)
        ax.set_xlabel("İyileşme (%)")
    for ax in axes[0][1:]:
        ax.tick_params(labelleft=False)
    fig.suptitle("Adaptif kontrolün sabit süreliye göre iyileşmesi (pozitif = daha iyi; çizgi = seed'ler arası std)",
                 x=0.01, ha="left", fontsize=11, weight="bold")
    _watermark(fig, fake)
    fig.tight_layout(rect=(0, 0, 1, 0.93))
    fig.savefig(path, dpi=DPI)
    plt.close(fig)


def make_all(runs, summary, out_dir, fake):
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for m in METRICS:
        p = os.path.join(out_dir, f"fig_{m['col']}.png")
        plot_metric(runs, summary, m["col"], p, fake)
        paths.append(p)
    for name, fn in (("fig_all_metrics.png", lambda p: plot_all_metrics(runs, summary, p, fake)),
                     ("fig_improvement.png", lambda p: plot_improvement(summary, p, fake))):
        p = os.path.join(out_dir, name)
        fn(p)
        paths.append(p)
    return paths
