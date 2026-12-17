"""runs.csv'yi okur, doğrular; senaryo/mod özetini ve adaptif kontrolün yüzde iyileşmesini hesaplar."""
import pandas as pd

from metrics import (FAKE_FLAG_COLUMN, KEY_COLUMNS, METRICS, MODE_ALIASES, MODE_LABELS,
                     MODE_ORDER, REQUIRED_COLUMNS, SCENARIO_LABELS, SCENARIO_ORDER)


class RunsError(ValueError):
    """Sonuç dosyası beklenen biçimde değil."""


def load_runs(path):
    df = pd.read_csv(path)
    df.columns = [c.strip() for c in df.columns]

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise RunsError(f"Eksik sütun(lar): {missing}. Beklenen: {REQUIRED_COLUMNS}")

    df["scenario"] = df["scenario"].astype(str).str.strip()
    df["mode"] = df["mode"].astype(str).str.strip().str.lower().map(MODE_ALIASES)
    if df["mode"].isna().any():
        raise RunsError(f"Tanınmayan mod değeri var. Geçerli değerler: {sorted(MODE_ALIASES)}")

    for m in METRICS:
        df[m["col"]] = pd.to_numeric(df[m["col"]], errors="raise")

    dup = df.duplicated(KEY_COLUMNS)
    if dup.any():
        raise RunsError(f"Aynı senaryo/mod/seed birden fazla kez var:\n{df.loc[dup, KEY_COLUMNS]}")
    return df


def is_fake(df):
    return FAKE_FLAG_COLUMN in df.columns and bool((df[FAKE_FLAG_COLUMN] == 1).any())


def coverage_warnings(df):
    """Eksik koşuları (ör. bir senaryoda 3'ten az seed) uyarı olarak döndürür; hesap yine yapılır."""
    warnings = []
    for scenario in SCENARIO_ORDER:
        for mode in MODE_ORDER:
            n = len(df[(df["scenario"] == scenario) & (df["mode"] == mode)])
            if n < 3:
                warnings.append(f"{scenario}/{mode}: {n} koşu var (en az 3 seed bekleniyor)")
    extra = sorted(set(df["scenario"]) - set(SCENARIO_ORDER))
    if extra:
        warnings.append(f"Tanımsız senaryo(lar) özete alınmadı: {extra}")
    return warnings


def improvement(fixed, adaptive, better):
    """Adaptif kontrolün sabit süreliye göre yüzde iyileşmesi; pozitif = daha iyi."""
    if fixed == 0:
        return float("nan")
    if better == "lower":
        return (fixed - adaptive) / fixed * 100
    return (adaptive - fixed) / fixed * 100


def summary_table(df):
    """Uzun biçimli özet: her senaryo x gösterge için iki modun ortalama/std'si ve iyileşme."""
    rows = []
    for scenario in [s for s in SCENARIO_ORDER if s in set(df["scenario"])]:
        sdf = df[df["scenario"] == scenario]
        fixed = sdf[sdf["mode"] == "fixed"].set_index("seed")
        adaptive = sdf[sdf["mode"] == "adaptive"].set_index("seed")
        paired_seeds = sorted(set(fixed.index) & set(adaptive.index))
        for m in METRICS:
            col, better = m["col"], m["better"]
            f_mean, a_mean = fixed[col].mean(), adaptive[col].mean()
            # Eşleştirilmiş fark: aynı seed (aynı trafik talebi) altında iki modun karşılaştırılması
            paired = pd.Series([improvement(fixed.at[s, col], adaptive.at[s, col], better)
                                for s in paired_seeds], dtype="float64")
            rows.append({
                "scenario": scenario,
                "metric": col,
                "label": m["label"],
                "unit": m["unit"],
                "better": better,
                "fixed_mean": f_mean, "fixed_std": fixed[col].std(ddof=1), "fixed_n": len(fixed),
                "adaptive_mean": a_mean, "adaptive_std": adaptive[col].std(ddof=1), "adaptive_n": len(adaptive),
                "improvement_pct": improvement(f_mean, a_mean, better),
                "paired_improvement_mean": paired.mean(),
                "paired_improvement_std": paired.std(ddof=1),
                "paired_n": len(paired),
            })
    return pd.DataFrame(rows)


def _pm(mean, std, digits):
    if pd.isna(std):
        return f"{mean:.{digits}f}"
    return f"{mean:.{digits}f} ± {std:.{digits}f}"


def to_markdown(summary, fake=False):
    """Rapora kopyalanabilir Markdown tabloları (her senaryo için bir tablo)."""
    lines = []
    if fake:
        lines += ["> **SAHTE VERİ – TEST.** Bu tablolar gerçek simülasyon sonucu değildir; rapora konmaz.", ""]
    lines += ["Değerler: seed'ler üzerinden ortalama ± standart sapma. "
              "İyileşme: adaptif kontrolün sabit süreliye göre yüzde farkı (pozitif = daha iyi).", ""]
    for scenario, sdf in summary.groupby("scenario", sort=False):
        n = int(sdf["fixed_n"].iloc[0])
        lines += [f"### {SCENARIO_LABELS.get(scenario, scenario)} (n = {n} seed)", "",
                  f"| Gösterge | {MODE_LABELS['fixed']} | {MODE_LABELS['adaptive']} | İyileşme (%) |",
                  "|---|---:|---:|---:|"]
        for _, r in sdf.iterrows():
            digits = 0 if r["metric"] == "throughput" else 2
            imp = r["improvement_pct"]
            imp_s = _pm(imp, r["paired_improvement_std"], 1)
            imp_s = ("+" if imp > 0 else "") + imp_s
            lines.append(f"| {r['label']} ({r['unit']}) | {_pm(r['fixed_mean'], r['fixed_std'], digits)} | "
                         f"{_pm(r['adaptive_mean'], r['adaptive_std'], digits)} | {imp_s} |")
        lines.append("")
    lines += ["İyileşme sütunundaki ± değeri, aynı seed altında eşleştirilmiş karşılaştırmaların standart sapmasıdır.", ""]
    return "\n".join(lines)
