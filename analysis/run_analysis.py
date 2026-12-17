"""Deney sonuçlarından rapor tablolarını ve grafiklerini üretir.

Kullanım:
    python run_analysis.py --input runs.csv              # gerçek sonuçlar -> analysis/output/
    python run_analysis.py --input output_fake/runs_FAKE.csv   # sahte deneme -> analysis/output_fake/

Dosyada `fake=1` sütunu varsa çıktılar otomatik olarak sahte sayılır: filigran eklenir ve
git'e girmeyen output_fake/ klasörüne yazılır.
"""
import argparse
import os
import sys

from plots import make_all
from summarize import RunsError, coverage_warnings, is_fake, load_runs, summary_table, to_markdown

HERE = os.path.dirname(os.path.abspath(__file__))


def main():
    for stream in (sys.stdout, sys.stderr):  # Windows konsolunda Türkçe karakterler
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    ap = argparse.ArgumentParser(description="Deney sonuçlarının tablo ve grafikleri")
    ap.add_argument("--input", required=True, help="runs.csv yolu")
    ap.add_argument("--out", help="çıktı klasörü (varsayılan: output/ ya da sahte veride output_fake/)")
    args = ap.parse_args()

    try:
        runs = load_runs(args.input)
    except (RunsError, FileNotFoundError) as e:
        print(f"HATA: {e}", file=sys.stderr)
        return 1

    fake = is_fake(runs)
    out_dir = args.out or os.path.join(HERE, "output_fake" if fake else "output")
    os.makedirs(out_dir, exist_ok=True)
    if fake:
        print("UYARI: SAHTE VERİ. Çıktılar filigranlı; rapora konmaz.")
    for w in coverage_warnings(runs):
        print(f"UYARI: {w}")

    summary = summary_table(runs)
    summary.round(4).to_csv(os.path.join(out_dir, "summary.csv"), index=False)
    with open(os.path.join(out_dir, "summary.md"), "w", encoding="utf-8") as f:
        f.write(to_markdown(summary, fake=fake))
    figures = make_all(runs, summary, out_dir, fake)

    print(f"{len(runs)} koşu okundu -> {out_dir}")
    print("  summary.csv, summary.md, " + ", ".join(os.path.basename(p) for p in figures))
    return 0


if __name__ == "__main__":
    sys.exit(main())
