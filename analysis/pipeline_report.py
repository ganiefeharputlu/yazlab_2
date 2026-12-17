"""Veri hattı performans raporu: ClickHouse'tan gecikme ve işleme hızını koşu bazında özetler.

Rapordaki "uçtan uca gecikme" ve "saniyede işlenen kayıt" göstergeleri bu betikten gelir.

    python pipeline_report.py                      # tüm koşular -> output/pipeline.{csv,md}
    python pipeline_report.py --run-id demo --out output_fake --fake

Bağlantı bilgileri sırasıyla .env.example, .env ve ortam değişkenlerinden (CLICKHOUSE_*) okunur;
sonraki öncekini ezer (docker compose ile aynı varsayılanlar).
"""
import argparse
import os
import sys

import clickhouse_connect
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

# Her koşu için: Spark işleme gecikmesi (pencerenin son verisi -> özetin yazılması).
# Spark bir pencereyi ancak daha yeni veri gelince kapatır; bu yüzden bir koşunun son pencereleri
# bir sonraki koşu başlayana kadar bekleyip çok geç yazılabilir. Koşunun son verisinden
# {cutoff} saniyeden sonra yazılan pencereler "geç kapanan" sayılır ve gecikme hesabına girmez.
SPARK_DELAY_SQL = """
SELECT run_id,
       any(scenario) AS scenario, any(mode) AS mode, any(seed) AS seed,
       countIf(on_time) AS windows,
       countIf(NOT on_time) AS late_windows,
       sumIf(record_count, on_time) AS records,
       min(window_start) AS started, maxIf(processed_at, on_time) AS finished,
       avgIf(delay_ms, on_time) / 1000 AS spark_delay_avg_s,
       quantileIf(0.95)(delay_ms, on_time) / 1000 AS spark_delay_p95_s,
       maxIf(delay_ms, on_time) / 1000 AS spark_delay_max_s
FROM (
    SELECT m.*, dateDiff('millisecond', m.last_event_time, m.processed_at) AS delay_ms,
           m.processed_at <= r.run_last_event + toIntervalSecond({cutoff:UInt32}) AS on_time
    FROM traffic.traffic_metrics AS m
    INNER JOIN (SELECT run_id, max(last_event_time) AS run_last_event
                FROM traffic.traffic_metrics GROUP BY run_id) AS r ON m.run_id = r.run_id
    {where}
)
GROUP BY run_id ORDER BY started
"""

# Uçtan uca gecikme: SUMO'da üretilen verinin kararla SUMO'ya geri dönmesine kadar geçen süre
E2E_SQL = """
SELECT run_id, count() AS decisions,
       avg(e2e_latency_ms) / 1000 AS e2e_avg_s,
       quantile(0.5)(e2e_latency_ms) / 1000 AS e2e_p50_s,
       quantile(0.95)(e2e_latency_ms) / 1000 AS e2e_p95_s,
       max(e2e_latency_ms) / 1000 AS e2e_max_s
FROM traffic.latency_log {where}
GROUP BY run_id
"""

# İşleme hızı: Spark'ın mikro-grup başına ölçtüğü kayıt/sn; koşunun zaman aralığına göre eşlenir
RATE_SQL = """
SELECT avg(records_per_second) AS rps_avg, max(records_per_second) AS rps_max
FROM traffic.pipeline_stats
WHERE ts BETWEEN {start:DateTime64(3)} AND {end:DateTime64(3)} AND batch_rows > 0
"""

LABELS = {
    "run_id": "Koşu", "scenario": "Senaryo", "mode": "Mod", "windows": "Pencere",
    "late_windows": "Geç kapanan", "records": "Kayıt",
    "rps_avg": "Kayıt/sn (ort.)", "rps_max": "Kayıt/sn (en yüksek)",
    "spark_delay_avg_s": "Spark gecikmesi ort. (s)", "spark_delay_p95_s": "Spark gecikmesi p95 (s)",
    "decisions": "Karar", "e2e_avg_s": "Uçtan uca ort. (s)", "e2e_p95_s": "Uçtan uca p95 (s)",
}


def read_dotenv(path):
    values = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    values[k.strip()] = v.strip()
    return values


def connect():
    # docker compose ile aynı mantık: .env yoksa .env.example'daki varsayılanlar geçerlidir
    env = {**read_dotenv(os.path.join(ROOT, ".env.example")), **read_dotenv(os.path.join(ROOT, ".env")),
           **os.environ}
    missing = [k for k in ("CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD") if not env.get(k)]
    if missing:
        raise SystemExit(f"HATA: {missing} tanımlı değil (.env dosyası ya da ortam değişkeni gerekli)")
    return clickhouse_connect.get_client(
        host=env.get("CLICKHOUSE_HOST", "localhost"), port=int(env.get("CLICKHOUSE_HTTP_PORT", 8123)),
        username=env["CLICKHOUSE_USER"], password=env["CLICKHOUSE_PASSWORD"],
        database=env.get("CLICKHOUSE_DB", "traffic"))


def build_report(client, run_id=None, cutoff_s=30):
    params = {"run": run_id} if run_id else {}
    runs = client.query_df(
        SPARK_DELAY_SQL.replace("{where}", "WHERE m.run_id = {run:String}" if run_id else ""),
        parameters={**params, "cutoff": cutoff_s})
    # Yalnızca geç kapanan pencereleri olan koşu (ör. önceki bir denemenin artığı) özete alınmaz
    only_late = runs[runs["windows"] == 0]
    for r in only_late.itertuples():
        print(f"NOT: {r.run_id} koşusunun yalnızca geç kapanan {r.late_windows} penceresi var; özete alınmadı.")
    runs = runs[runs["windows"] > 0].reset_index(drop=True)
    if runs.empty:
        return runs
    e2e = client.query_df(E2E_SQL.replace("{where}", "WHERE run_id = {run:String}" if run_id else ""),
                          parameters=params)
    if e2e.empty:  # karar kaydı yok: boş sonuçta sütun da gelmez
        e2e = pd.DataFrame(columns=["run_id", "decisions", "e2e_avg_s", "e2e_p50_s", "e2e_p95_s", "e2e_max_s"])
    rates = [client.query_df(RATE_SQL, parameters={"start": r.started, "end": r.finished}).iloc[0]
             for r in runs.itertuples()]
    runs = pd.concat([runs, pd.DataFrame(rates).reset_index(drop=True)], axis=1)
    return runs.merge(e2e, on="run_id", how="left")


def to_markdown(df, fake):
    cols = [c for c in LABELS if c in df.columns]
    lines = []
    if fake:
        lines += ["> **SAHTE VERİ – TEST.** Bu tablo gerçek deney sonucu değildir; rapora konmaz.", ""]
    lines += ["| " + " | ".join(LABELS[c] for c in cols) + " |",
              "|" + "|".join("---" if c in ("run_id", "scenario", "mode") else "---:" for c in cols) + "|"]
    for _, r in df.iterrows():
        cells = []
        for c in cols:
            v = r[c]
            if pd.isna(v):
                cells.append("–")  # ör. karar servisi yoksa uçtan uca gecikme ölçülemez
            elif c in ("windows", "late_windows", "records", "decisions"):
                cells.append(str(int(v)))
            elif isinstance(v, float):
                cells.append(f"{v:.1f}" if c.startswith("rps") else f"{v:.2f}")
            else:
                cells.append(str(v))
        lines.append("| " + " | ".join(cells) + " |")
    lines += ["", "Spark gecikmesi: pencerenin son verisinin üretilmesi ile özetin yazılması arası. "
              "Uçtan uca: verinin üretilmesi ile kararın SUMO'da uygulanması arası (– : karar kaydı yok). "
              "Geç kapanan: koşu bittikten sonra ancak yeni veri gelince yazılan pencereler; "
              "gecikme ve hız hesabına katılmamıştır.", ""]
    return "\n".join(lines)


def main():
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description="Veri hattı gecikme ve hız raporu")
    ap.add_argument("--run-id", help="yalnızca bu koşu (varsayılan: hepsi)")
    ap.add_argument("--out", default=os.path.join(HERE, "output"))
    ap.add_argument("--fake", action="store_true", help="sahte veriyle deneme; tabloya uyarı eklenir")
    ap.add_argument("--late-cutoff", type=int, default=30,
                    help="koşunun son verisinden kaç sn sonra yazılan pencere 'geç kapanan' sayılsın (vars. 30)")
    args = ap.parse_args()

    report = build_report(connect(), args.run_id, args.late_cutoff)
    if report.empty:
        print("Özetlenecek koşu yok (traffic_metrics'te bu koşuya ait zamanında yazılmış pencere bulunamadı).")
        return 1
    os.makedirs(args.out, exist_ok=True)
    report.to_csv(os.path.join(args.out, "pipeline.csv"), index=False)
    with open(os.path.join(args.out, "pipeline.md"), "w", encoding="utf-8") as f:
        f.write(to_markdown(report, args.fake))
    print(f"{len(report)} koşu -> {args.out}  (pipeline.csv, pipeline.md)")
    print(to_markdown(report, args.fake))
    return 0


if __name__ == "__main__":
    sys.exit(main())
