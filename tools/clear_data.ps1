# Deneme verilerini temizler: ClickHouse tablolarındaki satırları siler (tabloların kendisi kalır).
# Kullanım (proje kök klasöründen):  powershell -File tools/clear_data.ps1
# Yeni bir deneye başlamadan önce ya da sahte veriyle denemeden sonra çalıştırılır.

$tables = "traffic_metrics", "signal_decisions", "latency_log", "pipeline_stats", "run_summary"

foreach ($t in $tables) {
    # Sorgu stdin ile gönderilir (PowerShell tırnak sorunlarını önlemek için).
    # Kullanıcı/parola, ClickHouse kapsayıcısının kendi ortam değişkenlerinden okunur; betikte parola yoktur.
    "TRUNCATE TABLE traffic.$t" | docker exec -i clickhouse sh -c 'clickhouse-client --user $CLICKHOUSE_USER --password $CLICKHOUSE_PASSWORD'
    if ($LASTEXITCODE -ne 0) { Write-Error "$t temizlenemedi"; exit 1 }
    Write-Host "temizlendi: traffic.$t"
}
