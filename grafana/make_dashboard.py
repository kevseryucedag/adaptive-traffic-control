"""Grafana dashboard'unu koddan üretir (provisioning; elle ayar yok).

Çıktı: grafana/provisioning/dashboards/traffic-live.json
Kullanım (repo kökünden): python grafana/make_dashboard.py
Veri kaynağı: ClickHouse (uid "clickhouse"); tablolar ve görünümler docs/contracts.md Bölüm 12-13.
"""
import json
from pathlib import Path

OUT = Path(__file__).resolve().parent / "provisioning" / "dashboards" / "traffic-live.json"
DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
RUN = "run_id = '${run_id}'"
JUNCTIONS = ["J1", "J2", "J3"]

LEVEL_MAP = [{"type": "value", "options": {
    "low": {"text": "DÜŞÜK", "color": "green", "index": 0},
    "medium": {"text": "ORTA", "color": "orange", "index": 1},
    "high": {"text": "YÜKSEK", "color": "red", "index": 2}}}]

_next_id = 0


def pid():
    global _next_id
    _next_id += 1
    return _next_id


def target(sql, fmt="table"):
    return {"refId": "A", "datasource": DS, "editorType": "sql", "rawSql": " ".join(sql.split()),
            "format": 0 if fmt == "timeseries" else 1, "queryType": fmt}


def stat(title, sql, x, y, w=4, h=4, unit="none", mappings=None, thresholds=None, desc="", no_value="veri yok",
         fields=""):
    steps = thresholds or [{"color": "blue", "value": None}]
    return {"id": pid(), "type": "stat", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql)],
            "fieldConfig": {"defaults": {"unit": unit, "mappings": mappings or [], "noValue": no_value,
                                         "color": {"mode": "thresholds"},
                                         "thresholds": {"mode": "absolute", "steps": steps}},
                            "overrides": []},
            "options": {"reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": fields},
                        "colorMode": "background", "graphMode": "none", "textMode": "value",
                        "justifyMode": "center", "orientation": "auto", "wideLayout": True}}


def timeseries(title, sql, x, y, w=12, h=8, unit="none", desc="", display="${__field.labels.junction_id}",
               no_value="veri yok"):
    return {"id": pid(), "type": "timeseries", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, "timeseries")],
            "fieldConfig": {"defaults": {"unit": unit, "displayName": display, "noValue": no_value,
                                         "custom": {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 10,
                                                    "showPoints": "never", "spanNulls": True}},
                            "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "none"}}}


def junction_series(column):
    return f"""SELECT toDateTime64(t1 / 1000, 3) AS time, junction_id, {column}
               FROM metrics WHERE {RUN} ORDER BY time"""


panels = []

# --- Satır 1: kavşakların anlık düzeyi + durum tablosu
for i, j in enumerate(JUNCTIONS):
    panels.append(stat(f"{j} yoğunluk düzeyi",
                       f"SELECT level FROM metrics WHERE {RUN} AND junction_id = '{j}' "
                       f"ORDER BY window_start DESC LIMIT 1",
                       x=4 * i, y=0, mappings=LEVEL_MAP, fields="/^level$/", desc="Son 30 sn'lik pencerenin düzeyi (Spark)"))

table = {"id": pid(), "type": "table", "title": "Kavşak durumu ve seçili sinyal planı", "datasource": DS,
         "description": "Her kavşağın son penceresi; sinyal planı SUMO'da o an uygulanan program",
         "gridPos": {"x": 12, "y": 0, "w": 12, "h": 8},
         "targets": [target(f"""SELECT junction_id AS `Kavşak`,
                     argMax(active_program, window_start) AS `Sinyal planı`,
                     argMax(level, window_start) AS `Düzey`,
                     round(argMax(avg_queue_veh, window_start), 1) AS `Ort. kuyruk (araç)`,
                     round(argMax(avg_wait_s, window_start), 1) AS `Ort. bekleme (sn)`,
                     round(argMax(avg_occupancy_pct, window_start), 1) AS `Doluluk (%)`,
                     max(window_end) AS `Son pencere (sim sn)`
                     FROM metrics WHERE {RUN} GROUP BY junction_id ORDER BY junction_id""")],
         "fieldConfig": {"defaults": {"custom": {"align": "center"}, "noValue": "veri yok"},
                         "overrides": [{"matcher": {"id": "byName", "options": "Düzey"},
                                        "properties": [{"id": "mappings", "value": LEVEL_MAP},
                                                       {"id": "custom.cellOptions",
                                                        "value": {"type": "color-background"}}]}]},
         "options": {"showHeader": True, "cellHeight": "md"}}
panels.append(table)

# --- Satır 2: veri akışı sürekliliği (Bölüm 8)
ok_red = [{"color": "green", "value": None}, {"color": "red", "value": 1}]
panels.append(stat("Kayıp mesaj (seq)", f"SELECT missing_seq FROM raw_continuity WHERE {RUN}", x=0, y=4,
                   thresholds=ok_red, desc="seq boşlukları (raw_continuity)"))
panels.append(stat("Tekrar eden mesaj", f"SELECT duplicate_seq FROM raw_continuity WHERE {RUN}", x=4, y=4,
                   thresholds=ok_red, desc="Aynı seq ile gelen mesajlar (raw_continuity)"))
panels.append(stat("Eksik pencere", f"SELECT countIf(incomplete) FROM window_continuity WHERE {RUN}", x=8, y=4,
                   thresholds=ok_red, desc="record_count < expected_adj olan pencereler (window_continuity)"))

# --- Satır 3-4: kavşak göstergeleri
panels.append(timeseries("Ortalama kuyruk uzunluğu", junction_series("avg_queue_veh"), x=0, y=8, unit="none",
                         desc="Pencere başına duran araç sayısı ortalaması"))
panels.append(timeseries("Ortalama bekleme", junction_series("avg_wait_s"), x=12, y=8, unit="s"))
panels.append(timeseries("Doluluk (tüm dedektörler)", junction_series("avg_occupancy_pct"), x=0, y=16,
                         unit="percent"))
panels.append(timeseries("İşlenen kayıt/sn (Spark)",
                         """SELECT toDateTime64(ts / 1000, 3) AS time, processed_rows_per_s AS kayit_sn
                            FROM spark_progress WHERE ts BETWEEN ${__from} AND ${__to} AND num_input_rows > 0
                            ORDER BY time""",
                         x=12, y=16, unit="none", display="işlenen kayıt/sn",
                         desc="Spark mikro-batch başına işlenen kayıt/sn (spark_progress); seçili zaman aralığı"))

# --- Satır 5: gecikmeler (Bölüm 11)
panels.append(timeseries("Spark gecikmesi (t1 − t0)",
                         f"""SELECT toDateTime64(t1 / 1000, 3) AS time, junction_id, spark_ms
                             FROM window_continuity WHERE {RUN} ORDER BY time""",
                         x=0, y=24, unit="ms", desc="Pencere kapanışı: t1 − t0_max (window_continuity)"))
panels.append(timeseries("Uçtan uca gecikme (t3 − t0)",
                         f"""SELECT fromUnixTimestamp64Milli(t3) AS time, junction_id, t3 - t0 AS e2e_ms
                             FROM applied WHERE {RUN} AND applied ORDER BY time""",
                         x=12, y=24, unit="ms", no_value="karar servisi bekleniyor",
                         desc="Ölçümden SUMO'da uygulanan plan değişikliğine kadar (applied)"))

# --- Satır 6: özet sayılar
panels.append(stat("Spark gecikmesi p95", f"SELECT quantile(0.95)(spark_ms) FROM window_continuity WHERE {RUN}",
                   x=0, y=32, w=6, unit="ms"))
panels.append(stat("Uçtan uca gecikme p50", f"SELECT quantile(0.5)(e2e_ms) FROM latency WHERE {RUN} AND applied",
                   x=6, y=32, w=6, unit="ms", no_value="karar servisi bekleniyor"))
panels.append(stat("Uçtan uca gecikme p95", f"SELECT quantile(0.95)(e2e_ms) FROM latency WHERE {RUN} AND applied",
                   x=12, y=32, w=6, unit="ms", no_value="karar servisi bekleniyor"))
panels.append(stat("Ortalama işlenen kayıt/sn",
                   "SELECT avg(processed_rows_per_s) FROM spark_progress "
                   "WHERE ts BETWEEN ${__from} AND ${__to} AND num_input_rows > 0",
                   x=18, y=32, w=6, unit="none"))

# --- Satır 7: kontrol değişiklikleri (karar servisi, Bölüm 9-11)
PROGRAM_MAP = [{"type": "value", "options": {
    "fixed": {"text": "sabit", "color": "#8e8e8e", "index": 0},
    "main-long-green": {"text": "ana aks uzun yeşil", "color": "blue", "index": 1},
    "side-priority": {"text": "yan yol öncelikli", "color": "purple", "index": 2}}}]
program_cols = ", ".join(f"anyIf(active_program, junction_id = '{j}') AS {j}" for j in JUNCTIONS)
panels.append({
    "id": pid(), "type": "state-timeline", "title": "Sinyal planı zaman çizelgesi", "datasource": DS,
    "description": "Her kavşakta SUMO'da uygulanan program (metrics.active_program); renk değişimi = plan değişikliği",
    "gridPos": {"x": 0, "y": 36, "w": 24, "h": 6},
    "targets": [target(f"""SELECT toDateTime64(max(t1) / 1000, 3) AS time, {program_cols}
                           FROM metrics WHERE {RUN} GROUP BY window_start ORDER BY time""")],
    "fieldConfig": {"defaults": {"mappings": PROGRAM_MAP, "noValue": "veri yok", "color": {"mode": "fixed"},
                                 "custom": {"fillOpacity": 80, "lineWidth": 0}},
                    "overrides": []},
    "options": {"showValue": "never", "mergeValues": True, "rowHeight": 0.8, "alignValue": "left",
                "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                "tooltip": {"mode": "single", "sort": "none"}}})

panels.append({
    "id": pid(), "type": "table", "title": "Kontrol kararları", "datasource": DS,
    "description": "Karar servisinin komutları (decisions) ve SUMO'da uygulanma sonucu (applied)",
    "gridPos": {"x": 0, "y": 42, "w": 24, "h": 8},
    "targets": [target(f"""SELECT d.junction_id AS `Kavşak`, d.window_end AS `Karar (sim sn)`,
                           d.old_program_id AS `Eski plan`, d.new_program_id AS `Yeni plan`, d.reason AS `Neden`,
                           JSONExtractInt(d.trigger, 'consecutive_windows') AS `Ardışık pencere`,
                           if(a.command_id = '', 'bekliyor', if(a.applied, 'evet', 'hayır')) AS `Uygulandı`,
                           if(a.applied, toString(a.sim_time_applied), '') AS `Uygulama (sim sn)`,
                           ifNull(a.error, '') AS `Hata`,
                           if(a.applied, a.t3 - a.t0, NULL) AS `Uçtan uca (ms)`
                           FROM decisions AS d LEFT JOIN applied AS a ON a.command_id = d.command_id
                           WHERE d.{RUN} ORDER BY d.window_end DESC""")],
    "fieldConfig": {"defaults": {"custom": {"align": "center"}, "noValue": "karar yok"},
                    "overrides": [{"matcher": {"id": "byRegexp", "options": "Eski plan|Yeni plan"},
                                   "properties": [{"id": "mappings", "value": PROGRAM_MAP},
                                                  {"id": "custom.cellOptions",
                                                   "value": {"type": "color-background"}}]}]},
    "options": {"showHeader": True, "cellHeight": "sm"}})

dashboard = {
    "uid": "traffic-live",
    "title": "Adaptif Trafik – Canlı İzleme",
    "tags": ["traffic", "yazlab"],
    "timezone": "browser",
    "editable": False,
    "refresh": "5s",
    "time": {"from": "now-30m", "to": "now"},
    "schemaVersion": 39,
    "templating": {"list": [{
        "name": "run_id", "label": "Koşu", "type": "query", "datasource": DS,
        "query": "SELECT run_id FROM metrics GROUP BY run_id ORDER BY max(ingested_at) DESC LIMIT 50",
        "definition": "SELECT run_id FROM metrics GROUP BY run_id ORDER BY max(ingested_at) DESC LIMIT 50",
        "refresh": 2, "sort": 0, "includeAll": False, "multi": False, "hide": 0}]},
    "panels": panels,
}

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(dashboard, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print(f"{len(panels)} panel -> {OUT}")