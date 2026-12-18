"""SUMO tripinfo çıktısından koşu başına trafik metrikleri (docs/contracts.md Bölüm 13, proje dokümanı Bölüm 8).

Girdi: --tripinfo-output dosyası. Adil karşılaştırma için SUMO'nun --tripinfo-output.write-unfinished true
seçeneğiyle üretilmesi gerekir: koşu sonunda ağda kalan araçlar da yazılır (arrival = -1). Aksi halde en çok
bekleyen araçlar sonuçlardan düşer ve sıkışık koşular olduğundan iyi görünür. --tripinfo-output.write-undeparted
true ile ağa hiç giremeden koşu biten araçlar da (yalnızca departDelay ile) yazılır; bunlar `undeparted` sayılır.

Metrikler (araç başına ortalama; bitmemiş araçlar koşu sonuna kadarki değerleriyle dahil):
  avg_travel_time_s   seyahat süresi (duration)                                   (ağa giren araçlar)
  avg_waiting_s       toplam bekleme (waitingTime: hız < 0,1 m/s geçen süre)       (ağa giren araçlar)
  avg_time_loss_s     zaman kaybı (timeLoss: serbest akışa göre kayıp)             (ağa giren araçlar)
  avg_stops           duruş sayısı (waitingCount)                                  (ağa giren araçlar)
  avg_speed_mps       ortalama hız = toplam yol / toplam süre                      (ağa giren araçlar)
  avg_depart_delay_s  ağa giriş gecikmesi (departDelay: giriş kuyruğunda bekleme)  (tüm araçlar)
  avg_total_delay_s   toplam gecikme = timeLoss + departDelay                      (tüm araçlar)
  throughput_veh_h    saatte yolculuğunu bitiren araç (arrived / süre × 3600)

Kullanım:
  python experiments/tripinfo.py <tripinfo.xml> [--end 3600]
Modül olarak:  from tripinfo import summarize;  summarize(path, end_s=3600) -> dict
"""
import argparse
import json
import xml.etree.ElementTree as ET

FIELDS = ["vehicles", "arrived", "unfinished", "undeparted", "avg_travel_time_s", "avg_waiting_s",
          "avg_time_loss_s", "avg_stops", "avg_speed_mps", "avg_depart_delay_s", "avg_total_delay_s",
          "throughput_veh_h"]


def summarize(path, end_s=None):
    """tripinfo dosyasını okuyup FIELDS sözlüğünü döndürür. end_s verilmezse son varışa göre hesaplanır."""
    n = arrived = undeparted = 0
    dur = wait = loss = stops = length = delay = 0.0
    last_arrival = 0.0
    for _, el in ET.iterparse(path, events=("end",)):
        if el.tag != "tripinfo":
            continue
        a = float(el.get("arrival", "-1"))
        n += 1
        delay += float(el.get("departDelay", 0))
        if not el.get("departLane") or float(el.get("depart", 0)) < 0:  # ağa hiç girmedi (write-undeparted)
            undeparted += 1
            el.clear()
            continue
        if a >= 0:
            arrived += 1
            last_arrival = max(last_arrival, a)
        dur += float(el.get("duration", 0))
        wait += float(el.get("waitingTime", 0))
        loss += float(el.get("timeLoss", 0))
        stops += float(el.get("waitingCount", 0))
        length += float(el.get("routeLength", 0))
        el.clear()
    span = end_s or last_arrival
    d = n - undeparted  # ağa giren araçlar
    return {
        "vehicles": n,
        "arrived": arrived,
        "unfinished": n - arrived,
        "undeparted": undeparted,
        "avg_travel_time_s": round(dur / d, 2) if d else None,
        "avg_waiting_s": round(wait / d, 2) if d else None,
        "avg_time_loss_s": round(loss / d, 2) if d else None,
        "avg_stops": round(stops / d, 3) if d else None,
        "avg_speed_mps": round(length / dur, 3) if dur else None,
        "avg_depart_delay_s": round(delay / n, 2) if n else None,
        "avg_total_delay_s": round((loss + delay) / n, 2) if n else None,
        "throughput_veh_h": round(arrived / span * 3600, 1) if span else None,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("path", help="SUMO --tripinfo-output dosyası")
    p.add_argument("--end", type=float, help="koşu süresi (sim s); throughput için (varsayılan: son varış)")
    a = p.parse_args()
    print(json.dumps(summarize(a.path, a.end), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
