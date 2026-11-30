# Çalışma Alanı: İnegöl (Bursa) – Nuri Doğrul / Ankara Caddesi Koridoru

## Seçim gerekçesi
Simülasyon ağı, İnegöl (Bursa) şehir merkezinde aynı doğu–batı aks üzerinde ardışık sıralanan
üç sinyalize kavşaktan oluşur. Atatürk Bulvarı kavşağından doğuya doğru Nuri Doğrul Caddesi,
ardından Ankara Caddesi boyunca ilerleyen akış üç kavşağı da sırayla geçer. Kavşaklar arası
mesafe 250–380 m olduğundan bir kavşakta oluşan kuyruk komşu kavşağı doğrudan etkileyebilir.
Bu yapı, proje dokümanındaki "trafik akışı açısından birbirini etkileyen en az üç bağlantılı
sinyalize kavşak" şartını karşılar.

## Kavşaklar

| Kısa ad | Konum | OSM sinyal noktası | Yaklaşık konum (enlem, boylam) | SUMO trafik ışığı ID |
|---|---|---|---|---|
| J1 | Atatürk Bulvarı merkez kavşağı | 6970924476 | 40.08011, 29.50982 | `joinedS_6970924468_6970924476_cluster_2244431229_6970924479_8564365889` |
| J2 | Nuri Doğrul Cd. – Yenişehir Cd. – Ankara Cd. | 14231502453 | 40.07990, 29.51424 | `GS_cluster_2244431238_9370023619` |
| J3 | Ankara Cd. – Mesudiye Cd. | 8563173428 | 40.07985, 29.51715 | `joinedS_8563103231_8563173428_8563173430_8563173431` |

Kavşaklar arası yaklaşık mesafe: J1 → J2 ≈ 380 m, J2 → J3 ≈ 250 m.

## Harita alanı (bounding box)

| Batı | Güney | Doğu | Kuzey |
|---|---|---|---|
| 29.5073 | 40.0776 | 29.5197 | 40.0823 |

Alan yaklaşık 1 km × 520 m'dir. Yoğun senaryolarda kuyrukların ağ dışına taşmaması için
her kavşağın dış kollarından en az ~200 m pay bırakılmıştır.

## Veri kaynağı ve lisans
- Kaynak: OpenStreetMap (© OpenStreetMap katkıda bulunanlar)
- Lisans: Open Data Commons Open Database License (ODbL)
- İndirme tarihi: 29.11.2026
- İndirme adresi:
  `https://www.openstreetmap.org/api/0.6/map?bbox=29.5073,40.0776,29.5197,40.0823`
- Ham veri: `sim/network/inegol.osm`

Gerçek trafik sayım verisi kullanılmamıştır; trafik talebi sentetik ve tekrarlanabilir
biçimde üretilmektedir (proje dokümanı Bölüm 3).

## Ağın yeniden üretilmesi
Ağ, SUMO netconvert (1.28.0) ile üretilmiştir. Tüm dönüştürme ayarları
`sim/network/inegol.netccfg` dosyasında saklıdır. Repo kök dizininde:

```
netconvert -c sim/network/inegol.netccfg
```

Kullanılan başlıca ayarlar:

| Ayar | Amaç |
|---|---|
| `--tls.guess-signals` | OSM'deki trafik ışığı noktalarından sinyalize kavşakları oluşturur |
| `--tls.join`, `--junctions.join` | Bölünmüş yollardaki parçalı kavşakları ve ışıkları tek kavşakta birleştirir |
| `--tls.discard-simple` | Kavşak olmayan basit ışıkları (ör. yaya geçidi) atar |
| `--geometry.remove`, `--remove-edges.isolated` | Gereksiz geometri ve bağlantısız yolları temizler |
| `--ramps.guess` | Rampa bağlantılarını tahmin eder |
| `--output.street-names` | Sokak adlarını ağa yazar (görselleştirme ve rapor için) |

Ağ doğrulaması: Üretilen ağda tam olarak 3 trafik ışığı bulunmaktadır ve bunlar
yukarıdaki J1, J2, J3 kavşaklarına karşılık gelir (sumo-gui → Locate → TLS ile kontrol edilmiştir).
