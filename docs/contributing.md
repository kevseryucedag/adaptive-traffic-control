# Çalışma Kuralları (contributing.md)

Bu repo iki kişilik ekip tarafından ortak geliştirilir. Aşağıdaki kurallar her iki kişi için geçerlidir.

## 1. Dallar

- `main` dalına doğrudan push yapılmaz. Her iş ayrı bir dalda yapılır ve Pull Request (PR) ile birleştirilir.
- Dal adları: `feature/<konu>` (yeni iş), `fix/<konu>` (düzeltme), `docs/<konu>` (doküman).
  Örnek: `feature/producer`, `fix/reproducible-generation`.
- Yeni dal açmadan önce `main` güncellenir:
  ```bash
  git checkout main
  git pull
  git checkout -b feature/<konu>
  ```
- Uzun süren bir dalda diğer kişinin `main`'e giren işine ihtiyaç olursa `main` dala çekilir:
  ```bash
  git checkout main && git pull
  git checkout feature/<konu>
  git merge main
  ```

## 2. Commit'ler

- Küçük ve anlamlı commit'ler; mesajın başında tür öneki:
  `feat:` yeni özellik · `fix:` düzeltme · `docs:` doküman · `config:` ayar dosyası · `refactor:` davranış değiştirmeyen düzenleme
  Örnek: `feat(sim): E2 dedektörleri eklendi`
- Commit'ler haftalara yayılır; son güne toplu commit bırakılmaz. Katkı dengesi her hafta
  GitHub → Insights → Contributors üzerinden kontrol edilir (proje dokümanı: "ekip üye sayısına orantılı commit").
- `git add .` kullanmadan önce `git status` ile eklenecek dosyalar kontrol edilir.

## 3. Pull Request'ler

Her PR açıklaması şunları içerir (şablon: `.github/pull_request_template.md`):

1. **Başlık**: işi tek satırda anlatır.
2. **Ne yapıldı?**: değişen dosyalar ve nedeni.
3. **Nasıl test edildi?**: çalıştırılan komutlar ve sonuçları.
4. **Notlar**: diğer kişinin bilmesi gerekenler (bağımlı PR'lar, `.env` değişiklikleri, açık konular).
5. **Reviewer için test adımları**: diğer kişinin kendi bilgisayarında tekrarlayacağı komutlar ve beklenen çıktı.

Kurallar:

- Her PR'ı diğer kişi **kendi bilgisayarında çalıştırarak** inceler ve GitHub'da **Review changes → Approve** ile onaylar.
- Onaydan sonra merge edilir. Başka bir PR'a bağlı PR'larda merge sırası PR notunda yazılır.
- `.env.example`'a yeni satır eklenirse PR notunda "`.env`'ine şu satırları ekle" diye belirtilir.

## 4. Ayarlar ve gizli bilgiler

- `.env` repoya girmez (`.gitignore`); repoda yalnızca `.env.example` bulunur.
- Ayar değerleri koda yazılmaz: ağ ve kavşaklar `config/network.yaml`, senaryolar `config/scenarios.yaml`,
  eşikler `config/thresholds.yaml`, topic ve servis ayarları `.env` / `config/topics.yaml` içindedir
  (proje dokümanı Bölüm 4).
- README ve repodaki dosyalarda ekip üyelerinin ad-soyadı veya öğrenci numarası yer almaz
  (proje dokümanı Bölüm 11). Kontrol: `git grep -n -i "<ad>"` boş dönmeli.

## 5. Üretilen dosyalar

Aşağıdaki dosyalar elle düzenlenmez; betikle yeniden üretilir. Aynı girdilerle her bilgisayarda birebir aynı dosya
oluşur (proje dokümanı Bölüm 9, yeniden çalıştırılabilirlik):

| Dosya | Üreten komut (repo kökünden) |
|---|---|
| `sim/network/inegol.net.xml` | `netconvert -c sim/network/inegol.netccfg` |
| `sim/network/inegol.det.add.xml` | `python sim/network/make_detectors.py` |
| `sim/network/inegol.tls.add.xml` | `python sim/network/make_fixed_plan.py` |
| `sim/scenarios/<senaryo>/*.rou.xml`, `*.sumocfg` | `python sim/scenarios/generate_routes.py` |

Bir üretim betiği çalıştırıldıktan sonra `git status` değişiklik göstermiyorsa çıktı tekrarlanabilir demektir.
Simülasyon çıktıları (`e2_output.xml` vb.) repoya girmez.

## 6. Arayüz sözleşmesi

Servisler arası mesaj biçimleri `docs/contracts.md` dosyasındadır. Bu dosyada değişiklik yalnızca PR ile ve
iki kişinin onayıyla yapılır; her değişiklikte sürüm numarası artırılır.

## 7. Satır sonları

Repo `.gitattributes` ile LF satır sonu kullanır. Windows'ta önerilen ayar:

```bash
git config --global core.autocrlf input
```