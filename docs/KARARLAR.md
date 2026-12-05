# Ekip kararları (ilk gün sözleşmesi)

Bu dosya, `IMPLEMENTATION_PLAN.md`'nin açık bıraktığı ya da ekibin kesinleştirmesi gereken kararları tutar. Bir karar değişirse buradaki satırı güncelleyin ve tarihini yazın. Kodla çelişen bir şey görürseniz önce buraya bakın.

Son güncelleme: 5 Aralık 2026

## Genel

| # | Karar | Gerekçe |
|---|---|---|
| K1 | **Dil Go, sıfırdan başlanıyor.** Önceden yazılmış bir prototip yok. Planın "sıfırdan başlama" takvimi (§7) geçerli. | Plan §0: aynı kalitede h1, h2 ve h2c standart kütüphanede. Skills ve HTTP baseline zaten Go ile yazıldı. |
| K2 | **Herkes doğrudan `main`'e push eder.** | Üç haftalık takvimde hız öncelikli. Push'tan önce `git pull --rebase` ve `go test ./...` çalıştırın, testi kırık kod push etmeyin. |

## Protokol

| # | Karar | Gerekçe |
|---|---|---|
| K3 | **Hata kodları, plandaki sırayla 0'dan numaralanır:** `NO_ERROR=0`, `PROTOCOL=1`, `FLOW_CONTROL=2`, `FRAME_SIZE=3`, `STREAM_CLOSED=4`, `REFUSED_STREAM=5`, `CANCELLED=6`, `UNKNOWN_SKILL=7`, `INTERNAL=8`, `UNSUPPORTED_VERSION=9`, `UNSUPPORTED_CODEC=10`. | Öğrenme rehberindeki çerçeve kurucusu da bu sırayı kullanıyor. `spec/PROTOCOL.md` ve `frame/types.go` bu değerleri kullanmalı. |
| K4 | **Öncelik belirtilmeyen görevin varsayılan önceliği 5'tir** (0 en acil, 7 en önemsiz). | Belirtilmeyen işler ortanın biraz altında kalır. 0–4 arası, sıradan işlerin önüne geçmek isteyen görevlere ayrılır. |
| K8 | **DATA gövdesinin kredisi, baytlar gelip tampona alındıkça iade edilir** (5 Aralık). TASK_UPDATE başının kredisi ise uygulama güncellemeyi okuyunca iade edilir. | Alıcı bir mesajın gövdesini tamamı gelene kadar bellekte biriktiriyor. Kredi uygulama okuyana kadar tutulsaydı, pencereden (64 KiB) büyük her gövde kilitlenirdi: gönderen kredi bekler, alıcı mesajın tamamını bekler. Sonuç: akış kontrolü, uygulamanın okumadığı güncellemeleri (ör. `generate` token'ları) sınırlar; büyük gövdeleri sınırlamaz. Spec §8'de yazılı. |

## Skills ve iş yükü

| # | Karar | Gerekçe |
|---|---|---|
| K5 | **Skill arayüzünde `Description()` metodu var:** `Name()`, `Description()`, `Run(ctx, params, emit)`. | CAPABILITIES `{name, desc}` taşıyor; açıklamanın kaynağı skill'in kendisi. Kod: `agents/skills/skills.go`. |
| K6 | **`echo` isteği ve cevabı aynı boydadır:** istemci S bayt gönderir, sunucu aynısını döner. | İki yönün ek yükü de ölçülür. Sadece cevabı büyük olan iş yükü için `blob` var. |

## Deney ortamı ve ölçüm

| # | Karar | Gerekçe |
|---|---|---|
| K7 | **netem deneyleri Docker Desktop'ta koşar:** istemci ve sunucu iki ayrı konteynerde, `cap_add: [NET_ADMIN]`. Ortam repoda: `bench/netem/` (5 Aralık). | Planın ilk seçeneği (§4.8). **4 Aralık'ta doğrulandı** (aşağıya bakın). |
| K9 | **Ölçüm aracının kodu `bench/harness/` paketinde**, komut `bench/cmd/abpbench/`'de; bayt sayacı `internal/countconn/`'da (5 Aralık). Plandaki `bench/workload/` yerine `harness` adı seçildi, çünkü paket iş yüklerinin yanında sunucuyu, istemciyi ve sonuç şemasını da içeriyor. | Plan §4.1'deki düzenin geri kalanı aynı. |
| K10 | **Sonuç şeması `abpbench/v1`** (5 Aralık): koşu başına bir JSON satırı; süreler mikrosaniye, MB = 10⁶ bayt; ham HDR histogramları yan dosyada (`<ad>.hist.jsonl`). Alan anlamı değişirse sürüm artırılır. Tanım: `bench/README.md`. | Analiz betikleri eski ve yeni dosyaları ayırt edebilsin. |
| K11 | **Görev başına tel baytı, pencere yerine soğuk başlangıçtan boşaltmanın sonuna kadar sayılır** ve o aralıkta biten tüm görevlere bölünür. Gecikme ve verim yine yalnız pencereden (5 Aralık). | Yalnız pencereyi saymak, kenarda yarım kalan görevler yüzünden büyük yüklerde oranı %5'e kadar bozuyordu. |
| K12 | **Bir koşu başarısız sayılır** (`ok: false`, çıkış kodu 1) eğer: pencerede hiç görev bitmediyse, bir görev hata verdiyse ya da yanlış miktarda veri döndüyse, ABP/h2/h2c 1'den, h1 havuzundan fazla TCP bağlantısı açtıysa. 1000'den az gecikme örneği yalnız uyarıdır (5 Aralık). | Plan §4.5 ve §4.6. Matris betiği başarısız koşuyu tekrarlar. |

### netem doğrulaması (4 Aralık 2026)

Ortam: Windows 11, Docker Desktop 29.0.1, WSL2 çekirdeği 6.18.58.1. Çekirdekte `NET_SCH_NETEM`, `NET_SCH_TBF`, `NET_SCH_HTB` ve `IFB` modül olarak var ve yükleniyor. Test: aynı Docker ağında iki `alpine:3.20` konteyneri, `apk add iproute2`, netem her iki tarafın `eth0` çıkışında.

| Ayar (her iki tarafta) | Beklenen | Ölçülen |
|---|---|---|
| netem yok | < 1 ms RTT | 0,12 ms ortalama RTT |
| `netem delay 25ms loss 5% limit 100000` | 50 ms RTT; gidiş-dönüş kaybı 1 − 0,95² ≈ %9,75 | 50,26 ms ortalama RTT (min 50,13, max 51,06); 400 ping'de %10,5 kayıp |
| `netem delay 25ms rate 20mbit limit 170` | 20 Mbit/s'nin biraz altında (TCP/IP başlıkları ve slow start) | 10 MiB alıcıda 4,58 s'de bitti: 18,3 Mbit/s |

Notlar:
- Kayıp yüzdesi **yön başına** uygulanıyor; plan da "X% her yönde" diyor (§4.8). Raporda böyle yazın.
- Aktarım hızını **alıcı tarafta** ölçün. Gönderende ölçülen süre, veri çekirdeğin gönderme tamponuna girdiği anda biter ve hızı olduğundan yüksek gösterir (aynı testte 30 Mbit/s çıktı).
- Bu makinede Docker Desktop'ın yapay zekâ özellikleri (`EnableDockerAI`, `EnableInference`) kapatıldı. Açıkken Docker, kendi oluşturduğu socket dosyasını silemediği için başlamıyordu ("The file cannot be accessed by the system"). Başka bir makinede aynı hata çıkarsa çözüm aynı.
