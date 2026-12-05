# İlerleme günlüğü

Bu dosya, projede her adımda ne yapıldığını, nasıl çalıştırılıp test edildiğini ve sırada ne olduğunu tutar. Her kod değişikliğiyle birlikte güncellenir. Kararlar için [KARARLAR.md](KARARLAR.md), protokolün bayt düzeyindeki tanımı için [../spec/PROTOCOL.md](../spec/PROTOCOL.md), genel plan için [../IMPLEMENTATION_PLAN.md](../IMPLEMENTATION_PLAN.md).

## Durum özeti

| Kilometre taşı | Hedef tarih | Durum |
|---|---|---|
| Adım 0: ilk gün sözleşmesi, netem doğrulaması | 4–5 Ara | ✅ Bitti |
| M1: codec, HELLO, FIFO çoğullayıcı, baş + gövde, skills, HTTP tabanı | 6–9 Ara | ✅ Bitti (4 Ara): A ajanı B'den akışlı bir görevi ABP üzerinden alıyor |
| M2: akış kontrolü, zamanlayıcı ve LOWAT, push, TLS; düzenek üç protokolü de çalıştırır | 10–12 Ara | ✅ Bitti (5 Ara): protokol, ölçüm aracı ve 5. deneyin iş yükü. 7. deneyin `push` iş yükü (stretch) kaldı |
| M3: tam deney matrisi | 14–18 Ara | ⏳ |
| M4: son koşular, grafikler, kod dondurma | 19–20 Ara | ⏳ |

## Adımlar

### 1. Skills paketi — `agents/skills/` (4 Ara)

Hem ABP hem HTTP sunucusunun çalıştırdığı ortak görev kodu. İki protokol aynı kodu çağırdığı için ölçümlerde tek fark protokol olur.

- `echo`: isteğin verisini aynen geri döner (istek ve cevap aynı boy, K6).
- `blob`: S baytlık deterministik veri döner (1 MB transfer, öncelik deneyleri).
- `generate`: sahte LLM; N token'ı, ilki hemen, sonrakileri belirli aralıkla akıtır.
- `progress`: yüzde ilerleme bildiren uzun görev (iptal demosu).
- `MakePayload`: deterministik test verisi. Metin verisi yalnızca harf ve rakam içerir, JSON'da hiç kaçış karakteri gerekmez.
- `Digest`: güncellemelerin SHA-256 özeti. Eşdeğerlik testleri ABP ve HTTP çıktısının aynı olduğunu bununla kanıtlar.

Test: `go test ./agents/skills/`

### 2. HTTP tabanı — `baseline/` (4 Ara)

ABP'nin rakibi: bugünkü ajan protokollerinin (A2A, MCP) yaptığı gibi JSON-RPC 2.0 + SSE.

- `POST /rpc`: tek cevaplı çağrı JSON döner; `Accept: text/event-stream` ile her güncelleme ayrı bir SSE olayı olur.
- `GET /events`: sunucunun kendiliğinden mesaj gönderdiği uzun süreli SSE aboneliği (ABP push akışının karşılığı).
- Üç mod: `h1` (HTTP/1.1, 6 bağlantılı havuz), `h2` (TLS üzerinden HTTP/2), `h2c` (şifresiz HTTP/2).
- HTTP/2 ayarları ABP ile eşit: 16 KiB frame, 1 MiB akış ve 3 MiB bağlantı penceresi, 1024 eşzamanlı akış. `GODEBUG=http2debug=2` ile tel üzerinde doğrulandı.
- İstemci açtığı TCP bağlantılarını sayar (h2 = 1, h1 ≤ 6 olmalı).
- Eksik: codec ablasyonu için `application/msgpack` gövdeleri ve uzunluk önekli akış (6. deney).

Çalıştırma:

```sh
go run ./baseline/cmd/http-agent-b -proto h1 -addr 127.0.0.1:9000
```

Test: `go test ./baseline/...` (dört modun hepsi: h1, h1+TLS, h2, h2c)

### 3. İlk gün kararları — `docs/KARARLAR.md` (4 Ara)

K1–K7: Go ile sıfırdan; doğrudan `main`'e push; hata kodları 0'dan sırayla; varsayılan öncelik 5; `Skill.Description()`; simetrik `echo`; netem için Docker Desktop.

### 4. netem doğrulaması (4 Ara)

Docker Desktop (WSL2 çekirdeği 6.18) üzerinde iki konteyner arasında ölçüldü: 25 ms + 25 ms gecikme → 50,26 ms RTT; yön başına %5 kayıp → %10,5 gidiş-dönüş kaybı; 20 Mbit/s sınırı → 18,3 Mbit/s. Ayrıntılar ve komutlar KARARLAR.md'de (K7).

Not: Bu makinede Docker Desktop'ın yapay zekâ özellikleri kapatıldı. Docker zorla kapatılırsa bir sonraki açılışta "The file cannot be accessed by the system" hatası çıkıyor; Docker'ı görev çubuğundan "Quit Docker Desktop" ile kapatın.

### 5. Frame kodlayıcı — `frame/` (4 Ara)

ABP'nin tel formatı; bağlantı durumu tutmaz.

- 11 baytlık başlık: sürüm, ayrılmış bit ve boyut kontrolü yük okunmadan önce yapılır (bozuk bir başlık 4 GB bellek ayırtamaz).
- HELLO'nun sabit düzeni ve kuralları; kontrol frame'leri (CANCEL, RST_STREAM, PING, WINDOW_UPDATE, ERROR, GOAWAY).
- `ReadFrame`, `WriteFrame` (frame başına tek `Write`), `AppendFrame`.
- TASK_REQUEST, TASK_UPDATE, CAPABILITIES yapıları; hata kodları (K3), varsayılan öncelik (K4).

Test: `go test ./frame/` — 9 golden vector (elle hesaplanmış baytlar), hatalı girdi testleri, 3 fuzz hedefi.

### 6. Codec — `codec/` (4 Ara)

- MessagePack (varsayılan): yapılar dizi olarak kodlanır, alan adları tele gitmez; tamsayılar en küçük biçimde.
- JSON: alan adlı nesneler, HTTP tabanıyla aynı; 6. deneydeki karşılaştırma için.
- Tek token'lık güncelleme: MessagePack 13 bayt, JSON 40 bayt.
- 8 KiB'lık en kötü durum (ikili veri, JSON'da base64) bile 16 KiB'lık tek frame'e sığar.

Test: `go test ./codec/`

### 7. Bağlantı katmanı — `abp/` (4 Ara, M1)

ABP'nin frame'leri gerçek bir TCP bağlantısı üzerinden gönderip aldığı kısım.

- **Goroutine düzeni (plan §4.3):** bağlantı başına bir okuyucu (yavaş bir akış yüzünden asla beklemez), bir yazıcı (FIFO kuyruk; kuyruk boşalınca flush eder), sunucuda her görev için bir goroutine.
- **El sıkışma:** istemci HELLO'yu gönderir ve sunucuyu beklemeden ilk görevi yollar (pipelining), yani ek gidiş-dönüş yok. Sunucu HELLO+ACK ve CAPABILITIES ile cevap verir. Sunucu 10 saniye içinde HELLO gelmezse bağlantıyı kapatır.
- **Akışlar:** istemci tek numaralı akış açar; numaralar karşıya artan sırada ulaşır. 8 KiB'tan büyük veri DATA gövdesi olarak 16 KiB'lık parçalarla gider, END_STREAM son frame'dedir.
- **max_streams:** sunucu sınırı aşan görevi `RST_STREAM(REFUSED_STREAM)` ile reddeder; istemci sınırı aşmamak için bekler (sunucunun HELLO'su gelene kadar sınır 100).
- **İptal:** `Call.Cancel` CANCEL gönderir (görev durur, `ERROR(CANCELLED)` ile biter); context iptali `RST_STREAM(CANCELLED)` gönderir. İkisinde de bağlantı yaşamaya devam eder.
- **Hatalar:** bilinmeyen skill `ERROR(UNKNOWN_SKILL)`, geçersiz parametre `ERROR(INTERNAL)` + mesaj, protokol ihlalleri bağlantı düzeyinde `ERROR` + kapanış. Ayrıntılar `spec/PROTOCOL.md`'de.
- **TLS:** `Config.TLS` ile istemci; sunucu `tls.NewListener` ile.
- **Henüz yok (M2):** akış kontrolü (WINDOW_UPDATE doğrulanıyor ama uygulanmıyor), öncelik zamanlayıcısı (öncelik tele yazılıyor ama sıra hâlâ FIFO), push akışları, sunucunun açtığı görevler, reddedilen akışın otomatik tekrar denenmesi.
- `agents/abpskills`: skills paketini ABP sunucusuna bağlar ve ABP üzerinden çağırır (HTTP tabanındaki JSON-RPC'nin karşılığı).

Test: `go test -race ./abp/` — iki codec ile el sıkışma ve yetenek keşfi; tüm skill'lerde eşdeğerlik (1 MiB veri iki yönde de gövde olarak); tek bağlantıda 300 eşzamanlı görev (sunucu sınırı 100 ve 1024); iptal; akış hataları; PING; TLS; sunucu kapanınca çağrıların hata alması ve goroutine'lerin kapanması; ham frame'lerle pipelining ve protokol ihlalleri (yanlış sürüm, ilk frame HELLO değil, bilinmeyen codec, büyük frame, azalan akış numarası, gövdesiz DATA, max_streams aşımı). Race detector ile 10 tekrar temiz.

Testlerin bulduğu iki hata düzeltildi: eşzamanlı çağrılarda akış numaraları kuyruğa sırasız girebiliyordu (sunucu bunu protokol ihlali sayıp bağlantıyı kapatıyordu), ve sunucu bitmiş bir akışı max_streams sayımından geç düşüyordu (istemci yeni akış açınca haksız yere reddediliyordu).

### 8. Demo ajanlar — `agents/cmd/agent-a`, `agents/cmd/agent-b` (4 Ara)

```sh
go run ./agents/cmd/agent-b -addr 127.0.0.1:7000
go run ./agents/cmd/agent-a -addr 127.0.0.1:7000
```

Demo adımları (plan §4.4): bağlan ve yetenekleri yazdır; düşük öncelikli 1 MiB `blob` ile yüksek öncelikli `generate`'i aynı bağlantıda aynı anda başlat; (push, M2); bir `progress` görevini iptal et. Bu makinedeki örnek çıktıdan:

```
[    6.6 ms] HELLO+ACK from "agent-b": max_frame_size 16384, max_streams 1024, codec msgpack
[    7.8 ms] PING round trip 575.3µs
[   20.6 ms] generate <- token  1 "stream "
[   27.5 ms] blob     <- 1048576 bytes received
[   41.2 ms] generate <- token  2 "latency "
...
[  713.2 ms] progress -> CANCEL
[  713.8 ms] progress ended by agent-b: CANCELLED (cancelled)
```

Not: Yerel bağlantıda 1 MiB 7 ms'de geçtiği için öncelik farkı burada görünmüyor. Farkı göstermek için M2'deki zamanlayıcı ve netem ile sınırlanmış bir bağlantı (ör. 20 Mbit/s) gerekiyor; sunum demosu öyle koşmalı.

### 9. Ağ emülasyonu ortamı — `bench/netem/` (5 Ara)

4 Aralık'taki elle yapılan netem testinin repoya girmiş, herkesin tek komutla kurabileceği hali. Ayrıntılar: [../bench/netem/README.md](../bench/netem/README.md).

- `Dockerfile`: ABP ajanlarını ve HTTP sunucusunu derleyip `tc`, `ping` ve `iperf3` içeren bir Alpine imajına koyar.
- `docker-compose.yml`: `server` ve `client` konteynerleri, aynı Docker ağında, `NET_ADMIN` yetkisiyle.
- `netem.sh` (konteynerin içinde): `set <rtt_ms> <kayıp_%> [hız_mbit]`, `clear`, `show`. RTT'nin yarısını kendi çıkışına ekler; kuyruk boyunu (`limit`) plana göre hesaplar (hız yoksa 100 000, varsa ~2 × BDP).
- `link.sh` (bilgisayarda): `netem.sh`'yi iki konteynerde birden çalıştırır; `check` ile ping ve iperf3 ölçümü yapar.
- `.gitattributes`: `.sh`, `Dockerfile` ve `.yml` dosyaları LF satır sonuyla açılır; Windows'ta CRLF olursa konteynerde çalışmazlar.

```sh
docker compose -f bench/netem/docker-compose.yml up -d --build
sh bench/netem/link.sh set 50 1
sh bench/netem/link.sh check
```

Docker yalnızca ağ deneylerini (3, 4, 5) koşturacak kişiye gerekir; kod yazmak ve test etmek için Go yeterli.

Bu makinede doğrulandı (5 Ara):

| Ayar | ping (200 paket) | iperf3 (alıcı) |
|---|---|---|
| netem yok | 0,087 ms, %0 kayıp | 25,5 Gbit/s |
| `set 50 1` | 50,24 ms, %2 kayıp | 2,9 Mbit/s (kayıp TCP'yi yavaşlatıyor) |
| `set 50 0 20` | 50,30 ms, %0 kayıp, limit 167 paket | 18,4 Mbit/s |

**M1'in ölçülen eksiği:** ABP demosu 50 ms / 20 Mbit/s bağlantı üzerinden çalıştırıldığında, yüksek öncelikli `generate`'in ilk token'ı 51 ms'de geldi, ama 2–10. token'lar düşük öncelikli 1 MiB `blob`'un arkasında bekleyip **556 ms sonra hep birlikte** geldi. M1 yazıcısı FIFO olduğu için öncelik dikkate alınmıyor; bu, M2'deki öncelik zamanlayıcısının çözeceği uygulama düzeyindeki baş-tıkanmasının (HoL) ta kendisi. M2'den sonra aynı ölçüm tekrarlanıp karşılaştırılmalı (sunum için iyi bir "önce/sonra" grafiği).

```
[  204.2 ms] generate <- token  1 "stream "
[  760.6 ms] generate <- token  2 "latency "
...
[  760.6 ms] generate <- token 10 "of "
[  760.6 ms] blob     <- 1048576 bytes received
```

### 10. M2: zamanlayıcı, akış kontrolü, push — `abp/` (5 Ara)

Bağlantı katmanının yazıcısı FIFO kuyruktan öncelik zamanlayıcısına geçti; akış kontrolü ve push akışları eklendi. Ayrıntılı kurallar: `spec/PROTOCOL.md` §7–8.

- **Zamanlayıcı (`sched.go`):** sıra şöyle: kontrol frame'leri → akış açan frame'ler (akış numaraları sırayla gitsin diye) → öncelik seviyeleri 0..7 katı sırayla → aynı seviyede bayt bazlı adil paylaşım (DRR, 16 KiB) → alt seviyeye her 1 MiB'ta bir pay (açlık koruması). Bir akış, penceresi bir sonraki frame'ine yetmiyorsa bekletilir, diğerleri devam eder. Gövde, sırası geldikçe parçalanır.
- **Akış kontrolü (`flow.go`):** gönderen akış ve bağlantı pencerelerini aşmaz; alan her frame'i gelişte sayar, aşım `ERROR(FLOW_CONTROL)`. Kredi, uygulama okuyunca (gövde baytlarında: tampona alınınca, K8) ya da kapanan/iptal edilen akışlarda hemen iade edilir. WINDOW_UPDATE pencerenin yarısı dolunca toplu gönderilir. HELLO pencereleri büyütünce açık akışların penceresi de büyür.
- **LOWAT:** Linux'ta `TCP_NOTSENT_LOWAT` (varsayılan 32 KiB); `Config.NotSentLowat = -1` kapatır.
- **Push (`push.go`):** `Conn.Push` ile bir taraf kimsenin istemediği bir akış açar (`related_stream` ile bir göreve bağlanabilir); karşı taraf `Config.OnPush` ile alır. `OnPush` yoksa `REFUSED_STREAM`.
- **Ayarlar:** `Config.DisablePriority` (öncelik kapalı), `Config.NotSentLowat`; `agent-b -no-priority`, `-lowat -1`.
- **Demo:** 3. adım (push) eklendi: `build` görevi kabul edilir, 300 ms sonra B, A'ya "artifact for task N is ready" push'u gönderir. `agent-a` artık benchmark pencerelerini (1 MiB / 3 MiB) kullanıyor.
- **Yok:** sunucunun açtığı görevler (TASK_REQUEST sunucudan istemciye) ve GOAWAY (ikisi de planda "stretch").

Testler: `go test -race ./abp/` — zamanlayıcı birim testleri (kontrol önceliği, katı seviyeler, DRR bayt adaleti, açlık koruması, acil frame'in en fazla bir frame beklemesi, pencereye takılan akışın bekletilmesi, DATA'nın pencereye göre kesilmesi, TASK_REQUEST'in krediye ihtiyaç duymaması, gövdenin açılış frame'inden önce gitmemesi, HELLO ile pencere büyümesi); uçtan uca: yavaş bağlantıda öncelik, akış kontrolünde bekleme ve devam, pencere aşımı, **reset fırtınası** (3 × 300 akış iptalinden sonra 10 MiB hâlâ geçiyor, yani kredi sızmıyor), push ve reddedilen push, HELLO'dan önce gönderilen büyük gövde. Race detector ile 5 tekrar temiz.

Testlerin yakaladığı iki hata düzeltildi: (1) gövde kredisi mesaj bitince iade edilince pencereden büyük her gövde kilitleniyordu (K8); (2) sunucu son mesajı gönderirken akışı tablodan erken siliyordu, o akışa gelen WINDOW_UPDATE'ler atıldığı için büyük son mesajlar takılıyordu. Artık akış, son mesaj kuyruğa girince sayımdan düşüyor ama yazılana kadar tabloda kalıyor.

**Ölçüm (Docker, 50 ms RTT, 20 Mbit/s, 1 MiB blob öncelik 7 + 10 token öncelik 0, 20 ms arayla):**

| Ayar | İlk → son token | Dosya ile token'lar |
|---|---|---|
| M1 (FIFO) | 556 ms bekleme, 2–10. token'lar dosyayla birlikte | token'lar dosyanın arkasında |
| M2, öncelik açık, LOWAT açık | 391 ms; aralar 20–120 ms | bütün token'lar dosyadan önce bitti |
| M2, öncelik kapalı | 441 ms; aralar 14–154 ms | bütün token'lar dosyadan önce bitti |
| M2, LOWAT kapalı | 7–10. token'lar dosyayla aynı anda | son token'lar çekirdek tamponunda dosyanın arkasında kaldı |

Yorum: Kalan 20–120 ms'lik aralar netem kuyruğundan (167 paket ≈ 100 ms) geliyor; bunu gönderen tarafın zamanlayıcısı aşamaz. "Öncelik kapalı" burada açıkla neredeyse aynı, çünkü tek bir büyük akış varken DRR de küçük token frame'lerini sırayla öne alıyor; önceliğin asıl farkı aynı seviyede birden çok büyük akış olduğunda çıkar (5. deney: 2 sürekli büyük akış + saniyede 50 acil istek). LOWAT'ın etkisi ise açıkça görülüyor. Tek koşu; deneyde tekrarlarla ölçülmeli.

### 11. Ölçüm aracı — `bench/` ve `internal/countconn/` (5 Ara)

Deneylerin hepsini koşturacak araç: `abpbench`. Aynı iş yükünü ABP, h1, h2 ve h2c üzerinden çalıştırır ve her koşuyu **tek bir JSON satırı** olarak kaydeder. Ayrıntılar, bayraklar ve şema: [../bench/README.md](../bench/README.md).

- `abpbench server`: skill'leri bir protokolle sunar; ayrı bir portta `GET /stats` (sunucunun CPU'su, bayt ve bağlantı sayıları) verir, böylece ölçülen bağlantıya dokunulmaz.
- `abpbench client`: kapalı döngü (N işçi, her biri tek görev bekletir); ısınma, ölçüm penceresi, boşaltma. `-out` ile JSONL'e ekler, ham HDR histogramları yanındaki `.hist.jsonl` dosyasına yazar.
- `abpbench local`: sunucu ve istemci aynı süreçte; hızlı kontrol için, raporlanacak sayılar için değil.
- İş yükleri: `unary` (`echo`, iki yönde S bayt), `bulk` (`blob`, S bayt cevap), `stream` (`generate`, N token; TTFB da ölçülür).
- Ölçülenler: görev/s, MB/s; gecikme ve TTFB için p50/p95/p99/p99.9/max; görev başına tel baytı ve ek yük oranı (TLS'in altında sayılır); TCP bağlantı sayısı; soğuk başlangıç (TCP + TLS + el sıkışma + bir `echo`); istemci ve sunucu CPU'su.
- Kontroller: pencerede biten görev yoksa, hatalı görev varsa ya da ABP/h2/h2c 1'den, h1 havuzundan fazla bağlantı açtıysa koşu **başarısız** (`ok: false`, çıkış kodu 1). 1000'den az örnek varsa uyarı.
- `internal/countconn`: ham TCP bağlantısını sarar; bayt ve bağlantı sayar. Sunucuda dinleyiciyi, istemcide dial'ı sarar; TLS üstüne gelir.
- Docker imajına eklendi; `docker compose ... exec client abpbench client ...` ile konteynerler arasında koşar.

Yolda bulunanlar:

- **HTTP tabanında hata (düzeltildi):** h1 + SSE'de istemci, son olaydan sonra yanıt gövdesini sonuna kadar okumadan kapatıyordu. Go bu durumda bağlantıyı yeniden kullanmıyor; h1 her akışlı görev için yeni TCP bağlantısı açıyordu (havuz 6 iken 10 bağlantı). `httpclient.Stream` artık gövdeyi sonuna kadar okuyor; `TestStreamReusesConnection` bunu koruyor. Araç bunu bağlantı sayısı kontrolüyle yakaladı.
- **Windows saati:** `time.Now` Windows'ta ~0,5 ms adımlarla ilerliyor; yerel koşularda p50 0 görünüyordu. Araç Windows'ta `QueryPerformanceCounter` kullanıyor; Linux'ta Go'nun monoton saati. Hangi saatin kullanıldığı `env.clock`'ta.
- **Pencere kenarı hatası:** tel baytlarını yalnız pencere içinde sayıp pencerede biten görevlere bölmek, büyük yüklerde oranı %5'e kadar bozuyordu (kenarda yarım kalan görevler). Tel baytları artık soğuk başlangıçtan boşaltmanın sonuna kadar sayılıyor ve o aralıkta biten tüm görevlere bölünüyor.

Test: `go test ./bench/... ./internal/countconn ./baseline/httpclient` — dört iş yükü × altı protokol/TLS birleşimi gerçek bağlantılarla; ABP'nin 64 baytlık `echo` için görev başına bayt sayısı; kontrollerin başarısız olduğu durumlar; JSONL ve histogram dosyalarının geri okunması; saat çözünürlüğü. `-race` ile temiz.

Bu makinede, Docker'da iki konteyner arasında, `link.sh set 50 0` (50 ms RTT), 100 eşzamanlı 1 KB `echo`, 10 s:

| Protokol | görev/s | p50 | p99 | bayt/görev | bağlantı |
|---|---|---|---|---|---|
| ABP | 1960 | 50,8 ms | 54,1 ms | 2099 (×1,02) | 1 |
| h2c | 1970 | 50,7 ms | 51,9 ms | 2258 (×1,10) | 1 |
| h1 (havuz 6) | 118 | 864,8 ms | 866,8 ms | 2464 (×1,20) | 6 |

h1'in değeri beklenen sınır: 6 bağlantı / 50 ms = 120 görev/s. Bu tek bir kısa koşu; raporlanacak sayılar değil, aracın doğru ölçtüğünün kontrolü. Aynı koşuda ABP `stream` (50 token, 20 ms): TTFB p50 50,5 ms, ama p95 101 ms; ilk token'ların bir kısmı iki RTT sürüyor, 4. deneyde incelenmeli.

Eksik (M2 ve sonrası): sabit hızlı sonda ve açık döngü yük (5. deney), push (7. deney), `tcpi_notsent_bytes`, HTTP'de MessagePack (6. deney), `run_matrix.sh`, grafikler.

### 12. 5. deney: `hol` iş yükü ve LOWAT hatası (5 Ara)

`abpbench`'e 5. deneyin iş yükü eklendi: `-workload hol`. Ayrıntılar: [../bench/README.md](../bench/README.md#the-hol-workload-experiment-5).

- **Arka plan:** 2 işçi, öncelik 7'de art arda 1 MiB `blob` çeker (`-bulk-streams`, `-bulk-size`). Sonuçta `metrics.background` olarak ayrı raporlanır.
- **Sonda:** öncelik 0'da 1 KB `echo`, yükten bağımsız olarak saniyede 50 kez bir zamanlayıcıyla gönderilir (açık döngü, `-probe-rate`). Ölçülen görevler sondalardır.
- **Gecikme, sondanın gönderilmesi gereken andan itibaren sayılır.** Takılan bir sonda arkasındakileri gizleyemez ("coordinated omission" önlemi, plan §4.6).
- ABP sunucusuna `-no-priority` ve `-lowat` seçenekleri; sonuç dosyasına `settings.server_priority` ve `settings.server_not_sent_lowat` olarak yazılıyor.

**Bulunan hata (düzeltildi):** `TCP_NOTSENT_LOWAT` ölçüm aracında hiç uygulanmıyordu. Araç bayt saymak için TCP bağlantısını kendi sarmalayıcısına (`countconn`) sarıyor; ABP ise LOWAT'ı ayarlamak için altındaki TCP soketini arıyordu, sarmalayıcıyı görünce bulamayıp sessizce atlıyordu. Sunucunun çekirdeğinde 1,3 MB gönderilmemiş veri birikiyordu (`ss -tin` ile `notsent:1321686`); acil sondalar onun arkasında bekliyordu ve öncelik açık/kapalı fark etmiyordu. Artık `countconn` da TLS gibi `NetConn()` veriyor ve ABP sarmalayıcıların içine bakıyor (`abp/sockopt.go`, `TestTCPConnUnwraps`). Düzeltmeden sonra `notsent` 27–65 KB. Demo ajanları sarmalayıcı kullanmadığı için onlarda sorun yoktu.

**Ölçüm (Docker, 50 ms RTT, 20 Mbit/s, kuyruk 167 paket; 2 × 1 MiB arka plan + saniyede 50 sonda; 20 s pencere, varyant başına tek koşu):**

| Varyant | Sonda p50 | Sonda p99 | Arka plan | Sunucuda gönderilmemiş |
|---|---|---|---|---|
| Referans: yük yok | 52 ms | 53 ms | — | — |
| ABP, öncelik açık, LOWAT açık | **208 ms** | **247 ms** | 2,31 MB/s | ~65 KB |
| ABP, öncelik kapalı | 239 ms | 261 ms | 2,31 MB/s | ~28 KB |
| ABP, LOWAT kapalı | 479 ms | 906 ms | 2,20 MB/s | ~426 KB |
| h2c | 591 ms | 886 ms | 1,78 MB/s | ~191 KB |
| h1 (6 bağlantı) | 549 ms | 933 ms | 1,57 MB/s | bağlantı başına 0,3–0,9 MB |

Yorum:
- **LOWAT en büyük etken:** kapalıyken p99 3,7 kat kötü. Çekirdeğe teslim edilmiş baytlar artık sıralanamıyor (plan §4.3'ün tam öngördüğü şey).
- **Öncelik, adil paylaşıma göre ~30 ms kazandırıyor.** Fark küçük, çünkü yalnızca 2 arka plan akışı var: öncelik kapalıyken de DRR her turda sondaya sıra veriyor (en fazla 2 × 16 KiB ≈ 13 ms bekleme). Aynı seviyede daha çok büyük akış olunca fark büyümeli; matriste `-bulk-streams` artırılarak denenmeli.
- **Kalan ~150 ms** ağdaki uçuştaki veri: TCP tıkanıklık penceresi ~290 paket (~420 KB), BDP + netem kuyruğu kadar büyüyor ve bu baytlar netem kuyruğunda FIFO bekliyor. Gönderen tarafın zamanlayıcısı bunları geçemez; raporda TCP sınırı olarak yazılmalı.
- **ABP arka plan verimi de en yüksek** (2,31 MB/s ≈ 18,5 Mbit/s); h2c'nin JSON+base64 ve h1'in bağlantı paylaşımı daha az veri taşıyor.
- **Not:** 11. adımdaki ilk `abpbench` ölçümleri de LOWAT olmadan yapılmıştı; o koşular sınırsız bağlantıda `unary` olduğu için etkisi küçük, ama raporlanacak sayılar yeniden ölçülmeli.

### 13. Deney matrisi ve grafikler — `bench/netem/run_matrix.sh`, `analysis/plots.py` (5 Ara)

- **`run_matrix.sh`:** 1–6. deneyleri (plan §4.7) konteynerler arasında `abpbench` ile gözetimsiz koşturur. Her protokol ve ABP varyantı için bir sunucu başlatır, her hücre için netem'i ayarlar, başarısız koşuyu bir kez tekrarlar, sonunda başarısızları listeler. Ayarlar ortam değişkenleriyle: `EXPERIMENTS`, `REPEATS`, `DURATION`, `HOL_DURATION`, `PROTOS`, `BULK_STREAMS`, `QUICK=1`, `DRY_RUN=1`. Ayrıntı: [../bench/netem/README.md](../bench/netem/README.md#the-experiment-matrix-run_matrixsh).
- **Süre:** tam matris ~13,5 saat (tek geceye sığmaz; iki geceye bölün: `EXPERIMENTS="1 2 5 6"` ~7 saat, `EXPERIMENTS="3 4"` ~6,5 saat). `QUICK=1` ~8,7 saat.
- **Sonuçlar** `bench/results/<koşu>/exp<N>.jsonl` dosyalarına yazılır; konteynerler bu klasörü `/results` olarak paylaşıyor.
- **`analysis/plots.py`:** tekrarların ortancası ve min/max hata çubuklarıyla plan §4.9'daki grafikler: 1. deney verim ve p99 – eşzamanlılık; 2. deney görev başına bayt ve ek yük oranı – yük boyutu (metin/ikili); 3. deney ABP/h2c ve ABP/h1 p99 oranı ısı haritası ve p99 – kayıp; 4. deney TTFB – RTT; 5. deney sonda p50/p99 çubukları (varyant × kayıp, referans çizgisiyle); 6. deney codec karşılaştırması. Ayrıca `summary.csv` (grafiklerin arkasındaki tablo). Renkler renk körlüğü testinden geçirildi; her seri ayrıca kendi işaretini taşıyor.
- **Eksik:** 6. deneyde HTTP üzerinden MessagePack (taban tarafındaki codec uçları); 7. deney.

**Deneme matrisi (5 Ara):** her ayardan 1 tekrar, 2 s pencere, `QUICK=1`; 1–6. deneylerin hepsi, 171 koşu, ~16 dakika. Betik ve grafikler uçtan uca çalıştı; 12 grafik ve `summary.csv` üretildi. Bulunan ve düzeltilenler:
- `plots.py`: 6. deney grafiğinin dosya adı bir seri adıyla eziliyordu (`HTTP/2 cleartext.png`, çöküyordu). Lejantlar verinin üstüne biniyordu; h1 duyarlılık çizgileri ayırt edilemiyordu (artık çizgi stili ve işaretle); ısı haritasında koyu hücrelerdeki yazı okunmuyordu (artık beyaz). 6. deney ek yük yüzdesi olarak log ölçekte çiziliyor: oran 1,002 gibi değerler doğrusal eksende 1'in altında görünüyordu.
- `run_matrix.sh`: imaj yeniden derlendikten hemen sonra `docker compose up` bir kez başarısız oldu ve betik çıktıyı gizlediği için sebebi görünmedi. Artık bir kez tekrar deniyor, yine olmazsa Docker'ın çıktısını gösteriyor.
- 2 s'lik pencerede 4. deneyin 200 ms RTT ve %5 kayıplı hücrelerinde bazı koşular "pencerede biten görev yok" diye başarısız oldu: 50 token × 20 ms'lik bir akış o koşullarda 2 s'den uzun sürüyor. Gerçek 30 s'lik pencerede sorun değil; kısa pencereyle deneme yaparken bilinmeli.

Bu sayılar rapora girmez (tek tekrar, 2 s). Asıl koşuda bakılacak iki işaret: 5. deneyde %1 ve %5 kayıpta h1'in sondaları ABP'den hızlıydı (planın öngördüğü TCP baş-tıkanması; h1 6 bağlantı kullanıyor); 1. deneyde ABP'nin verimi 1000 eşzamanlı görevde düştü (kısa pencerenin yan etkisi olabilir).

## Sırada

1. Deney matrisini gerçek ayarlarla koşturmak (iki gece) ve grafikleri rapora almak.
2. 7. deney için `push` iş yükü (ABP push ↔ `GET /events`).
3. HTTP tabanında codec ablasyonu uçları (6. deney); `abpbench -codec msgpack` HTTP için de açılacak.
4. Yönetici uç noktasına `tcpi_notsent_bytes` örnekleri.
5. CI (GitHub Actions: vet, test -race, kısa fuzz).

## Bu makinede bilinen sorunlar

- C: diski 4 Aralık'ta doldu (0,13 GB). Postman, eski bir proje ve Docker derleme önbelleği silinip Docker'ın disk dosyası sıkıştırılınca 7,7 GB boş yer açıldı. Docker'ın disk dosyası (`docker_data.vhdx`) içinden bir şey silinince kendiliğinden küçülmüyor.
- `-race` testleri cgo ister; bu makinede `C:\mingw64` var.
