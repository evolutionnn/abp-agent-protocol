# Ekip kararları (ilk gün sözleşmesi)

Bu dosya, `IMPLEMENTATION_PLAN.md`'nin açık bıraktığı ya da ekibin kesinleştirmesi gereken kararları tutar. Bir karar değişirse buradaki satırı güncelleyin ve tarihini yazın. Kodla çelişen bir şey görürseniz önce buraya bakın.

Son güncelleme: 4 Aralık 2026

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

## Skills ve iş yükü

| # | Karar | Gerekçe |
|---|---|---|
| K5 | **Skill arayüzünde `Description()` metodu var:** `Name()`, `Description()`, `Run(ctx, params, emit)`. | CAPABILITIES `{name, desc}` taşıyor; açıklamanın kaynağı skill'in kendisi. Kod: `agents/skills/skills.go`. |
| K6 | **`echo` isteği ve cevabı aynı boydadır:** istemci S bayt gönderir, sunucu aynısını döner. | İki yönün ek yükü de ölçülür. Sadece cevabı büyük olan iş yükü için `blob` var. |

## Deney ortamı

| # | Karar | Gerekçe |
|---|---|---|
| K7 | **netem deneyleri Docker Desktop'ta koşar:** istemci ve sunucu iki ayrı konteynerde, `cap_add: [NET_ADMIN]`. | Planın ilk seçeneği (§4.8). **Henüz doğrulanmadı:** Docker Desktop çekirdeğinde `tc qdisc add ... netem` komutunun çalıştığı ilk iş olarak test edilmeli. Çalışmazsa yedek seçenek WSL2 Debian. |
