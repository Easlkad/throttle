# throttle

Go için rate limiting kütüphanesi. Beş algoritma aynı arayüzün arkasında
duruyor; hepsi sahte saatle deterministik test ediliyor, böylece farkları
yan yana ölçülebiliyor. Bellek içi, Postgres ve Redis store'ları ile `net/http`
middleware'i var. Ana modülün çalışma zamanı bağımlılığı yok.

```go
l := throttle.NewMemory(throttle.TokenBucket{Capacity: 20, Rate: throttle.PerSecond(10)})

r, err := l.Allow(ctx, clientIP)
if err != nil { /* store hatası; bellek içi store hiç hata vermez */ }
if !r.Allowed {
	// 429, Retry-After: r.RetryAfter
}
```

`AllowN(ctx, key, n)` tek seferde n birim ister (ağırlıklı istekler için).
`n == 0` hiçbir şey tüketmeden mevcut durumu döndürür. Reddedilen istek bir
şey tüketmez. `Result` şunları taşır:

| Alan | Anlamı |
|---|---|
| `Allowed` | İstek geçebilir mi |
| `Limit` | Kapasite (kova boyu ya da pencere başına istek) |
| `Remaining` | Şu an daha kaç tekil istek geçer |
| `RetryAfter` | Aynı istek ne zaman geçer (`Retry-After`). `n > Limit` ise `throttle.Never` |
| `ResetAfter` | Başka istek gelmezse anahtar ne zaman tam kapasiteye döner |
| `Wait` | Yalnız LeakyBucket: izin verilen istek sırası gelene kadar beklemeli |

## Algoritmalar

| Algoritma | Anahtar başına durum | Patlama (burst) | Pencere sınırı | Not |
|---|---|---|---|---|
| `TokenBucket` | 16 bayt | `Capacity` kadar istek anında geçer, sonra `Rate` hızında | Sorun yok | Genel amaçlı varsayılan. API'lerde en yaygını |
| `LeakyBucket` | 8 bayt | `Capacity` kadar istek kuyruğa girer, `Rate` aralıklarla çıkar (`Wait`) | Sorun yok | Trafiği düzleştirir. Arka uç sabit hız istiyorsa |
| `FixedWindow` | 16 bayt | Pencere başında `Limit` | Sınırın iki yanında `2*Limit` geçebilir | En ucuz ve en kolay anlaşılanı |
| `SlidingWindowLog` | `Limit` tane zaman damgası (8 bayt) | Herhangi bir `Window` aralığında en çok `Limit` | Tam doğru | Kesin ama bellek limitle büyür |
| `SlidingWindowCounter` | 24 bayt | Önceki pencerenin ağırlıklı payı + şimdiki pencere | Büyük ölçüde sönümlenir | Log'un sabit bellekli yaklaşığı. Önceki penceredeki trafik eşit dağılmış varsayılır |

Pencere sınırı farkı testlerde senaryo olarak var (`internal/conformance`):
`FixedWindow{3, 1s}` 0.999 sn'de 3, 1.000 sn'de 3 daha geçirir.
`SlidingWindowLog` ikinci grubu reddeder ve 999 ms sonra tekrar dene der.
`SlidingWindowCounter` da reddeder, ama yaklaşık olduğu için 1 sn der.

Token bucket ile leaky bucket'ın ayrımı da `Wait` alanında görünür. Boş bir
`Capacity: 3, Rate: 10/sn` kovaya aynı anda gelen 3 istek token bucket'ta
hemen geçer. Leaky bucket'ta 0, 100 ve 200 ms beklemeyle geçerler.

Saat ayrıntıları:
- Pencereler Unix epoch'a hizalı.
- Kova seviyesi tamsayı nanosaniye "kredi" olarak tutuluyor, float kayması yok.
- Bir anahtar için saat geri giderse kayıtlı en son zaman kullanılır.
- `SlidingWindowCounter` tahmini float64. Testler, `RetryAfter`'dan 1 ns önce
  reddedildiğini ve tam o anda geçtiğini rastgele trafikle doğruluyor.

## Mimari

Her algoritma saf bir adım fonksiyonu:

```go
type Algorithm[S any] interface {
	Validate() error
	Step(s S, now int64, n int) (S, Result) // sıfır S = yeni anahtar
}
```

Store anahtar başına `S`'yi tutar ve `Step`'i atomik çalıştırır.
`Memory[S]` anahtarları 64 parçaya (shard) dağıtır, her parçanın kendi kilidi
var. Saat kilit altında okunur, bu yüzden bir anahtar zamanı sıralı görür.
Tam kapasiteye dönmüş anahtar silinir. Süresi dolmuşlar ise parça, son
süpürmedeki anahtar sayısı kadar işlem gördükten sonra süpürülür. Böylece
temizlik işlem başına amortize O(1) olur, arka plan goroutine'i gerekmez ve
bellek canlı anahtar sayısının yaklaşık iki katını geçmez.

`internal/conformance` paketi her store'a aynı tabloyu koşturuyor: elle
hesaplanmış senaryolar, rastgele trafikte `RetryAfter`/`Remaining`
değişmezleri, tek anahtara 16 goroutine'den eşzamanlı istek (tam `Limit`
kadar geçmeli), anahtar izolasyonu. `Memory`, `pgstore` ve `redisstore`
hepsini geçiyor.

## Dağıtık store'lar

Birden çok instance'ın bir limiti paylaşması için. İkisi de aynı deseni
kullanıyor:

1. Bir sonraki durumu veritabanının içinde, tek atomik işlemde hesapla ve
   eski durumu da geri döndür. Tek gidiş-dönüş; yarış yok.
2. Go, algoritmanın kendi `Step`'ini eski duruma uygulayıp `Result`'ı üretsin
   ve aynı yeni duruma ulaştığını kontrol etsin. Ulaşmazsa `ErrMismatch`:
   store güvenemeyeceği bir karar vermez.

Böylece algoritma mantığı SQL/Lua'da ikinci kez yazılsa da Go sürümünden
sapamıyor. Herhangi bir sapma uyum testlerinde hemen görünüyor (testler,
SQL ve Lua'ya bilerek sokulan hatalarla doğrulandı).

Saat varsayılan olarak veritabanınınki (`clock_timestamp()` / Redis `TIME`).
Saatleri kaymış instance'lar da aynı kararı verir. `WithClock` testler
içindir.

### `pgstore` (Postgres 18+)

```go
db, _ := sql.Open("pgx", dsn)                       // sürücüyü siz seçersiniz
pgstore.CreateTable(ctx, db, "throttle")
l, err := pgstore.New(db, throttle.TokenBucket{Capacity: 20, Rate: throttle.PerSecond(10)},
	pgstore.WithPrefix("api:"))
```

- Her karar tek bir `INSERT … ON CONFLICT DO UPDATE` ifadesi. Satır kilidi
  yalnız ifade süresince tutuluyor. Eski durumu Postgres 18'in
  `RETURNING old.*, new.*` özelliği veriyor.
- Durum tek tabloda `bigint[]` olarak tutuluyor. Paket yalnız `database/sql`
  kullanıyor, ana modüle sürücü bağımlılığı girmiyor.
- Tablo `UNLOGGED`: WAL yazılmıyor, yazma ucuzluyor. Bedeli şu: çökmeden
  sonra tablo boşalır ve herkes tam kapasiteyle başlar. Rate limit durumu
  için kabul edilebilir.
- `expires` üzerinde indeks yok. Her istek bu kolonu değiştiriyor; indeks
  olsaydı Postgres satırı yerinde güncelleyemezdi (HOT update). `fillfactor
  = 70` bu güncellemelere sayfada yer bırakıyor. Süresi dolan satırları
  `Sweep(ctx)` siliyor; periyodik çağrılmalı. Silinen anahtar, tutulan
  anahtarla aynı kararı verir.

### `redisstore` (ayrı modül)

```go
rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
l, err := redisstore.New(rdb, throttle.SlidingWindowLog{Limit: 100, Window: time.Minute})
```

- Her karar tek bir Lua script'i. Redis bunu atomik çalıştırıyor, kilit
  yok. Anahtarlar tam kapasiteye döndükleri anda `PX` ile kendiliğinden
  siliniyor, süpürme gerekmiyor.
- Lua sayıları float64, yani yalnız 2^53'e kadar tam. Unix nanosaniye
  (~1.8e18) buna sığmıyor. Script mutlak zamanı hiç sayı olarak tutmuyor:
  saniye ve nanosaniye olarak bölüyor, her şeyi "şimdi"ye göre göreli
  hesaplıyor. Pencere başlangıcı için tam sayılı modüler çarpım kullanıyor.
  Bunun bedeli: kova dolma süresi ve pencere en çok `MaxDuration` (~26 gün)
  olabilir; `New` bunu kontrol ediyor.
- go-redis bağımlılığı ana modüle girmesin diye ayrı modül.

## HTTP middleware (`throttlehttp`)

```go
mw := throttlehttp.Middleware(l,
	throttlehttp.WithKey(throttlehttp.ClientIP("CF-Connecting-IP", netip.MustParsePrefix("172.16.0.0/12"))))
http.ListenAndServe(":8080", mw(handler))
```

- Her yanıtta `RateLimit-Limit`, `RateLimit-Remaining` ve `RateLimit-Reset`
  başlıkları var. Reddedilen istek `429` ve `Retry-After` alıyor. Saniyeler
  yukarı yuvarlanıyor; daha kısa beklemek yine red demek.
- Anahtar fonksiyonları:
  - `RemoteIP` (varsayılan). IPv6 adresleri `/64` ağıyla anahtarlanıyor,
    çünkü tek bir istemci genelde bütün /64'e sahip.
  - `ClientIP(header, güvenilir ağlar...)`. Başlık yalnız güvenilir
    proxy'den gelirse okunuyor; güvenilir ağ verilmezse hiç okunmuyor.
    Aynı çözümlemeyi anahtar yerine tam adres olarak `ClientAddr` veriyor
    (bir proxy'nin adresi upstream'e iletmesi için).
  - `Header` (ör. API anahtarı) ve `Route` (ServeMux deseni başına limit).
- Store hata verirse ya da zaman aşımı dolarsa (varsayılan 200 ms) istek
  geçiyor ve hata `WithErrorHandler`'a bildiriliyor (fail-open). Veritabanı
  kesintisi servis kesintisine dönüşmüyor. Envoy'un varsayılanı da bu.
  `WithFailClosed` bunun yerine 503 döndürüyor.
- LeakyBucket'ın `Wait` süresi kadar istek bekletiliyor. İstemci giderse
  handler hiç çalışmıyor.

## Demo (`cmd/throttledemo`)

Canlı görselleştirici: beş algoritma yan yana, hepsi aynı parametreyle
(varsayılan 10 sn'de 10 istek) ve **aynı isteklerle** besleniyor. Butonlar:
tek istek, `Limit` kadar patlama, sabit akış (limit hızının %50/100/200'ü) ve
pencere sınırı senaryosu (sınırdan 150 ms önce ve 150 ms sonra birer patlama:
fixed window iki katını geçirir, diğerleri tutar). Her algoritmanın iç durumu
(jeton, kuyruk, pencere sayaçları, log) ve izin/kuyruk/ret kararları ortak bir
zaman ekseninde çiziliyor.

```powershell
go run ./cmd/throttledemo -addr 127.0.0.1:8085
```

- Ziyaretçi oturumu bellek içi (`internal/demo`), çerezle (HttpOnly, Secure,
  SameSite=Strict). Demo durum tiplerini kendisi tutup saf `Step`
  fonksiyonlarını doğrudan çağırıyor; kütüphaneye yeni API eklenmedi, kararlar
  store'larınkiyle aynı.
- Akış ve pencere senaryosu sunucuda zamanlanıyor: her istekte (sayfa sn'de
  4 kez soruyor) vadesi gelen varışlar tam zamanlarıyla uygulanıyor. 15 sn
  kimse sormazsa akış durur. Goroutine yok.
- Sınırlar: oturum 10 dk boşta kalınca silinir, en fazla 500 oturum, oturum
  başına son 60 sn / 1000 olay.
- Demo kendini throttle middleware'i ile koruyor: IP başına tüm istekler
  (kova 40, 8/sn), POST'lar (kova 10, 2/sn) ve yeni oturumlar (dakikada 10).
  `CLIENT_IP_HEADER` yalnız `TRUSTED_PROXIES` ağlarından gelen isteklerde
  okunuyor. Katı CSP (yalnız `'self'`), çapraz köken POST'ları 403. IP
  loglanmıyor.

## Testler

```powershell
go test ./...                                                           # Windows, race'siz
wsl -e bash -c 'cd /mnt/d/Personal/throttle && ./scripts/verify.sh'      # gofmt + vet + -race (Docker)
go test -run '^$' -bench . .                                            # benchmark (Memory)
wsl -e bash -c 'cd /mnt/d/Personal/throttle && ./scripts/verify.sh bench' # store benchmark'ları
```

`verify.sh` geçici Postgres 18 ve Redis konteynerleri açıyor ve store testlerini onlara karşı koşturuyor
(`THROTTLE_PG_DSN`, `THROTTLE_REDIS_ADDR`). Bu değişkenler yoksa store testleri atlanıyor.
`redisstore` ayrı modül: `cd redisstore && go test ./...`.

## Benchmark

i5-13500H (16 iş parçacığı), Windows 11, Go 1.24.5. Ayarlar 100 ms'de 100
istek; trafik izin verilen ve reddedilen isteklerin karışımı.

`Step`, yalnız algoritmanın kendisi (store, kilit ve saat yok):

| Algoritma | ns/op | alloc |
|---|---:|---:|
| TokenBucket | 14.2 | 0 |
| LeakyBucket | 13.5 | 0 |
| FixedWindow | 15.9 | 0 |
| SlidingWindowLog | 16.7 | 0 |
| SlidingWindowCounter | 16.3 | 0 |

`Memory`, gerçek saatle 16 goroutine'den (`RunParallel`):

| Algoritma | tek sıcak anahtar ns/op | 100k anahtar ns/op |
|---|---:|---:|
| TokenBucket | 125 | 62 |
| LeakyBucket | 137 | 62 |
| FixedWindow | 132 | 40 |
| SlidingWindowLog | 143 | 43 |
| SlidingWindowCounter | 134 | 38 |

Tek anahtarda tüm goroutine'ler aynı kilide çarpar. Bu, tek parça kilidin
üst sınırını gösteriyor: saniyede yaklaşık 7-8 milyon karar. Çok anahtarda
yük parçalara yayılır.

Dağıtık store'lar, veritabanı saatiyle 16 goroutine'den. Ölçüm WSL Docker
içinde, Postgres 18.6 ve Redis 7 aynı makinede ayrı konteynerlerde
(`scripts/verify.sh bench`). ns/op, geçen gerçek sürenin toplam
istek sayısına bölümü: 50 µs/op saniyede yaklaşık 20 bin karar demek.

| Algoritma | PG tek anahtar | PG 10k anahtar | Redis tek anahtar | Redis 10k anahtar |
|---|---:|---:|---:|---:|
| TokenBucket | 81 µs | 58 µs | 16 µs | 18 µs |
| LeakyBucket | 66 µs | 47 µs | 19 µs | 17 µs |
| FixedWindow | 87 µs | 68 µs | 17 µs | 17 µs |
| SlidingWindowLog | 294 µs | 103 µs | 82 µs | 18 µs |
| SlidingWindowCounter | 122 µs | 95 µs | 18 µs | 17 µs |

Postgres'te tek anahtar satır kilidinde sıraya giriyor. Redis zaten tek
iş parçacıklı, anahtar sayısı fark etmiyor. SlidingWindowLog'un tek
anahtardaki farkı durum boyundan geliyor: her istekte 100 zaman damgası
okunup yazılıyor.
