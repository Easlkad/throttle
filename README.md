# throttle

Go için rate limiting kütüphanesi. Beş algoritma aynı arayüzün arkasında
duruyor; hepsi sahte saatle deterministik test ediliyor, böylece farkları
yan yana ölçülebiliyor. Dış bağımlılık yok.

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

Dağıtık store'lar (Aşama 2) aynı adımları tek atomik SQL ifadesi ya da Lua
script'i olarak yazacak. `internal/conformance` paketi her store'a aynı
tabloyu koşturuyor: elle hesaplanmış senaryolar, rastgele trafikte
`RetryAfter`/`Remaining` değişmezleri, tek anahtara 16 goroutine'den
eşzamanlı istek (tam `Limit` kadar geçmeli), anahtar izolasyonu.

## Testler

```powershell
go test ./...                                                           # Windows, race'siz
wsl -e bash -c 'cd /mnt/d/Personal/throttle && ./scripts/verify.sh'      # gofmt + vet + -race (Docker)
go test -run '^$' -bench . .                                            # benchmark
```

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
