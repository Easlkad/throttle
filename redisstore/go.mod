module github.com/Easlkad/throttle/redisstore

go 1.24.0

require (
	github.com/Easlkad/throttle v0.0.0
	github.com/redis/go-redis/v9 v9.22.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	golang.org/x/sys v0.30.0 // indirect
)

// Developed next to the throttle module; a release pins a tagged version.
replace github.com/Easlkad/throttle => ../
