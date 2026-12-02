module github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api

go 1.26.0

require (
	github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/config v0.0.0
	github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events v0.0.0
	github.com/twmb/franz-go v1.22.3
)

require (
	github.com/klauspost/compress v1.20.3 // indirect
	github.com/pierrec/lz4/v4 v4.1.33 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.15.1 // indirect
)

// Local modules: resolved from the repo (also covered by go.work).
replace (
	github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/config => ../../pkg/config
	github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events => ../../pkg/events
)
