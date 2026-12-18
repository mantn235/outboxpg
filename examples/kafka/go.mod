module github.com/mantn235/outboxpg/examples/kafka

go 1.27.0

replace github.com/mantn235/outboxpg => ../..

require (
	github.com/jackc/pgx/v5 v5.13.0
	github.com/mantn235/outboxpg v0.3.0
	github.com/twmb/franz-go v1.22.4
	github.com/twmb/franz-go/pkg/kadm v1.20.1
	github.com/twmb/franz-go/pkg/kfake v0.0.0-20261217003941-4c0e0b0782a0
	github.com/twmb/franz-go/pkg/kmsg v1.15.2
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)
