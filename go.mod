module github.com/go-monolith/mono

go 1.27.0

// Dependencies of the documentation site; npm packages may contain Go files.
ignore ./docs/official/node_modules

require (
	github.com/google/uuid v1.6.0
	github.com/nats-io/jwt/v2 v2.9.1
	github.com/nats-io/nats-server/v2 v2.15.4
	github.com/nats-io/nats.go v1.56.0
	github.com/nats-io/nkeys v0.5.1
	github.com/nats-io/nuid v1.0.1
	golang.org/x/crypto v0.61.0
)

require (
	github.com/antithesishq/antithesis-sdk-go v0.9.0-default-no-op // indirect
	github.com/google/go-tpm v0.9.8 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/minio/highwayhash v1.0.4 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/time v0.16.0 // indirect
)
