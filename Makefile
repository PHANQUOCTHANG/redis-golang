GO        ?= go
BIN       := bin/redis-server
PKG       := ./...
FUZZTIME  ?= 30s

.PHONY: all build build-linux run test race fuzz bench bench-datatypes vet fmt compat docker-up docker-down clean

all: vet test

build:
	$(GO) build -o $(BIN) ./cmd/redis-server

build-linux:
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 $(GO) build -o $(BIN)-linux ./cmd/redis-server

run: build
	./$(BIN) --port 6380

test:
	$(GO) test $(PKG)

race:
	$(GO) test -race $(PKG)

# Go fuzzing runs one target per invocation.
fuzz:
	$(GO) test ./internal/resp -run '^$$' -fuzz '^FuzzReadCommand$$' -fuzztime $(FUZZTIME)
	$(GO) test ./internal/resp -run '^$$' -fuzz '^FuzzReadValue$$' -fuzztime $(FUZZTIME)
	$(GO) test ./internal/datastruct/glob -run '^$$' -fuzz '^FuzzMatch$$' -fuzztime $(FUZZTIME)

# Compare replies with a real Redis 7.4 (started in Docker on port 6391).
compat:
	docker run -d --rm --name redis-compat -p 6391:6379 redis:7.4-alpine
	REDIS_REF_ADDR=127.0.0.1:6391 $(GO) test -count=1 ./test/compat; status=$$?; docker stop redis-compat; exit $$status

bench:
	$(GO) test -run '^$$' -bench . -benchmem $(PKG)

# Data type benchmark: Go server vs Redis 7.4 in Docker (see docs/BENCHMARK.md).
bench-datatypes:
	docker compose up -d --build
	docker compose run --rm -T cli sh /scripts/bench_datatypes.sh

vet:
	$(GO) vet $(PKG)

fmt:
	gofmt -s -w .

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down

clean:
	rm -rf bin
