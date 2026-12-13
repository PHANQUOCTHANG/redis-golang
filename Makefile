GO        ?= go
BIN       := bin/redis-server
PKG       := ./...
FUZZTIME  ?= 30s

.PHONY: all build build-linux run test race fuzz bench vet fmt docker-up docker-down clean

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

bench:
	$(GO) test -run '^$$' -bench . -benchmem $(PKG)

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
