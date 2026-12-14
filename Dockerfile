# Builds the server for Linux. Crash tests and benchmarks run here, not on the Windows host.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/redis-server ./cmd/redis-server

FROM alpine:3.20
COPY --from=build /out/redis-server /usr/local/bin/redis-server-go
EXPOSE 6380
ENTRYPOINT ["redis-server-go"]
CMD ["--bind", "0.0.0.0", "--port", "6380"]
