# Builds the server for Linux. Crash tests and benchmarks run here, not on the Windows host.
FROM golang:1.27.5-alpine3.25 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/redis-server ./cmd/redis-server

FROM alpine:3.25
# A fixed uid, so that the owner of the files in /data never changes.
RUN addgroup -g 1000 redis && adduser -D -H -u 1000 -G redis redis \
	&& install -d -o redis -g redis /data
COPY --from=build /out/redis-server /usr/local/bin/redis-server-go
USER redis
# Snapshots and the AOF go to the working directory.
WORKDIR /data
VOLUME /data
EXPOSE 6380
# For the default port. With requirepass, being asked for a password is healthy too.
HEALTHCHECK --interval=5s --timeout=3s --retries=5 \
	CMD printf 'PING\r\nQUIT\r\n' | nc -w 2 127.0.0.1 6380 | grep -qE 'PONG|NOAUTH'
ENTRYPOINT ["redis-server-go"]
CMD ["--bind", "0.0.0.0", "--port", "6380"]
