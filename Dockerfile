# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS builder
WORKDIR /src
RUN apk add --no-cache ca-certificates tzdata

COPY relay.lightgate.bin ./relay.lightgate.bin

WORKDIR /src/relay.lightgate.bin
RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/relay.lightgate.bin ./cmd/lightgate-relay

FROM alpine:3.21
# The config generation this image runs (config.ImageConfigGeneration; a
# test keeps them equal). scripts/relay-release.sh refuses an image and a
# config of different generations.
LABEL org.lightgate.relay.config-generation="1"
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app

COPY --from=builder /out/relay.lightgate.bin /usr/local/bin/relay.lightgate.bin
COPY relay.lightgate.bin/migrations ./migrations

EXPOSE 8082 8083 9092 9093
ENTRYPOINT ["relay.lightgate.bin"]
CMD ["-config", "relay.yaml"]
