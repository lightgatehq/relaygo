# syntax=docker/dockerfile:1

FROM golang:1.25-alpine AS builder
WORKDIR /src
RUN apk add --no-cache ca-certificates tzdata

COPY lightgate-adapters ./lightgate-adapters
COPY lightgate-relay ./lightgate-relay

WORKDIR /src/lightgate-relay
RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/relay.lightgate.bin ./cmd/lightgate-relay

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app

COPY --from=builder /out/relay.lightgate.bin /usr/local/bin/relay.lightgate.bin
COPY lightgate-relay/migrations ./migrations

EXPOSE 8082 8083 9092 9093
ENTRYPOINT ["relay.lightgate.bin"]
CMD ["-config", "relay.yaml"]
