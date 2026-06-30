# syntax=docker/dockerfile:1

FROM golang:1.25-alpine AS builder
WORKDIR /src
RUN apk add --no-cache ca-certificates tzdata

COPY lightgate-adapters ./lightgate-adapters
COPY lightgate-relay ./lightgate-relay

WORKDIR /src/lightgate-relay
RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/lightgate-relay ./cmd/lightgate-relay

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app

COPY --from=builder /out/lightgate-relay /usr/local/bin/lightgate-relay
COPY lightgate-relay/migrations ./migrations

EXPOSE 8082 8083 9092 9093
ENTRYPOINT ["lightgate-relay"]
CMD ["-config", "relay.yaml"]
