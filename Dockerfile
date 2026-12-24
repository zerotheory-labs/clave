# syntax=docker/dockerfile:1
FROM golang:1.23-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY api/ ./api/
COPY pkg/ ./pkg/
COPY cmd/ ./cmd/

RUN mkdir -p /out && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/clave-controller ./cmd/clave-controller && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/clave ./cmd/clave

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
USER 65532:65532
COPY --from=builder /out/clave-controller /usr/local/bin/clave-controller
COPY --from=builder /out/clave /usr/local/bin/clave
ENTRYPOINT ["/usr/local/bin/clave-controller"]
