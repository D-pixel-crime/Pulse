# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder

WORKDIR /src

# Download dependencies first for better layer caching
COPY go.mod go.sum ./
RUN go mod download

# Copy application source
COPY cmd/ ./cmd/
COPY internal/ ./internal/

# Build statically linked binaries for both services
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pulse-api ./cmd/pulse-api \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/pulse-worker ./cmd/pulse-worker

FROM alpine:3

# Install CA certificates for outbound HTTPS health checks and tzdata for timezone handling
RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S pulse \
    && adduser -S -G pulse pulse

WORKDIR /app

COPY --from=builder /out/pulse-api /app/pulse-api
COPY --from=builder /out/pulse-worker /app/pulse-worker

USER pulse

EXPOSE 8080

ENV APP_ADDR=0.0.0.0:8080

CMD ["/app/pulse-api"]
