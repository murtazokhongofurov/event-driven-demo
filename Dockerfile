# ── Build stage ──────────────────────────────────────────
FROM golang:1.24-alpine AS builder

ARG SERVICE

WORKDIR /app

# Cache module downloads
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Build the specified service (e.g. order_service, analytics_service, notification_service)
RUN CGO_ENABLED=0 GOOS=linux go build -o /app/service ./${SERVICE}/cmd

# ── Runtime stage ────────────────────────────────────────
FROM alpine:3.19

RUN apk add --no-cache ca-certificates

COPY --from=builder /app/service /usr/local/bin/service

ENTRYPOINT ["/usr/local/bin/service"]
