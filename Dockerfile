FROM golang:1.25-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o vector .

FROM alpine:latest

RUN apk --no-cache add ca-certificates

WORKDIR /root/

COPY --from=builder /app/vector .

EXPOSE 8080 50051

ENV ENVIRONMENT=production \
    LOG_LEVEL=info \
    PUBSUB_TYPE=redis \
    REDIS_ADDR=redis:6379 \
    NATS_SERVERS=nats:4222 \
    PORT=8080 \
    GRPC_PORT=50051

HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=3 \
    CMD wget --no-verbose --tries=1 --spider http://localhost:8080/health || exit 1

CMD ["./vector"]
