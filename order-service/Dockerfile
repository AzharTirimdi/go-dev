FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY common ./common
COPY order-service ./order-service
WORKDIR /app/order-service
RUN go mod download
RUN go build -o order-service .

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/order-service .
EXPOSE 8081
CMD ["./order-service"]


