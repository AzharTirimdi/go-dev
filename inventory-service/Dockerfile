FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY common ./common
COPY inventory-service ./inventory-service
WORKDIR /app/inventory-service
RUN go mod download
RUN go build -o inventory-service .


FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/inventory-service .
EXPOSE 8082
CMD ["./inventory-service"]
