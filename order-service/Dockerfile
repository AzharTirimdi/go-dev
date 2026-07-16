FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download
COPY main.go ./
RUN go build -o order-service .


FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/order-service .
EXPOSE 8081
CMD ["./order-service"]


