FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download
COPY main.go ./
RUN go build -o inventory-service .


FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/inventory-service .
EXPOSE 8082
CMD ["./inventory-service"]
