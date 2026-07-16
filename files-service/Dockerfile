FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download
COPY main.go ./
RUN go build -o files-service .


FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/files-service .
EXPOSE 8083
CMD ["./files-service"]
