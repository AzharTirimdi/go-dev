FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY common ./common
COPY files-service ./files-service
WORKDIR /app/files-service
RUN go mod download
RUN go build -o files-service .


FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/files-service .
EXPOSE 8083
CMD ["./files-service"]
