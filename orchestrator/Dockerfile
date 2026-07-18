FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY common ./common
COPY orchestrator ./orchestrator
WORKDIR /app/orchestrator
RUN go mod download
RUN go build -o orchestrator .

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/orchestrator .
EXPOSE 9090
CMD ["./orchestrator"]