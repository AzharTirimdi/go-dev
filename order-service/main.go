package main

import (
	"context"
	"fmt"
	"net/http"

	"github.com/segmentio/kafka-go"
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "orders-service is healthy")
}

func backupHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "orders-service: snapshot taken")
}

func consumeBackupRequests() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "backup.requested",
		GroupID: "orders-service-group",
	})
	defer reader.Close()

	writer := &kafka.Writer{
		Addr:  kafka.TCP("kafka:9092"),
		Topic: "snapshot.completed",
	}
	defer writer.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Println("error reading message:", err)
			continue
		}

		jobID := string(msg.Key)
		fmt.Printf("orders-service: received backup request for job %s\n", jobID)
		fmt.Printf("orders-service: taking snapshot for job %s...\n", jobID)

		err = writer.WriteMessages(context.Background(), kafka.Message{
			Key:   []byte(jobID),
			Value: []byte(`{"service":"orders","status":"completed"}`),
		})
		if err != nil {
			fmt.Println("error publishing snapshot.completed:", err)
		}
	}
}

func consumeRollbacks() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "rollback.triggered",
		GroupID: "orders-service-group",
	})
	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Println("error reading rollback.triggered:", err)
			continue
		}

		jobID := string(msg.Key)
		fmt.Printf("orders-service: ROLLBACK - undoing snapshot for job %s\n", jobID)
	}
}

func main() {
	http.HandleFunc("/health", healthHandler)
	http.HandleFunc("/backup", backupHandler)

	go consumeBackupRequests()
	go consumeRollbacks()

	fmt.Println("orders-service listening on :8081")
	http.ListenAndServe(":8081", nil)
}
