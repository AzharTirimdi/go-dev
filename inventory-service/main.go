package main

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"

	"github.com/segmentio/kafka-go"
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "inventory-service is healthy")
}

func backupHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "inventory-service: snapshot taken")
}

func consumeBackupRequests() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "backup.requested",
		GroupID: "inventory-service-group",
	})
	defer reader.Close()

	completedWriter := &kafka.Writer{
		Addr:  kafka.TCP("kafka:9092"),
		Topic: "snapshot.completed",
	}
	defer completedWriter.Close()

	failedWriter := &kafka.Writer{
		Addr:  kafka.TCP("kafka:9092"),
		Topic: "snapshot.failed",
	}
	defer failedWriter.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Println("error reading message:", err)
			continue
		}

		jobID := string(msg.Key)
		fmt.Printf("inventory-service: received backup request for job %s\n", jobID)
		fmt.Printf("inventory-service: taking snapshot for job %s...\n", jobID)

		// simulate a ~90%% chance of failure
		if rand.Intn(100) < 90 {
			fmt.Printf("inventory-service: snapshot FAILED for job %s\n", jobID)
			err = failedWriter.WriteMessages(context.Background(), kafka.Message{
				Key:   []byte(jobID),
				Value: []byte(`{"service":"inventory","status":"failed"}`),
			})
			if err != nil {
				fmt.Println("error publishing snapshot.failed:", err)
			}
			continue
		}

		fmt.Printf("inventory-service: snapshot succeeded for job %s\n", jobID)
		err = completedWriter.WriteMessages(context.Background(), kafka.Message{
			Key:   []byte(jobID),
			Value: []byte(`{"service":"inventory","status":"completed"}`),
		})
		if err != nil {
			fmt.Println("error publishing snapshot.completed:", err)
		}
	}
}

func main() {
	http.HandleFunc("/health", healthHandler)
	http.HandleFunc("/backup", backupHandler)

	go consumeBackupRequests()

	fmt.Println("inventory-service listening on :8082")
	http.ListenAndServe(":8082", nil)
}
