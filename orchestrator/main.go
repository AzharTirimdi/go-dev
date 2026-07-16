package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type JobState struct {
	JobID    string
	Services map[string]string
	Failed   bool
}

var (
	jobs   = make(map[string]*JobState)
	jobsMu sync.Mutex

	expectedServices = []string{"orders", "inventory", "files"}

	requestWriter  *kafka.Writer
	rollbackWriter *kafka.Writer
)

func backupHandler(w http.ResponseWriter, r *http.Request) {
	jobID := uuid.New().String()

	jobsMu.Lock()
	state := &JobState{JobID: jobID, Services: make(map[string]string)}
	for _, svc := range expectedServices {
		state.Services[svc] = "pending"
	}
	jobs[jobID] = state
	jobsMu.Unlock()

	err := requestWriter.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(jobID),
		Value: []byte(fmt.Sprintf(`{"jobId":"%s"}`, jobID)),
	})
	if err != nil {
		http.Error(w, "failed to start backup job", http.StatusInternalServerError)
		return
	}

	fmt.Fprintf(w, "backup job started: %s\n", jobID)
}

func allCompleted(state *JobState) bool {
	for _, status := range state.Services {
		if status != "completed" {
			return false
		}
	}
	return true
}

func consumeCompletions() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "snapshot.completed",
		GroupID: "orchestrator-group",
	})
	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Println("error reading snapshot.completed:", err)
			continue
		}

		jobID := string(msg.Key)
		var payload struct {
			Service string `json:"service"`
			Status  string `json:"status"`
		}
		json.Unmarshal(msg.Value, &payload)

		jobsMu.Lock()
		state, exists := jobs[jobID]
		if exists {
			state.Services[payload.Service] = "completed"
			fmt.Printf("orchestrator: job %s - %s completed\n", jobID, payload.Service)
			if allCompleted(state) {
				fmt.Printf("orchestrator: job %s - ALL SERVICES COMPLETED\n", jobID)
			}
		} else {
			fmt.Printf("orchestrator: WARNING - received completion for unknown job %s (service=%s)\n", jobID, payload.Service)
		}
		jobsMu.Unlock()
	}
}

func consumeFailures() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "snapshot.failed",
		GroupID: "orchestrator-group",
	})
	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Println("error reading snapshot.failed:", err)
			continue
		}

		jobID := string(msg.Key)

		jobsMu.Lock()
		state, exists := jobs[jobID]
		if exists && !state.Failed {
			state.Failed = true
			fmt.Printf("orchestrator: job %s - FAILURE detected, triggering rollback\n", jobID)
			rollbackWriter.WriteMessages(context.Background(), kafka.Message{
				Key:   []byte(jobID),
				Value: []byte(fmt.Sprintf(`{"jobId":"%s"}`, jobID)),
			})
		} else if !exists {
			fmt.Printf("orchestrator: WARNING - received failure for unknown job %s\n", jobID)
		}
		jobsMu.Unlock()
	}
}

func main() {
	requestWriter = &kafka.Writer{Addr: kafka.TCP("kafka:9092"), Topic: "backup.requested"}
	rollbackWriter = &kafka.Writer{Addr: kafka.TCP("kafka:9092"), Topic: "rollback.triggered"}
	defer requestWriter.Close()
	defer rollbackWriter.Close()

	go consumeCompletions()
	go consumeFailures()

	http.HandleFunc("/backup", backupHandler)
	fmt.Println("orchestrator listening on :9090")
	http.ListenAndServe(":9090", nil)
}
