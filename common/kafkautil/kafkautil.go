package kafkautil

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/segmentio/kafka-go"
)

// NewReader creates a configured Kafka reader for the given topic/group.
func NewReader(broker, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: groupID,
	})
}

// NewWriter creates a configured Kafka writer for the given topic.
func NewWriter(broker, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:  kafka.TCP(broker),
		Topic: topic,
	}
}

// PublishJSON marshals any struct to JSON and publishes it with the given key.
// Every service uses this instead of hand-building JSON strings with Sprintf.
func PublishJSON(ctx context.Context, writer *kafka.Writer, key string, payload any) error {
	value, err := json.Marshal(payload)
	if err != nil {
		slog.Error("failed to marshal event payload", "error", err)
		return err
	}
	return writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: value,
	})
}
