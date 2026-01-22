package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
)

// Producer handles publishing events to Kafka
type Producer struct {
	producer sarama.SyncProducer
	topic    string
	podID    string
	enabled  bool
}

// NewProducer creates a new Kafka producer
func NewProducer(brokers []string, topic, podID string, enabled bool) (*Producer, error) {
	if !enabled {
		log.Println("Kafka producer disabled")
		return &Producer{enabled: false}, nil
	}

	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForLocal // Wait for leader ack
	config.Producer.Retry.Max = 3
	config.Producer.Return.Successes = true
	config.Producer.Compression = sarama.CompressionSnappy
	config.Producer.Timeout = 5 * time.Second
	config.Version = sarama.V3_0_0_0

	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka producer: %w", err)
	}

	log.Printf("Kafka producer initialized: brokers=%v topic=%s", brokers, topic)

	return &Producer{
		producer: producer,
		topic:    topic,
		podID:    podID,
		enabled:  true,
	}, nil
}

// PublishRoomEvent publishes a room event to Kafka
func (p *Producer) PublishRoomEvent(ctx context.Context, roomID, eventID, messageType string, envelope json.RawMessage) error {
	if !p.enabled {
		return nil // Silently skip if disabled
	}

	event := NewRoomEvent(p.podID, roomID, eventID, messageType, envelope)

	data, err := event.Marshal()
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	msg := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(roomID), // Partition by roomID
		Value: sarama.ByteEncoder(data),
		Headers: []sarama.RecordHeader{
			{Key: []byte("pod-id"), Value: []byte(p.podID)},
			{Key: []byte("event-id"), Value: []byte(eventID)},
			{Key: []byte("message-type"), Value: []byte(messageType)},
		},
	}

	partition, offset, err := p.producer.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("failed to publish to Kafka: %w", err)
	}

	log.Printf("Published to Kafka: topic=%s partition=%d offset=%d eventId=%s",
		p.topic, partition, offset, eventID)

	return nil
}

// Close closes the producer
func (p *Producer) Close() error {
	if !p.enabled || p.producer == nil {
		return nil
	}
	return p.producer.Close()
}
