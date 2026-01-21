package kafka

import (
	"context"
	"log"
	"time"

	"github.com/IBM/sarama"
)

// MessageHandler is called for each received message
type MessageHandler func(ctx context.Context, event *RoomEvent) error

// Consumer handles consuming events from Kafka
type Consumer struct {
	consumerGroup sarama.ConsumerGroup
	topic         string
	podID         string
	handler       MessageHandler
	dedup         *DeduplicationCache
	enabled       bool
}

// NewConsumer creates a new Kafka consumer
func NewConsumer(brokers []string, topic, consumerGroupID, podID string, handler MessageHandler, enabled bool) (*Consumer, error) {
	if !enabled {
		log.Println("Kafka consumer disabled")
		return &Consumer{enabled: false}, nil
	}

	config := sarama.NewConfig()
	config.Version = sarama.V3_0_0_0
	config.Consumer.Group.Rebalance.Strategy = sarama.NewBalanceStrategyRoundRobin()
	config.Consumer.Offsets.Initial = sarama.OffsetNewest
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second
	config.Consumer.Return.Errors = true

	cg, err := sarama.NewConsumerGroup(brokers, consumerGroupID, config)
	if err != nil {
		return nil, err
	}

	log.Printf("Kafka consumer initialized: brokers=%v topic=%s group=%s",
		brokers, topic, consumerGroupID)

	return &Consumer{
		consumerGroup: cg,
		topic:         topic,
		podID:         podID,
		handler:       handler,
		dedup:         NewDeduplicationCache(30 * time.Second),
		enabled:       true,
	}, nil
}

// Start begins consuming messages (blocking)
func (c *Consumer) Start(ctx context.Context) error {
	if !c.enabled {
		log.Println("Kafka consumer not started (disabled)")
		return nil
	}

	handler := &consumerGroupHandler{
		consumer: c,
	}

	for {
		select {
		case <-ctx.Done():
			log.Println("Kafka consumer context cancelled, shutting down")
			return ctx.Err()
		default:
			if err := c.consumerGroup.Consume(ctx, []string{c.topic}, handler); err != nil {
				log.Printf("Error from consumer: %v", err)
				time.Sleep(2 * time.Second) // Wait before retry
			}
		}
	}
}

// Close closes the consumer
func (c *Consumer) Close() error {
	if !c.enabled || c.consumerGroup == nil {
		return nil
	}

	if c.dedup != nil {
		c.dedup.Close()
	}

	return c.consumerGroup.Close()
}

// consumerGroupHandler implements sarama.ConsumerGroupHandler
type consumerGroupHandler struct {
	consumer *Consumer
}

func (h *consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error {
	log.Println("Kafka consumer group rebalanced: setup")
	return nil
}

func (h *consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	log.Println("Kafka consumer group rebalanced: cleanup")
	return nil
}

func (h *consumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		ctx := session.Context()

		// Unmarshal event
		event, err := UnmarshalRoomEvent(message.Value)
		if err != nil {
			log.Printf("Failed to unmarshal event: %v", err)
			session.MarkMessage(message, "")
			continue
		}

		// Skip events from this pod (deduplication)
		if event.PodID == h.consumer.podID {
			log.Printf("Skipping event from same pod: eventId=%s podId=%s",
				event.EventID, event.PodID)
			session.MarkMessage(message, "")
			continue
		}

		// Check deduplication cache
		if h.consumer.dedup.Contains(event.EventID) {
			log.Printf("Skipping duplicate event: eventId=%s", event.EventID)
			session.MarkMessage(message, "")
			continue
		}

		// Add to dedup cache
		h.consumer.dedup.Add(event.EventID)

		// Process message
		if err := h.consumer.handler(ctx, event); err != nil {
			log.Printf("Handler error for eventId=%s: %v", event.EventID, err)
			// Still mark as processed to avoid infinite retries
		}

		session.MarkMessage(message, "")

		log.Printf("Processed Kafka message: partition=%d offset=%d eventId=%s",
			message.Partition, message.Offset, event.EventID)
	}

	return nil
}
