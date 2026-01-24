package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/global-bar/bar-services/internal/app/chat"
	"github.com/global-bar/bar-services/internal/config"
	"github.com/global-bar/bar-services/internal/infra/kafka"
	mongoinfra "github.com/global-bar/bar-services/internal/infra/mongo"
	httptransoport "github.com/global-bar/bar-services/internal/transport/http"
	wstransport "github.com/global-bar/bar-services/internal/transport/ws"
)

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize MongoDB
	mc, err := mongoinfra.NewClient(ctx, cfg.MongoURI)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := mc.Raw.Disconnect(ctx); err != nil {
			log.Printf("Failed to disconnect MongoDB: %v", err)
		}
	}()

	db := mc.Raw.Database(cfg.MongoDB)
	msgRepo := mongoinfra.NewMessageRepo(db)
	chatSvc := chat.NewService(msgRepo)

	// Initialize Kafka Producer
	producer, err := kafka.NewProducer(
		cfg.Kafka.Brokers,
		cfg.Kafka.Topic,
		cfg.PodID,
		cfg.Kafka.Enabled,
	)
	if err != nil {
		log.Fatalf("Failed to create Kafka producer: %v", err)
	}
	defer func() {
		if err := producer.Close(); err != nil {
			log.Printf("Failed to close Kafka producer: %v", err)
		}
	}()

	// Initialize Hub with Kafka
	hub := wstransport.NewHub(producer, cfg.PodID)
	defer hub.Close()

	// Initialize Kafka Consumer
	consumer, err := kafka.NewConsumer(
		cfg.Kafka.Brokers,
		cfg.Kafka.Topic,
		cfg.Kafka.ConsumerGroup,
		cfg.PodID,
		hub.BroadcastFromKafka, // Handler function
		cfg.Kafka.Enabled,
	)
	if err != nil {
		log.Fatalf("Failed to create Kafka consumer: %v", err)
	}
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("Failed to close Kafka consumer: %v", err)
		}
	}()

	// Start Kafka consumer in background
	go func() {
		if err := consumer.Start(ctx); err != nil {
			log.Printf("Kafka consumer stopped: %v", err)
		}
	}()

	// Initialize WebSocket handler
	wsHandler := wstransport.NewHandler(hub, chatSvc)

	// Initialize HTTP router
	r := httptransoport.NewRouter(wsHandler)

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down gracefully...")
		cancel()
	}()

	log.Printf("Starting server on port %s... (Pod: %s, Kafka: %v)",
		cfg.Port, cfg.PodID, cfg.Kafka.Enabled)

	if err := r.Run(":" + cfg.Port); err != nil {
		log.Fatal(err)
	}
}
