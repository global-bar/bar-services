package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

// Config holds all configuration for the application
type Config struct {
	MongoURI string
	MongoDB  string
	Port     string
	Kafka    KafkaConfig
	PodID    string
}

// KafkaConfig holds Kafka-specific configuration
type KafkaConfig struct {
	Enabled           bool
	Brokers           []string
	Topic             string
	ConsumerGroup     string
	NumPartitions     int32
	ReplicationFactor int16
}

// Load reads configuration from environment variables
// It first attempts to load from .env file, then reads from environment
func Load() (*Config, error) {
	// Load .env file if it exists (ignore error if file doesn't exist)
	_ = godotenv.Load()

	cfg := &Config{
		MongoURI: getEnvOrDefault("MONGODB_URI", "mongodb://localhost:27017"),
		MongoDB:  getEnvOrDefault("MONGODB_DB", "globalbar"),
		Port:     getEnvOrDefault("PORT", "8080"),
		PodID:    getEnvOrDefault("POD_ID", "default-pod"),
		Kafka: KafkaConfig{
			Enabled:           getBoolEnv("KAFKA_ENABLED", true),
			Brokers:           getBrokersFromEnv("KAFKA_BROKERS", []string{"localhost:9093"}),
			Topic:             getEnvOrDefault("KAFKA_TOPIC", "room-events"),
			ConsumerGroup:     getEnvOrDefault("KAFKA_CONSUMER_GROUP", "bar-services-dev"),
			NumPartitions:     getInt32Env("KAFKA_NUM_PARTITIONS", 12),
			ReplicationFactor: getInt16Env("KAFKA_REPLICATION_FACTOR", 1),
		},
	}

	// Validate configuration
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

// Validate checks if the configuration is valid
func (c *Config) Validate() error {
	if c.MongoURI == "" {
		return fmt.Errorf("MONGODB_URI is required")
	}

	if c.MongoDB == "" {
		return fmt.Errorf("MONGODB_DB is required")
	}

	if c.Port == "" {
		return fmt.Errorf("PORT is required")
	}

	// Validate port is numeric
	if _, err := strconv.Atoi(c.Port); err != nil {
		return fmt.Errorf("PORT must be a valid number: %w", err)
	}

	// Kafka validation
	if c.Kafka.Enabled {
		if len(c.Kafka.Brokers) == 0 {
			return fmt.Errorf("KAFKA_BROKERS is required when Kafka is enabled")
		}
		if c.Kafka.Topic == "" {
			return fmt.Errorf("KAFKA_TOPIC is required when Kafka is enabled")
		}
		if c.Kafka.ConsumerGroup == "" {
			return fmt.Errorf("KAFKA_CONSUMER_GROUP is required when Kafka is enabled")
		}
	}

	return nil
}

// getEnvOrDefault returns the value of an environment variable or a default value
func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// getBoolEnv returns a boolean environment variable or a default value
func getBoolEnv(key string, defaultValue bool) bool {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}
	result, err := strconv.ParseBool(value)
	if err != nil {
		return defaultValue
	}
	return result
}

// getInt32Env returns an int32 environment variable or a default value
func getInt32Env(key string, defaultValue int32) int32 {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}
	result, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return defaultValue
	}
	return int32(result)
}

// getInt16Env returns an int16 environment variable or a default value
func getInt16Env(key string, defaultValue int16) int16 {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}
	result, err := strconv.ParseInt(value, 10, 16)
	if err != nil {
		return defaultValue
	}
	return int16(result)
}

// getBrokersFromEnv parses comma-separated Kafka brokers from environment
func getBrokersFromEnv(key string, defaultValue []string) []string {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}
	brokers := strings.Split(value, ",")
	result := make([]string, 0, len(brokers))
	for _, broker := range brokers {
		if trimmed := strings.TrimSpace(broker); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}
