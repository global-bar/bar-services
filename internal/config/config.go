package config

import (
	"fmt"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

// Config holds all configuration for the application
type Config struct {
	MongoURI string
	MongoDB  string
	Port     string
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

	return nil
}

// getEnvOrDefault returns the value of an environment variable or a default value
func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
