package config

import (
	"os"
	"time"
)

type Config struct {
	HTTPAddr        string
	PostgresDSN     string
	RedisAddr       string
	KafkaBrokers    string
	KafkaInputTopic string
	KafkaGroupID    string
	OutboxInterval  time.Duration
}

func Load() Config {
	return Config{
		HTTPAddr:        getEnv("HTTP_ADDR", ":8080"),
		PostgresDSN:     getEnv("POSTGRES_DSN", "postgres://app:secret@localhost:5435/inventory?sslmode=disable"),
		RedisAddr:       getEnv("REDIS_ADDR", "localhost:6379"),
		KafkaBrokers:    getEnv("KAFKA_BROKERS", "127.0.0.1:9092"),
		KafkaInputTopic: getEnv("KAFKA_INPUT_TOPIC", "inventory.commands"),
		KafkaGroupID:    getEnv("KAFKA_GROUP_ID", "inventory-service-group"),
		OutboxInterval:  500 * time.Millisecond,
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
