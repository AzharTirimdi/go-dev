package config

import "os"

type Config struct {
	KafkaBroker string
	ServiceName string
	Port        string
	DatabaseURL string
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	return fallback
}

func Load(serviceName, defaultPort string) Config {
	return Config{
		KafkaBroker: getEnv("KAFKA_BROKER", "kafka:9092"),
		ServiceName: serviceName,
		Port:        getEnv("PORT", defaultPort),
		DatabaseURL: getEnv("DATABASE_URL", ""),
	}
}
