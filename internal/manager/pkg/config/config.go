package config

import (
	"fmt"
	"log/slog"
	"os"
)

const InstanceManagerAudience = "db.mrhachi.dev/mongodb/instance-manager"

const DefaultMongoURI = "mongodb://127.0.0.1:27017"
const DefaultInstanceManagerPasswordFile = "/etc/mongodb-operator/credentials/password"

type Config struct {
	RSName                          string
	Hostname                        string
	ServiceName                     string
	Namespace                       string
	OperatorServiceAccountName      string
	OperatorServiceAccountNamespace string
	MongoURI                        string
	InstanceManagerPasswordFile     string
	LogLevel                        slog.Level
	LogLevelError                   error
}

func LoadConfig() *Config {
	level := slog.LevelInfo
	var levelErr error
	if value := os.Getenv("LOG_LEVEL"); value != "" {
		if err := level.UnmarshalText([]byte(value)); err != nil {
			level = slog.LevelInfo
			levelErr = fmt.Errorf("parse LOG_LEVEL: %w", err)
		}
	}

	return &Config{
		RSName:                          getEnv("MONGODB_RS_NAME", ""),
		Hostname:                        getEnv("MONGODB_HOSTNAME", ""),
		ServiceName:                     getEnv("MONGODB_SERVICE_NAME", ""),
		Namespace:                       getEnv("MONGODB_NAMESPACE", ""),
		OperatorServiceAccountName:      getEnv("OPERATOR_SERVICE_ACCOUNT_NAME", ""),
		OperatorServiceAccountNamespace: getEnv("OPERATOR_SERVICE_ACCOUNT_NAMESPACE", ""),
		MongoURI:                        getEnv("MONGODB_URI", DefaultMongoURI),
		InstanceManagerPasswordFile:     getEnv("INSTANCE_MANAGER_PASSWORD_FILE", DefaultInstanceManagerPasswordFile),
		LogLevel:                        level,
		LogLevelError:                   levelErr,
	}
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}
