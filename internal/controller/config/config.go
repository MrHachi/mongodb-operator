package config

import "os"

type Config struct {
	ServiceAccountNamespace      string
	ServiceAccountName           string
	InstanceManagerAuthRoleName  string
	InstanceManagerLeaseRoleName string
}

func LoadConfig() *Config {
	return &Config{
		ServiceAccountNamespace:      os.Getenv("POD_NAMESPACE"),
		ServiceAccountName:           os.Getenv("SERVICE_ACCOUNT_NAME"),
		InstanceManagerAuthRoleName:  os.Getenv("INSTANCE_MANAGER_AUTH_ROLE_NAME"),
		InstanceManagerLeaseRoleName: os.Getenv("INSTANCE_MANAGER_LEASE_ROLE_NAME"),
	}
}
