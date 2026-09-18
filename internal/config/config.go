package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	MySQL      MySQLConfig      `yaml:"mysql"`
	RabbitMQ   RabbitMQConfig   `yaml:"rabbitmq"`
	Health     HealthConfig     `yaml:"health"`
	Checkpoint CheckpointConfig `yaml:"checkpoint"`
	Watchers   []WatcherConfig  `yaml:"watchers"`
}

type MySQLConfig struct {
	Host              string        `yaml:"host"`
	Port              uint16        `yaml:"port"`
	User              string        `yaml:"user"`
	Password          string        `yaml:"password"`
	ServerID          uint32        `yaml:"serverId"`
	Flavor            string        `yaml:"flavor"`
	HeartbeatInterval time.Duration `yaml:"-"`
	Heartbeat         string        `yaml:"heartbeat"`
}

type RabbitMQConfig struct {
	URL              string `yaml:"url"`
	Exchange         string `yaml:"exchange"`
	ExchangeType     string `yaml:"exchangeType"`
	Durable          bool   `yaml:"durable"`
	PublisherConfirm bool   `yaml:"publisherConfirm"`
}

type HealthConfig struct {
	Address string `yaml:"address"`
}
type CheckpointConfig struct {
	File            string `yaml:"file"`
	OnMissingBinlog string `yaml:"onMissingBinlog"`
}

const (
	OnMissingBinlogFail    = "fail"
	OnMissingBinlogCurrent = "current"
)

type WatcherConfig struct {
	Name          string      `yaml:"name"`
	Database      string      `yaml:"database"`
	Table         string      `yaml:"table"`
	Events        []string    `yaml:"events"`
	Conditions    []Condition `yaml:"conditions"`
	ChangedFields []string    `yaml:"changedFields"`
	RoutingKey    string      `yaml:"routingKey"`
	EventType     string      `yaml:"eventType"`
}

type Condition struct {
	Field  string `yaml:"field"`
	Equals any    `yaml:"equals"`
}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := yaml.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if c.MySQL.Host == "" {
		c.MySQL.Host = "127.0.0.1"
	}
	if c.MySQL.Port == 0 {
		c.MySQL.Port = 3306
	}
	if c.MySQL.Flavor == "" {
		c.MySQL.Flavor = "mysql"
	}
	if c.MySQL.ServerID == 0 {
		return nil, fmt.Errorf("mysql.serverId must be > 0")
	}
	if c.MySQL.Heartbeat == "" {
		c.MySQL.Heartbeat = "5s"
	}
	c.MySQL.HeartbeatInterval, err = time.ParseDuration(c.MySQL.Heartbeat)
	if err != nil {
		return nil, fmt.Errorf("invalid mysql.heartbeat: %w", err)
	}
	if c.RabbitMQ.ExchangeType == "" {
		c.RabbitMQ.ExchangeType = "topic"
	}
	if c.Health.Address == "" {
		c.Health.Address = "127.0.0.1:8081"
	}
	if c.Checkpoint.File == "" {
		c.Checkpoint.File = "./mini-cdc.checkpoint.json"
	}
	if c.Checkpoint.OnMissingBinlog == "" {
		c.Checkpoint.OnMissingBinlog = OnMissingBinlogFail
	}
	if c.Checkpoint.OnMissingBinlog != OnMissingBinlogFail && c.Checkpoint.OnMissingBinlog != OnMissingBinlogCurrent {
		return nil, fmt.Errorf("checkpoint.onMissingBinlog must be %q or %q", OnMissingBinlogFail, OnMissingBinlogCurrent)
	}
	if len(c.Watchers) == 0 {
		return nil, fmt.Errorf("at least one watcher is required")
	}
	return &c, nil
}
