package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// TopicConfig defines one statically configured topic and its partition count.
type TopicConfig struct {
	ID         uint16 `json:"id"`
	Name       string `json:"name"`
	Partitions uint16 `json:"partitions"`
}

// Config defines broker storage, durability, retention, and topic settings.
type Config struct {
	DataDir        string        `json:"data_dir"`
	MetricsAddress string        `json:"metrics_address"`
	SegmentBytes   int64         `json:"segment_bytes"`
	IndexEvery     uint64        `json:"index_every"`
	SyncInterval   time.Duration `json:"sync_interval"`
	RetentionAge   time.Duration `json:"retention_age"`
	RetentionBytes int64         `json:"retention_bytes"`
	MaxConnections int           `json:"max_connections"`
	Topics         []TopicConfig `json:"topics"`
}

// LoadConfig reads and validates a JSON broker configuration file.
func LoadConfig(path string) (Config, error) {
	bytes, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var config Config
	if err := json.Unmarshal(bytes, &config); err != nil {
		return Config{}, err
	}
	return config, config.Validate()
}

// UnmarshalJSON parses human-readable Go duration strings from broker configuration.
func (c *Config) UnmarshalJSON(bytes []byte) error {
	type configFile struct {
		DataDir        string        `json:"data_dir"`
		MetricsAddress string        `json:"metrics_address"`
		SegmentBytes   int64         `json:"segment_bytes"`
		IndexEvery     uint64        `json:"index_every"`
		SyncInterval   string        `json:"sync_interval"`
		RetentionAge   string        `json:"retention_age"`
		RetentionBytes int64         `json:"retention_bytes"`
		MaxConnections int           `json:"max_connections"`
		Topics         []TopicConfig `json:"topics"`
	}
	var value configFile
	if err := json.Unmarshal(bytes, &value); err != nil {
		return err
	}
	interval, err := time.ParseDuration(value.SyncInterval)
	if err != nil {
		return fmt.Errorf("sync_interval: %w", err)
	}
	retentionAge, err := time.ParseDuration(value.RetentionAge)
	if err != nil {
		return fmt.Errorf("retention_age: %w", err)
	}
	*c = Config{DataDir: value.DataDir, MetricsAddress: value.MetricsAddress, SegmentBytes: value.SegmentBytes, IndexEvery: value.IndexEvery, SyncInterval: interval, RetentionAge: retentionAge, RetentionBytes: value.RetentionBytes, MaxConnections: value.MaxConnections, Topics: value.Topics}
	return nil
}

// Validate rejects configurations that cannot safely initialize a broker.
func (c Config) Validate() error {
	if c.DataDir == "" {
		return errors.New("data_dir is required")
	}
	if c.SegmentBytes < 1024 {
		return errors.New("segment_bytes must be at least 1024")
	}
	if c.IndexEvery == 0 {
		return errors.New("index_every must be positive")
	}
	if c.SyncInterval < 0 {
		return errors.New("sync_interval cannot be negative")
	}
	if c.RetentionAge < 0 || c.RetentionBytes < 0 {
		return errors.New("retention values cannot be negative")
	}
	if c.MaxConnections <= 0 {
		return errors.New("max_connections must be positive")
	}
	if len(c.Topics) == 0 {
		return errors.New("at least one topic is required")
	}
	seen := make(map[uint16]bool)
	for _, topic := range c.Topics {
		if topic.ID == 0 || topic.Name == "" || topic.Partitions == 0 {
			return fmt.Errorf("topic %d needs a nonzero id, name, and partition count", topic.ID)
		}
		if seen[topic.ID] {
			return fmt.Errorf("duplicate topic id %d", topic.ID)
		}
		seen[topic.ID] = true
	}
	return nil
}
