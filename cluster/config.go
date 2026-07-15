package cluster

import (
	"fmt"
	"os"
	"slices"
	"time"

	"gopkg.in/yaml.v3"
)

// Config describes a single hoard node and its static cluster membership.
type Config struct {
	Listen           string        `yaml:"listen"`
	Advertise        string        `yaml:"advertise"`
	MetricsListen    string        `yaml:"metricsListen"`
	Nodes            []string      `yaml:"nodes"`
	MaxBytes         int64         `yaml:"maxBytes"`
	MaxEntries       int           `yaml:"maxEntries"`
	DefaultTTL       time.Duration `yaml:"defaultTtl"`
	SweepInterval    time.Duration `yaml:"sweepInterval"`
	VirtualNodes     int           `yaml:"virtualNodes"`
	ReplicationQueue int           `yaml:"replicationQueue"`
}

// LoadConfig reads and validates a YAML config file.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return &cfg, nil
}

// Validate checks required fields and fills defaults.
func (c *Config) Validate() error {
	if c.Listen == "" {
		return fmt.Errorf("listen address is required")
	}
	if c.Advertise == "" {
		c.Advertise = c.Listen
	}
	if len(c.Nodes) == 0 {
		c.Nodes = []string{c.Advertise}
	}
	if !slices.Contains(c.Nodes, c.Advertise) {
		return fmt.Errorf("advertise address %q must be listed in nodes", c.Advertise)
	}
	if c.ReplicationQueue <= 0 {
		c.ReplicationQueue = 1024
	}
	return nil
}
