package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

type MySQLConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	Database string `yaml:"database"`
}

type SQLiteConfig struct {
	Path string `yaml:"path"`
}

type Config struct {
	Scan          ScanConfig        `yaml:"scan,omitempty"`
	Resources     ResourceConfig    `yaml:"resources,omitempty"`
	MetadataFile  string            `yaml:"metadata_file,omitempty"`
	SourceID      string            `yaml:"-"` // Runtime stream selection, excluded from saved configuration.
	MySQL         MySQLConfig       `yaml:"mysql"`
	SchemaMapping map[string]string `yaml:"schema_mapping"`
	SQLite        SQLiteConfig      `yaml:"sqlite"`
}

func (c *MySQLConfig) DSN() string {
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s",
		c.User,
		c.Password,
		c.Host,
		c.Port,
		c.Database,
	)
}

func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config: %w", err)
	}
	defer f.Close()

	cfg := &Config{
		MySQL: MySQLConfig{
			Host:     "127.0.0.1",
			Port:     3306,
			User:     "root",
			Database: "information_schema",
		},
		SQLite: SQLiteConfig{
			Path: "binlog.db",
		},
		SchemaMapping: map[string]string{},
	}

	if err := yaml.NewDecoder(f).Decode(cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := cfg.Normalize(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func Save(cfg *Config, path string) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("save config: %w", err)
	}
	defer f.Close()
	return yaml.NewEncoder(f).Encode(cfg)
}
