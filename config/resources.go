package config

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

const MiB = 1024 * 1024

type ScanConfig struct {
	Workers      int `yaml:"workers,omitempty"`
	BatchRows    int `yaml:"batch_rows,omitempty"`
	BatchBytesMB int `yaml:"batch_bytes_mb,omitempty"`
}

type ResourceConfig struct {
	MaxMemoryMB int64 `yaml:"max_memory_mb,omitempty"` // Go runtime soft limit, not process RSS.
	MaxProcs    int   `yaml:"max_procs,omitempty"`
	GCPercent   int   `yaml:"gc_percent,omitempty"`
}

// Normalize preserves old configs and zero-value Go callers. Zero means default.
// Validate all settings before changing global runtime controls or opening stores.
func (c *Config) Normalize() error {
	if c.Scan.Workers == 0 {
		c.Scan.Workers = 1
	}
	if c.Scan.BatchRows == 0 {
		c.Scan.BatchRows = 500
	}
	if c.Scan.BatchBytesMB == 0 {
		c.Scan.BatchBytesMB = 4
	}
	if c.Resources.MaxMemoryMB == 0 {
		c.Resources.MaxMemoryMB = 96
	}
	if c.Resources.MaxProcs == 0 {
		c.Resources.MaxProcs = 1
	}
	if c.Resources.GCPercent == 0 {
		c.Resources.GCPercent = 30
	}
	if c.Scan.Workers < 1 || c.Scan.BatchRows < 1 || c.Scan.BatchBytesMB < 1 || c.Scan.BatchBytesMB > 64 {
		return fmt.Errorf("invalid scan settings: workers/batch_rows must be positive; batch_bytes_mb must be 1–64")
	}
	if c.Resources.MaxMemoryMB < 16 || c.Resources.MaxMemoryMB > (1<<63-1)/MiB || c.Resources.MaxProcs < 1 || c.Resources.GCPercent < 1 {
		return fmt.Errorf("invalid resources settings: max_memory_mb must be at least 16 and fit int64 bytes; max_procs/gc_percent must be positive")
	}
	return nil
}

// EffectiveWorkers respects source transaction ordering even with older configs
// requesting parallel scans. Separate files may share one active transaction.
func (s ScanConfig) EffectiveWorkers() int { return 1 }

func (c *Config) ApplyResources() error {
	if err := c.Normalize(); err != nil {
		return err
	}
	runtime.GOMAXPROCS(c.Resources.MaxProcs)
	debug.SetMemoryLimit(c.Resources.MaxMemoryMB * MiB)
	debug.SetGCPercent(c.Resources.GCPercent)
	return nil
}
