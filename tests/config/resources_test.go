package config_test

import (
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"

	"binlog-explorer/config"
)

func loadConfig(t *testing.T, yaml string) (*config.Config, error) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(yaml), 0600); err != nil {
		t.Fatal(err)
	}
	return config.Load(p)
}

func TestOldConfigAndExampleHaveUsableResourceDefaults(t *testing.T) {
	legacy, err := loadConfig(t, "sqlite:\n  path: old.db\n")
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Scan.Workers != 1 || legacy.Scan.BatchRows != 500 || legacy.Scan.BatchBytesMB != 4 || legacy.Resources.MaxMemoryMB != 96 || legacy.Resources.MaxProcs != 1 || legacy.Resources.GCPercent != 30 {
		t.Fatalf("legacy defaults: %+v %+v", legacy.Scan, legacy.Resources)
	}
	example, err := config.Load("../../config.yaml.example")
	if err != nil || example == nil {
		t.Fatalf("example config: %v", err)
	}
	if example.Scan != legacy.Scan || example.Resources != legacy.Resources {
		t.Fatal("example disagrees with backwards-compatible defaults")
	}
}

func TestConfigSavePreservesResourceSettings(t *testing.T) {
	c, err := loadConfig(t, "scan:\n  workers: 8\n  batch_rows: 17\n  batch_bytes_mb: 2\nresources:\n  max_memory_mb: 128\n  max_procs: 2\n  gc_percent: 40\n")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "saved.yaml")
	// Settings modifies existing Config fields; new settings must survive Save.
	c.SQLite.Path = "updated.db"
	if err := config.Save(c, path); err != nil {
		t.Fatal(err)
	}
	reloaded, err := config.Load(path)
	if err != nil || reloaded.Scan != c.Scan || reloaded.Resources != c.Resources || reloaded.SQLite.Path != "updated.db" {
		t.Fatalf("round-trip settings failed: %v", err)
	}
	if reloaded.Scan.EffectiveWorkers() != 1 {
		t.Fatal("parallel config bypassed source transaction ordering")
	}
}

func TestInvalidResourceSettingsRejected(t *testing.T) {
	for _, yaml := range []string{
		"scan:\n  workers: -1", "scan:\n  batch_rows: -1",
		"scan:\n  batch_bytes_mb: 65", "scan:\n  batch_bytes_mb: -1",
		"resources:\n  max_memory_mb: 15", "resources:\n  max_memory_mb: -1",
		"resources:\n  max_memory_mb: 9223372036854775807",
		"resources:\n  max_procs: -1", "resources:\n  gc_percent: -1",
	} {
		if _, err := loadConfig(t, yaml); err == nil {
			t.Fatalf("invalid settings accepted: %s", yaml)
		}
	}
}

func TestApplyResourcesChangesRuntimeAndRejectsInvalidWithoutSideEffects(t *testing.T) {
	procs := runtime.GOMAXPROCS(0)
	limit := debug.SetMemoryLimit(-1)
	gc := debug.SetGCPercent(30)
	t.Cleanup(func() {
		runtime.GOMAXPROCS(procs)
		debug.SetMemoryLimit(limit)
		debug.SetGCPercent(gc)
	})
	c := &config.Config{Resources: config.ResourceConfig{MaxMemoryMB: 128, MaxProcs: 1, GCPercent: 40}}
	if err := c.ApplyResources(); err != nil {
		t.Fatal(err)
	}
	if runtime.GOMAXPROCS(0) != 1 || debug.SetMemoryLimit(-1) != 128*config.MiB {
		t.Fatal("resource settings not applied to Go runtime")
	}
	if previous := debug.SetGCPercent(40); previous != 40 {
		t.Fatalf("gc percent = %d", previous)
	}
	c.Resources.MaxMemoryMB = -1
	c.Resources.MaxProcs = 2
	if err := c.ApplyResources(); err == nil || runtime.GOMAXPROCS(0) != 1 || debug.SetMemoryLimit(-1) != 128*config.MiB {
		t.Fatal("invalid settings changed global runtime controls")
	}
}
