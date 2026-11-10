package cmd_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlog-explorer/config"
)

func TestCLIScanUsesConfigAndWorkerFlagOverride(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "binlog.000001"), []byte{0xfe, 'b', 'i', 'n'}, 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "scan.db")
	c := &config.Config{SQLite: config.SQLiteConfig{Path: path}, Scan: config.ScanConfig{Workers: 8, BatchRows: 17, BatchBytesMB: 2}, Resources: config.ResourceConfig{MaxMemoryMB: 128, MaxProcs: 1}}
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := config.Save(c, cfgPath); err != nil {
		t.Fatal(err)
	}
	output, err := runCommand(t, cfgPath, "scan", dir)
	if err != nil || !strings.Contains(output, "Workers: 1 (requested: 8; source order)") || !strings.Contains(output, "17 rows / 2 MiB") || !strings.Contains(output, "Go memory target: 128 MiB") {
		t.Fatalf("config scan: %s %v", output, err)
	}
	output, err = runCommand(t, cfgPath, "scan", dir, "--workers", "3")
	if err != nil || !strings.Contains(output, "requested: 3;") || !strings.Contains(output, "unchanged") {
		t.Fatalf("worker override: %s %v", output, err)
	}
}

func TestCLIRejectsInvalidMemoryConfigBeforeCreatingIndex(t *testing.T) {
	dir := t.TempDir()
	index := filepath.Join(dir, "untouched.db")
	cfg := filepath.Join(dir, "config.yaml")
	if err := config.Save(&config.Config{SQLite: config.SQLiteConfig{Path: index}, Resources: config.ResourceConfig{MaxMemoryMB: -1}}, cfg); err != nil {
		t.Fatal(err)
	}
	output, err := runCommand(t, cfg, "list")
	if err == nil || !strings.Contains(output, "invalid resources settings") {
		t.Fatalf("invalid config accepted: %s %v", output, err)
	}
	if _, err := os.Stat(index); !os.IsNotExist(err) {
		t.Fatal("invalid config created index")
	}
}
