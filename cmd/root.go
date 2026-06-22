package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"binlog-explorer/config"
)

var (
	flagConfig string
	cfg        *config.Config
)

var rootCmd = &cobra.Command{
	Use:   "binlog-explorer",
	Short: "Parse, index, and restore MySQL binlog events",
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		var err error
		cfg, err = config.Load(flagConfig)
		if err != nil {
			return fmt.Errorf("load config: %w", err)
		}
		return nil
	},
}

func Execute() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// flagIndex dan flagDSN tetap ada sebagai override dari CLI
// kalau tidak di-set, pakai nilai dari config.yaml
var (
	flagIndex string
	flagDSN   string
)

func init() {
	rootCmd.PersistentFlags().StringVar(
		&flagConfig, "config", "config.yaml", "Path to config file",
	)
	rootCmd.PersistentFlags().StringVar(
		&flagIndex, "index", "", "Override SQLite index path from config",
	)
	rootCmd.PersistentFlags().StringVar(
		&flagDSN, "dsn", "", "Override MySQL DSN from config",
	)
}

// getIndex: pakai --index CLI kalau ada, fallback ke config
func getIndex() string {
	if flagIndex != "" {
		return flagIndex
	}
	return cfg.SQLite.Path
}

// getDSN: pakai --dsn CLI kalau ada, fallback ke config
func getDSN() string {
	if flagDSN != "" {
		return flagDSN
	}
	return cfg.MySQL.DSN()
}