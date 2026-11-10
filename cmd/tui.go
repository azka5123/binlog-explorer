package cmd

import (
	"binlog-explorer/tui"
	"github.com/spf13/cobra"
)

var tuiCmd = &cobra.Command{
	Use:   "tui",
	Short: "Launch interactive TUI",
	RunE: func(cmd *cobra.Command, args []string) error {
		cfg.SourceID = flagSourceID
		return tui.Run(cfg, flagConfig)
	},
}

func init() {
	rootCmd.AddCommand(tuiCmd)
}
