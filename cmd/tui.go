package cmd

import (
	"github.com/spf13/cobra"
	"binlog-explorer/tui"
)

var tuiCmd = &cobra.Command{
	Use:   "tui",
	Short: "Launch interactive TUI",
	RunE: func(cmd *cobra.Command, args []string) error {
		return tui.Run(cfg, flagConfig)
	},
}

func init() {
	rootCmd.AddCommand(tuiCmd)
}