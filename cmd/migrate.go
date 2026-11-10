package cmd

import (
	"fmt"
	"os"
	"time"

	"binlog-explorer/store"
	"github.com/spf13/cobra"
)

var flagBackup string

var migrateCmd = &cobra.Command{
	Use:   "migrate",
	Short: "Back up and explicitly upgrade a SQLite index to v3",
	Args:  cobra.NoArgs,
	RunE:  runMigrate,
}

func init() {
	migrateCmd.Flags().StringVar(&flagBackup, "backup", "", "New backup file path (default: index.pre-v3.TIMESTAMP.db)")
	rootCmd.AddCommand(migrateCmd)
}

func runMigrate(cmd *cobra.Command, args []string) error {
	// A typo in --index must not create an empty database during migration.
	if _, err := os.Stat(getIndex()); err != nil {
		return fmt.Errorf("open existing index: %w", err)
	}
	st, err := store.New(getIndex())
	if err != nil {
		return err
	}
	defer st.Close()
	if st.Version() == store.SchemaVersion {
		fmt.Fprintln(cmd.OutOrStdout(), "Index already uses schema v3; no migration needed.")
		return nil
	}
	summary, err := st.Summary()
	if err != nil {
		return err
	}
	backup := flagBackup
	if backup == "" {
		backup = getIndex() + ".pre-v3." + time.Now().Format("20060102_150405.000000000") + ".db"
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Migrate index: %s\nEvents retained: %d\nBackup: %s\n", getIndex(), summary["INSERT"]+summary["UPDATE"]+summary["DELETE"], backup)
	if err := st.Migrate(backup); err != nil {
		return err
	}
	fmt.Fprintln(cmd.OutOrStdout(), "Schema v3 ready. Events, IDs and existing checkpoints are retained; legacy rows remain available for list.")
	return nil
}
