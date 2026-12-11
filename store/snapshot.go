package store

import (
	"database/sql"
	"fmt"

	"binlog-explorer/metadata"
)

func nullableID(id int64) any {
	if id == 0 {
		return nil
	}
	return id
}
func nullableText(value string) any {
	if value == "" {
		return nil
	}
	return value
}
func nullableTableID(e Event) any {
	if e.Snapshot == nil {
		return nil
	}
	return e.TableID
}

func validateSnapshotEvent(e Event) error {
	if e.Snapshot == nil {
		if e.MetadataStatus == "verified" || e.SchemaSnapshotID != 0 || e.TableID != 0 || e.SnapshotOrigin != "" || e.BeforeKeyJSON != "" || e.AfterKeyJSON != "" {
			return fmt.Errorf("event %d: snapshot metadata is incomplete", e.ID)
		}
		return nil
	}
	if e.TableID > 1<<48-1 || (e.SnapshotOrigin != "live" && e.SnapshotOrigin != "provided" && e.SnapshotOrigin != "binlog") || (e.MetadataStatus == "verified" && e.SnapshotOrigin == "live") {
		return fmt.Errorf("event %d: invalid snapshot identity/origin/status", e.ID)
	}
	if err := e.Snapshot.Validate(); err != nil {
		return err
	}
	for _, image := range []struct{ raw, key string }{{e.BeforeJSON, e.BeforeKeyJSON}, {e.AfterJSON, e.AfterKeyJSON}} {
		if image.raw != "" {
			if err := e.Snapshot.CheckRow(image.raw, e.RowEncodingVersion); err != nil {
				return err
			}
		}
		key, err := metadata.KeyJSON(e.Snapshot.Columns, image.raw, e.RowEncodingVersion)
		if err != nil || key != image.key {
			return fmt.Errorf("event %d: typed key does not match row image", e.ID)
		}
	}
	return nil
}

// Cache only persisted identities within one insert batch. Canonical content
// remains part of the key, so shared pointers never bypass content validation.
// Both limits bound retained metadata independently of the row batch size.
const snapshotCacheEntries = 128
const snapshotCacheBytes = 1024 * 1024

type snapshotIdentity struct {
	source, schema, table, origin, raw string
}

type snapshotBatchCache struct {
	ids   map[snapshotIdentity]int64
	bytes int
}

func (c *snapshotBatchCache) persist(tx *sql.Tx, e Event, source string) (int64, error) {
	if err := validateSnapshotEvent(e); err != nil {
		return 0, err
	}
	if e.Snapshot == nil {
		return 0, nil
	}
	raw, digest, err := e.Snapshot.Canonical()
	if err != nil {
		return 0, err
	}
	identity := snapshotIdentity{source, e.SchemaName, e.TableName, e.SnapshotOrigin, raw}
	if id, ok := c.ids[identity]; ok {
		if e.SchemaSnapshotID != 0 && e.SchemaSnapshotID != id {
			return 0, fmt.Errorf("snapshot identity/content conflict")
		}
		return id, nil
	}
	if _, err := tx.Exec(`INSERT INTO schema_snapshots(source_id,schema_name,table_name,metadata_sha256,origin,metadata_json)
 VALUES (?,?,?,?,?,?) ON CONFLICT(source_id,schema_name,table_name,metadata_sha256,origin) DO NOTHING`, source, e.SchemaName, e.TableName, digest, e.SnapshotOrigin, raw); err != nil {
		return 0, err
	}
	var id int64
	var stored string
	if err := tx.QueryRow(`SELECT id,metadata_json FROM schema_snapshots WHERE source_id=? AND schema_name=? AND table_name=? AND metadata_sha256=? AND origin=?`, source, e.SchemaName, e.TableName, digest, e.SnapshotOrigin).Scan(&id, &stored); err != nil {
		return 0, err
	}
	if stored != raw || (e.SchemaSnapshotID != 0 && e.SchemaSnapshotID != id) {
		return 0, fmt.Errorf("snapshot identity/content conflict")
	}
	size := len(source) + len(e.SchemaName) + len(e.TableName) + len(e.SnapshotOrigin) + len(raw)
	if len(c.ids) < snapshotCacheEntries && size <= snapshotCacheBytes-c.bytes {
		c.ids[identity] = id
		c.bytes += size
	}
	return id, nil
}
