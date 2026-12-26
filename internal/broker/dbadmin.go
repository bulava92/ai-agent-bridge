package broker

import (
	"database/sql"
	"fmt"
	"time"

	"mandarin/internal/protocol"
)

var resetTables = []string{
	"room_deliveries",
	"room_posts",
	"room_members",
	"rooms",
	"delivery_labels",
	"messages",
	"completions",
	"creations",
	"chat_models",
	"file_locks",
	"history_blocks",
	"titles",
	"visibility",
	"subagents",
	"chats",
}

func compactDB(db *sql.DB) error {
	if _, err := db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		return err
	}
	_, err := db.Exec("VACUUM")
	return err
}

func pruneDB(db *sql.DB, now time.Time) error {
	if err := expire(db, now); err != nil {
		return err
	}
	return compactDB(db)
}

func resetDB(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, table := range resetTables {
		if _, err := tx.Exec("DELETE FROM " + table); err != nil {
			return fmt.Errorf("clear %s: %w", table, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return compactDB(db)
}

// PruneDB expires stale records and compacts the local SQLite database.
func PruneDB() error {
	db, err := openDB(protocol.Setting("MANDARIN_DB", "/var/lib/mandarin/bridge.sqlite"))
	if err != nil {
		return err
	}
	defer db.Close()
	return pruneDB(db, time.Now())
}

// ResetDB deletes all rows from the local SQLite database and compacts it.
func ResetDB() error {
	db, err := openDB(protocol.Setting("MANDARIN_DB", "/var/lib/mandarin/bridge.sqlite"))
	if err != nil {
		return err
	}
	defer db.Close()
	return resetDB(db)
}
