package storage

import (
	"database/sql"
	"fmt"

	_ "modernc.org/sqlite"
)

// OpenReadOnly opens a database file for reading only. Use it for tools
// (reconciler, debug endpoints, backups) that must never write: mode=ro
// makes that a structural guarantee rather than a promise. Read-only
// connections can have their own pool size because WAL lets readers run
// alongside the single writer without blocking it.
//
// Note: if a hard crash left a -wal file without a -shm file, SQLite
// needs write access to recover it — open the DB once with a writable
// connection (e.g. run the owning service) before reconciling offline.
func OpenReadOnly(path string) (*sql.DB, error) {
	dsn := "file:" + path +
		"?mode=ro" +
		"&_pragma=busy_timeout(5000)"

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite read-only %s: %w", path, err)
	}
	db.SetMaxOpenConns(4)

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite read-only %s: %w", path, err)
	}
	return db, nil
}
