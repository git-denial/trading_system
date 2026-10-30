package storage

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"
)

// OpenDB opens (or creates) a service-owned SQLite database in WAL mode.
//
// All pragmas ride in the DSN (modernc.org/sqlite syntax: one _pragma=
// per setting) so they are applied to every connection the pool ever
// opens, including any re-opened later:
//
//	busy_timeout(5000)  insurance against external writers (CLI, stuck old process)
//	journal_mode(WAL)   append-only writes; the only journal mode where
//	                    synchronous=NORMAL is documented corruption-safe on power loss
//	synchronous(NORMAL) no per-commit fsync; safe because of WAL
//
// MaxOpenConns(1) matches the single-writer model of the consumers and
// makes deferred-BEGIN lock-upgrade failures impossible within this process.
func OpenDB(path string) (*sql.DB, error) {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create data dir %s: %w", dir, err)
		}
	}

	dsn := "file:" + path +
		"?_pragma=busy_timeout(5000)" +
		"&_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)"

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)

	// sql.Open is lazy — force a connection now so a bad path or DSN
	// fails at startup, not on the first consumed message.
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite %s: %w", path, err)
	}
	return db, nil
}
