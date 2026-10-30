package storage

import (
    "database/sql"
    "fmt"

    _ "modernc.org/sqlite"
)

func OpenDB(path string) (*sql.DB, error) {
    // modernc.org/sqlite dialect: one _pragma= per setting, applied in order
    // to every connection the pool ever opens.
    dsn := "file:" + path +
        "?_pragma=busy_timeout(5000)" +
        "&_pragma=journal_mode(WAL)" +
        "&_pragma=synchronous(NORMAL)"

    db, err := sql.Open("sqlite", dsn)
    if err != nil {
        return nil, fmt.Errorf("open sqlite %s: %w", path, err)
    }

    db.SetMaxOpenConns(1)

    // sql.Open is lazy — it doesn't touch the file. Force a connection now
    // so bad paths/DSNs fail at startup instead of on the first message.
    if err := db.Ping(); err != nil {
        _ = db.Close()
        return nil, fmt.Errorf("ping sqlite %s: %w", path, err)
    }

    return db, nil
}
