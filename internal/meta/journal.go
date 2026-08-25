package meta

import (
	"fmt"
	"strings"
)

// JournalEntry is one intent-journal record: a durable-ish note that a write-
// path step happened, used by mount-time recovery to classify what the last
// process left behind. Entries are advisory — object PUTs and manifest commits
// are atomic in storage, so a lost entry can only leave orphans, never
// corruption (architecture §5.3).
type JournalEntry struct {
	ID        int64
	Space     string
	FileUUID  string
	Op        string // "stage_block" | "manifest_commit"
	Payload   []byte
	CreatedAt int64
}

// JournalAppend records one intent entry.
func (d *DB) JournalAppend(space, uuid, op string, payload []byte) error {
	if _, err := d.execRetry(`INSERT INTO journal(space, file_uuid, op, payload)
		VALUES (?,?,?,?)`, space, uuid, op, payload); err != nil {
		return fmt.Errorf("meta: journal append %s/%s %s: %w", space, uuid, op, err)
	}
	return nil
}

// JournalAppendBatch inserts many entries in ONE transaction — the group-commit
// drain path. The DB runs a single pooled connection, so the batch must ride
// an explicit tx rather than N autocommit statements behind one lock cycle.
func (d *DB) JournalAppendBatch(entries []JournalEntry) error {
	if len(entries) == 0 {
		return nil
	}
	tx, err := d.sql.Begin()
	if err != nil {
		return fmt.Errorf("meta: journal batch begin: %w", err)
	}
	stmt, err := tx.Prepare(`INSERT INTO journal(space, file_uuid, op, payload)
		VALUES (?,?,?,?)`)
	if err != nil {
		tx.Rollback()
		return fmt.Errorf("meta: journal batch prepare: %w", err)
	}
	for _, e := range entries {
		if _, err := stmt.Exec(e.Space, e.FileUUID, e.Op, e.Payload); err != nil {
			stmt.Close()
			tx.Rollback()
			return fmt.Errorf("meta: journal batch exec %s/%s: %w", e.Space, e.FileUUID, err)
		}
	}
	if err := stmt.Close(); err != nil {
		tx.Rollback()
		return fmt.Errorf("meta: journal batch stmt close: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("meta: journal batch commit: %w", err)
	}
	return nil
}

// JournalList returns a space's entries oldest-first.
func (d *DB) JournalList(space string) ([]JournalEntry, error) {
	rows, err := d.sql.Query(`SELECT id, space, file_uuid, op, payload, created_at
		FROM journal WHERE space=? ORDER BY id ASC`, space)
	if err != nil {
		return nil, fmt.Errorf("meta: journal list %s: %w", space, err)
	}
	defer rows.Close()
	var out []JournalEntry
	for rows.Next() {
		var e JournalEntry
		if err := rows.Scan(&e.ID, &e.Space, &e.FileUUID, &e.Op, &e.Payload, &e.CreatedAt); err != nil {
			return nil, fmt.Errorf("meta: journal scan: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// JournalDeleteIDs removes processed entries by primary key.
func (d *DB) JournalDeleteIDs(ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	var b strings.Builder
	args := make([]any, 0, len(ids))
	b.WriteString(`DELETE FROM journal WHERE id IN (`)
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('?')
		args = append(args, id)
	}
	b.WriteByte(')')
	if _, err := d.execRetry(b.String(), args...); err != nil {
		return fmt.Errorf("meta: journal delete %d ids: %w", len(ids), err)
	}
	return nil
}

// JournalClear drops every entry of one file (recovery finished with it).
func (d *DB) JournalClear(space, uuid string) error {
	if _, err := d.execRetry(`DELETE FROM journal WHERE space=? AND file_uuid=?`,
		space, uuid); err != nil {
		return fmt.Errorf("meta: journal clear %s/%s: %w", space, uuid, err)
	}
	return nil
}

// JournalCount reports how many entries a space carries (status/tests).
func (d *DB) JournalCount(space string) (int64, error) {
	var n int64
	if err := d.sql.QueryRow(
		`SELECT COUNT(*) FROM journal WHERE space=?`, space).Scan(&n); err != nil {
		return 0, fmt.Errorf("meta: journal count %s: %w", space, err)
	}
	return n, nil
}
