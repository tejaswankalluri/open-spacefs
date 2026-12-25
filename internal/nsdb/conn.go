package nsdb

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/url"
	"runtime"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// conn is one SQLite connection with its prepared statements. It is used by one
// goroutine at a time. It talks to the driver directly: database/sql would add
// locks and conversions to every statement, and would hide which connection, and
// so which snapshot, a statement runs on.
type conn struct {
	db    *DB
	dc    driver.Conn
	stmts [numStmts]driver.Stmt
	ctx   context.Context // of the current call
	args  [dirsAtOnce]driver.NamedValue
	vals  [6]driver.Value
}

// openConn opens the database file, which must exist.
func openConn(path string, pragmas ...string) (*conn, error) {
	// A URI, because the driver cuts a plain path at the first question mark.
	uri := "file:" + (&url.URL{Path: path}).EscapedPath() + fmt.Sprintf("?mode=rw&vfs=%s&%s=%d", sumVFS, listParam, listNumber(path))
	if err := registerSums(); err != nil {
		return nil, err
	}
	dc, err := new(sqlite.Driver).Open(uri)
	if err != nil {
		return nil, wrap(err)
	}
	c := &conn{dc: dc, ctx: context.Background()}
	for _, p := range pragmas {
		if err := c.run("PRAGMA " + p); err != nil {
			c.close()
			return nil, err
		}
	}
	return c, nil
}

func (c *conn) close() error {
	for _, s := range c.stmts {
		if s != nil {
			_ = s.Close()
		}
	}
	return c.dc.Close()
}

// run executes SQL that is not worth preparing.
func (c *conn) run(sql string) error {
	_, err := c.dc.(driver.ExecerContext).ExecContext(context.Background(), sql, nil)
	return wrap(err)
}

// texts returns the first column of a query. Unlike the prepared statements it
// can be interrupted, as it may read the whole database.
func (c *conn) texts(ctx context.Context, sql string) ([]string, error) {
	rows, err := c.dc.(driver.QueryerContext).QueryContext(ctx, sql, nil)
	if err != nil {
		return nil, wrap(err)
	}
	defer rows.Close()
	var out []string
	vals := make([]driver.Value, len(rows.Columns()))
	for {
		if err := rows.Next(vals); err == io.EOF {
			return out, nil
		} else if err != nil {
			return nil, wrap(err)
		}
		out = append(out, fmt.Sprint(vals[0]))
	}
}

func (c *conn) prepare(id stmtID, args []driver.Value) (driver.Stmt, []driver.NamedValue, error) {
	if c.stmts[id] == nil {
		s, err := c.dc.Prepare(statements[id])
		if err != nil {
			return nil, nil, wrap(err)
		}
		c.stmts[id] = s
	}
	for i, a := range args {
		c.args[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return c.stmts[id], c.args[:len(args)], nil
}

// The statements are short, so they run without the caller's context, for which
// the driver would start a goroutine each time. exec and each look at it before
// they start instead.

func (c *conn) exec(id stmtID, args ...driver.Value) error {
	if err := c.ctx.Err(); err != nil {
		return err
	}
	return c.finish(id, args...)
}

// finish is exec for what must happen even if the caller has given up.
func (c *conn) finish(id stmtID, args ...driver.Value) error {
	s, named, err := c.prepare(id, args)
	if err != nil {
		return err
	}
	_, err = s.(driver.StmtExecContext).ExecContext(context.Background(), named)
	return wrap(err)
}

// each calls fn for every row, whose values are valid until fn returns, except
// that byte slices are fresh copies. fn may use the connection, but not for the
// same statement.
func (c *conn) each(id stmtID, cols int, fn func(v []driver.Value) error, args ...driver.Value) error {
	if err := c.ctx.Err(); err != nil {
		return err
	}
	s, named, err := c.prepare(id, args)
	if err != nil {
		return err
	}
	rows, err := s.(driver.StmtQueryContext).QueryContext(context.Background(), named)
	if err != nil {
		return wrap(err)
	}
	defer rows.Close()
	vals := make([]driver.Value, cols)
	for {
		if err := rows.Next(vals); err == io.EOF {
			return nil
		} else if err != nil {
			return wrap(err)
		}
		if err := fn(vals); err != nil {
			return err
		}
	}
}

// row returns the only row of a query, or nil. It is valid until the next call.
func (c *conn) row(id stmtID, cols int, args ...driver.Value) ([]driver.Value, error) {
	var out []driver.Value
	err := c.each(id, cols, func(v []driver.Value) error {
		out = c.vals[:copy(c.vals[:], v)]
		return nil
	}, args...)
	return out, err
}

// wrap marks the errors that mean damage. A violated constraint is one, too: all
// writes were checked against the tables before, so a table and its index
// contradict each other. Should a segment ever get past those checks, see
// DB.Apply.
func wrap(err error) error {
	var e *sqlite.Error
	if err == nil || !errors.As(err, &e) {
		return err
	}
	switch e.Code() & 0xff {
	case sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB, sqlite3.SQLITE_CONSTRAINT:
		return fmt.Errorf("%w: %w", ErrDamaged, err)
	}
	return fmt.Errorf("nsdb: %w", err)
}

func isConstraint(err error) bool {
	var e *sqlite.Error
	return errors.As(err, &e) && e.Code()&0xff == sqlite3.SQLITE_CONSTRAINT
}

// maxPoint is how many single reads run at once. More would only add
// connections, not speed.
var maxPoint = max(4, 2*runtime.GOMAXPROCS(0))
