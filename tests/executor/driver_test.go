package executor_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-sql-driver/mysql"
	_ "modernc.org/sqlite"
)

// A MySQL-shaped driver delegates DML/transactions to SQLite. Session and
// diagnostics are controlled locally; no server/container/network is involved.
var registerDriver sync.Once
var targetRegistry sync.Map
var nextTarget atomic.Int64

type fixtureDriver struct{}
type target struct {
	mu                                       sync.Mutex
	backend                                  *sql.DB
	engine                                   string
	failAt, warningAt, affectedErrorAt       int
	commitError, rollbackError, restoreError bool
	dml, commits, rollbacks, opens, closes   int
	connections                              []*fixtureConn
}
type fixtureConn struct {
	target   *target
	inner    *sql.Conn
	tx       *sql.Tx
	session  map[string]driver.Value
	warnings int64
}
type fixtureTx struct{ conn *fixtureConn }
type fixtureRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (r *fixtureRows) Columns() []string { return r.columns }
func (r *fixtureRows) Close() error      { return nil }
func (r *fixtureRows) Next(out []driver.Value) error {
	if r.index == len(r.values) {
		return io.EOF
	}
	copy(out, r.values[r.index])
	r.index++
	return nil
}
func rows(columns []string, values ...[]driver.Value) driver.Rows {
	return &fixtureRows{columns: columns, values: values}
}
func original() map[string]driver.Value {
	return map[string]driver.Value{"sql_mode": "ANSI_QUOTES", "time_zone": "SYSTEM", "foreign_key_checks": int64(0), "character_set_client": "latin1", "character_set_results": nil, "character_set_connection": "latin1", "collation_connection": "latin1_swedish_ci"}
}

func (fixtureDriver) Open(name string) (driver.Conn, error) {
	value, ok := targetRegistry.Load(name)
	if !ok {
		return nil, fmt.Errorf("unknown test target")
	}
	t := value.(*target)
	inner, err := t.backend.Conn(context.Background())
	if err != nil {
		return nil, err
	}
	c := &fixtureConn{target: t, inner: inner, session: original()}
	t.mu.Lock()
	t.opens++
	t.connections = append(t.connections, c)
	t.mu.Unlock()
	return c, nil
}
func (c *fixtureConn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("fixture only supports context operations")
}
func (c *fixtureConn) Close() error {
	c.target.mu.Lock()
	c.target.closes++
	c.target.mu.Unlock()
	return c.inner.Close()
}
func (c *fixtureConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c *fixtureConn) IsValid() bool                      { return true }
func (c *fixtureConn) ResetSession(context.Context) error { return nil }
func (c *fixtureConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tx, err := c.inner.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.IsolationLevel(opts.Isolation), ReadOnly: opts.ReadOnly})
	if err != nil {
		return nil, err
	}
	c.tx = tx
	return &fixtureTx{c}, nil
}
func (t *fixtureTx) Commit() error {
	err := t.conn.tx.Commit()
	t.conn.tx = nil
	target := t.conn.target
	target.mu.Lock()
	defer target.mu.Unlock()
	target.commits++
	if target.commitError {
		return &mysql.MySQLError{Number: 2013, Message: "never-log"}
	}
	return err
}
func (t *fixtureTx) Rollback() error {
	err := t.conn.tx.Rollback()
	t.conn.tx = nil
	target := t.conn.target
	target.mu.Lock()
	defer target.mu.Unlock()
	target.rollbacks++
	if target.rollbackError {
		return &mysql.MySQLError{Number: 2013, Message: "never-log"}
	}
	return err
}

type affectedError struct{}

func (affectedError) LastInsertId() (int64, error) { return 0, nil }
func (affectedError) RowsAffected() (int64, error) { return 0, fmt.Errorf("never-log") }

func (c *fixtureConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t := c.target
	t.mu.Lock()
	defer t.mu.Unlock()
	if strings.HasPrefix(query, "SET SESSION ") {
		name := strings.TrimSpace(strings.Split(strings.TrimPrefix(query, "SET SESSION "), "=")[0])
		if t.restoreError && name == "sql_mode" && args[0].Value == "ANSI_QUOTES" {
			return nil, fmt.Errorf("never-log")
		}
		c.session[name] = args[0].Value
		if name == "foreign_key_checks" {
			pragma := "PRAGMA foreign_keys=OFF"
			if args[0].Value == int64(1) {
				pragma = "PRAGMA foreign_keys=ON"
			}
			if _, err := c.inner.ExecContext(ctx, pragma); err != nil {
				return nil, err
			}
		}
		return driver.RowsAffected(0), nil
	}
	if strings.HasPrefix(query, "SET NAMES ") {
		c.session["character_set_client"] = "utf8mb4"
		c.session["character_set_results"] = "utf8mb4"
		c.session["character_set_connection"] = "utf8mb4"
		c.session["collation_connection"] = "utf8mb4_unicode_ci"
		return driver.RowsAffected(0), nil
	}
	t.dml++
	c.warnings = 0
	if t.failAt == t.dml {
		return nil, &mysql.MySQLError{Number: 1062, Message: "duplicate key 'never-log'"}
	}
	query = strings.TrimSuffix(query, " LIMIT 1") // SQLite omits MySQL UPDATE LIMIT.
	var result sql.Result
	var err error
	if c.tx != nil {
		result, err = c.tx.ExecContext(ctx, query)
	} else {
		result, err = c.inner.ExecContext(ctx, query)
	}
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE") {
			return nil, &mysql.MySQLError{Number: 1062, Message: "duplicate key 'never-log'"}
		}
		if strings.Contains(err.Error(), "FOREIGN KEY") {
			return nil, &mysql.MySQLError{Number: 1452, Message: "never-log"}
		}
		return nil, err
	}
	if t.warningAt == t.dml {
		c.warnings = 1
	}
	if t.affectedErrorAt == t.dml {
		return affectedError{}, nil
	}
	count, err := result.RowsAffected()
	return driver.RowsAffected(count), err
}

func (c *fixtureConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t := c.target
	t.mu.Lock()
	defer t.mu.Unlock()
	if strings.Contains(query, "@@SESSION.sql_mode") {
		names := []string{"sql_mode", "time_zone", "foreign_key_checks", "character_set_client", "character_set_results", "character_set_connection", "collation_connection"}
		values := []driver.Value{}
		for _, name := range names {
			values = append(values, c.session[name])
		}
		return rows(names, values), nil
	}
	if strings.Contains(query, "FROM information_schema.columns") {
		return rows([]string{"name", "type", "column_type", "charset", "collation", "nullable", "extra", "pk"}, []driver.Value{"code", "int", "int", "", "", "NO", "", int64(1)}, []driver.Value{"note", "int", "int", "", "", "NO", "", int64(0)}), nil
	}
	if strings.Contains(query, "SELECT ENGINE") {
		return rows([]string{"engine"}, []driver.Value{t.engine}), nil
	}
	if query == "SHOW COUNT(*) WARNINGS" {
		return rows([]string{"count"}, []driver.Value{c.warnings}), nil
	}
	var result *sql.Rows
	var err error
	if c.tx != nil {
		result, err = c.tx.QueryContext(ctx, query)
	} else {
		result, err = c.inner.QueryContext(ctx, query)
	}
	if err != nil {
		return nil, err
	}
	defer result.Close()
	columns, err := result.Columns()
	if err != nil {
		return nil, err
	}
	out := &fixtureRows{columns: columns}
	for result.Next() {
		values := make([]driver.Value, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := result.Scan(pointers...); err != nil {
			return nil, err
		}
		out.values = append(out.values, values)
	}
	return out, result.Err()
}

func fixtureTarget(t *testing.T) (*target, *sql.DB) {
	t.Helper()
	registerDriver.Do(func() { sql.Register("transaction-fixture", fixtureDriver{}) })
	backend, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	backend.SetMaxOpenConns(1)
	if _, err := backend.Exec("CREATE TABLE t (code INTEGER PRIMARY KEY,note INTEGER NOT NULL); INSERT INTO t VALUES(1,10); CREATE TABLE parent(code INTEGER PRIMARY KEY); CREATE TABLE child(code INTEGER PRIMARY KEY,note INTEGER NOT NULL, FOREIGN KEY(code) REFERENCES parent(code))"); err != nil {
		t.Fatal(err)
	}
	target := &target{backend: backend, engine: "InnoDB"}
	key := fmt.Sprint(nextTarget.Add(1))
	targetRegistry.Store(key, target)
	db, err := sql.Open("transaction-fixture", key)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close(); backend.Close(); targetRegistry.Delete(key) })
	return target, db
}
