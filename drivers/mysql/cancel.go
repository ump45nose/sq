package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"log/slog"
	"reflect"
	"strconv"
	"time"

	"github.com/neilotoole/sq/libsq/core/errz"
	"github.com/neilotoole/sq/libsq/core/lg/lga"
	sqdriver "github.com/neilotoole/sq/libsq/driver"
)

// killQueryTimeout bounds how long sq waits for KILL QUERY to complete. It's
// less than main's two-second hard-shutdown timeout, so sq can report the
// cancellation before exiting.
const killQueryTimeout = 1500 * time.Millisecond

// cancelConnector wraps a MySQL connector so that a canceled statement is
// stopped on the server. go-sql-driver/mysql closes the client connection when
// its context is canceled, but the server doesn't notice until it next writes
// to that connection, which for a long-running write is when the statement has
// finished. Instead, before running a statement, sq reads the connection's ID,
// and on cancellation runs KILL QUERY <id> on another connection.
type cancelConnector struct {
	driver.Connector
	log *slog.Logger

	// killQuery stops the statement running on connection id. It's a field so
	// tests can observe and block it.
	killQuery func(ctx context.Context, id int64) error
}

// newCancelConnector returns a connector that wraps base. If log is nil,
// slog.Default is used.
func newCancelConnector(base driver.Connector, log *slog.Logger) *cancelConnector {
	if log == nil {
		log = slog.Default()
	}
	c := &cancelConnector{Connector: base, log: log}
	c.killQuery = c.killQueryOnNewConn
	return c
}

// Connect implements driver.Connector.
func (c *cancelConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &cancelConn{Conn: conn, connector: c}, nil
}

// killQueryOnNewConn runs KILL QUERY id on a new connection to the same
// server. A separate connection is required because id's connection is busy
// with the statement being canceled, and may be closed by the MySQL driver
// concurrently with this call.
func (c *cancelConnector) killQueryOnNewConn(ctx context.Context, id int64) error {
	ctx, cancel := context.WithTimeout(ctx, killQueryTimeout)
	defer cancel()

	db := sql.OpenDB(c.Connector)
	defer func() { _ = db.Close() }()

	// id is an int64 from SELECT CONNECTION_ID(), so the SQL is safe to build.
	_, err := db.ExecContext(ctx, "KILL QUERY "+strconv.FormatInt(id, 10))
	if err != nil {
		return errz.Wrapf(err, "KILL QUERY %d", id)
	}
	return nil
}

// cancelConn is a driver.Conn that forwards operations to its embedded Conn,
// and arranges for a canceled statement to be killed on the server.
type cancelConn struct {
	driver.Conn
	connector *cancelConnector

	// id is the connection's MySQL connection ID, once read. database/sql
	// does not use a connection concurrently, so no lock is needed.
	id int64
}

var (
	_ driver.Conn               = (*cancelConn)(nil)
	_ driver.ConnPrepareContext = (*cancelConn)(nil)
	_ driver.ConnBeginTx        = (*cancelConn)(nil)
	_ driver.ExecerContext      = (*cancelConn)(nil)
	_ driver.QueryerContext     = (*cancelConn)(nil)
	_ driver.Pinger             = (*cancelConn)(nil)
	_ driver.NamedValueChecker  = (*cancelConn)(nil)
	_ driver.SessionResetter    = (*cancelConn)(nil)
	_ driver.Validator          = (*cancelConn)(nil)
)

// connectionID returns the MySQL connection ID, reading it with
// SELECT CONNECTION_ID() on the connection itself the first time.
func (c *cancelConn) connectionID(ctx context.Context) (int64, error) {
	if c.id != 0 {
		return c.id, nil
	}

	q, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return 0, errz.New("mysql: connection does not support QueryerContext")
	}

	rows, err := q.QueryContext(ctx, "SELECT CONNECTION_ID()", nil)
	if err != nil {
		return 0, errz.Wrap(err, "get MySQL connection ID")
	}
	defer func() { _ = rows.Close() }()

	dest := make([]driver.Value, 1)
	if err = rows.Next(dest); err != nil {
		if err == io.EOF {
			return 0, errz.New("mysql: SELECT CONNECTION_ID() returned no rows")
		}
		return 0, errz.Wrap(err, "get MySQL connection ID")
	}

	id, ok := valueToConnID(dest[0])
	if !ok {
		return 0, errz.Errorf("mysql: unexpected CONNECTION_ID() value %v", dest[0])
	}
	c.id = id
	return id, nil
}

func valueToConnID(v driver.Value) (int64, bool) {
	switch v := v.(type) {
	case int64:
		return v, v > 0
	case []byte:
		id, err := strconv.ParseInt(string(v), 10, 64)
		return id, err == nil && id > 0
	case string:
		id, err := strconv.ParseInt(v, 10, 64)
		return id, err == nil && id > 0
	default:
		return 0, false
	}
}

// beforeStatement returns the connection ID and starts the cancellation
// watcher for a statement running with ctx. The returned wait func must be
// called when the statement, or its rows, are done; it stops the watcher, or
// waits for any KILL QUERY it started to finish.
func (c *cancelConn) beforeStatement(ctx context.Context) (wait func() error, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}

	id, err := c.connectionID(ctx)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}

	done := make(chan struct{})
	var killErr error
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		killErr = c.connector.killQuery(context.Background(), id)
		if killErr != nil {
			c.connector.log.Warn("Failed to stop MySQL statement after cancellation",
				lga.Conn, id, lga.Err, killErr)
		}
	})

	return func() error {
		if stop() {
			// The context wasn't canceled before the statement finished.
			return nil
		}
		<-done
		return killErr
	}, nil
}

func wrapCancelErr(ctx context.Context, err error, killErr error) error {
	if err == nil || killErr == nil {
		return err
	}
	cancelErr := ctx.Err()
	if cancelErr == nil {
		cancelErr = err
	}
	return &sqdriver.ExecStopError{CancelErr: cancelErr, StopErr: killErr}
}

func (c *cancelConn) runExec(ctx context.Context, fn func(context.Context) (driver.Result, error),
) (driver.Result, error) {
	wait, err := c.beforeStatement(ctx)
	if err != nil {
		return nil, err
	}
	res, err := fn(ctx)
	killErr := wait()
	return res, wrapCancelErr(ctx, err, killErr)
}

func (c *cancelConn) runQuery(ctx context.Context, fn func(context.Context) (driver.Rows, error),
) (driver.Rows, error) {
	wait, err := c.beforeStatement(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := fn(ctx)
	if err != nil {
		killErr := wait()
		return nil, wrapCancelErr(ctx, err, killErr)
	}
	return wrapCancelRows(rows, wait), nil
}

// Prepare implements driver.Conn.
func (c *cancelConn) Prepare(query string) (driver.Stmt, error) {
	stmt, err := c.Conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &cancelStmt{conn: c, stmt: stmt}, nil
}

// PrepareContext implements driver.ConnPrepareContext.
func (c *cancelConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if p, ok := c.Conn.(driver.ConnPrepareContext); ok {
		stmt, err := p.PrepareContext(ctx, query)
		if err != nil {
			return nil, err
		}
		return &cancelStmt{conn: c, stmt: stmt}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.Prepare(query)
}

// Close implements driver.Conn.
func (c *cancelConn) Close() error { return c.Conn.Close() }

// Begin implements driver.Conn.
func (c *cancelConn) Begin() (driver.Tx, error) { return c.Conn.Begin() }

// BeginTx implements driver.ConnBeginTx.
func (c *cancelConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if b, ok := c.Conn.(driver.ConnBeginTx); ok {
		return b.BeginTx(ctx, opts)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.Isolation != 0 || opts.ReadOnly {
		return nil, errz.New("mysql: connection does not support transaction options")
	}
	return c.Conn.Begin()
}

// Exec implements driver.Execer.
func (c *cancelConn) Exec(query string, args []driver.Value) (driver.Result, error) {
	if e, ok := c.Conn.(driver.Execer); ok {
		return e.Exec(query, args)
	}
	return nil, driver.ErrSkip
}

// ExecContext implements driver.ExecerContext.
func (c *cancelConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue,
) (driver.Result, error) {
	e, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, errz.New("mysql: connection does not support ExecerContext")
	}
	return c.runExec(ctx, func(ctx context.Context) (driver.Result, error) {
		return e.ExecContext(ctx, query, args)
	})
}

// Query implements driver.Queryer.
func (c *cancelConn) Query(query string, args []driver.Value) (driver.Rows, error) {
	if q, ok := c.Conn.(driver.Queryer); ok {
		return q.Query(query, args)
	}
	return nil, driver.ErrSkip
}

// QueryContext implements driver.QueryerContext.
func (c *cancelConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue,
) (driver.Rows, error) {
	q, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, errz.New("mysql: connection does not support QueryerContext")
	}
	return c.runQuery(ctx, func(ctx context.Context) (driver.Rows, error) {
		return q.QueryContext(ctx, query, args)
	})
}

// Ping implements driver.Pinger.
func (c *cancelConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

// CheckNamedValue implements driver.NamedValueChecker.
func (c *cancelConn) CheckNamedValue(nv *driver.NamedValue) error {
	if nvc, ok := c.Conn.(driver.NamedValueChecker); ok {
		return nvc.CheckNamedValue(nv)
	}
	v, err := driver.DefaultParameterConverter.ConvertValue(nv.Value)
	if err != nil {
		return err
	}
	nv.Value = v
	return nil
}

// ResetSession implements driver.SessionResetter.
func (c *cancelConn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

// IsValid implements driver.Validator.
func (c *cancelConn) IsValid() bool {
	if v, ok := c.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

// cancelStmt wraps a prepared statement so its executions run through the
// connection's cancellation watcher.
type cancelStmt struct {
	conn *cancelConn
	stmt driver.Stmt
}

var (
	_ driver.Stmt              = (*cancelStmt)(nil)
	_ driver.StmtExecContext   = (*cancelStmt)(nil)
	_ driver.StmtQueryContext  = (*cancelStmt)(nil)
	_ driver.NamedValueChecker = (*cancelStmt)(nil)
	_ driver.ColumnConverter   = (*cancelStmt)(nil)
)

// Close implements driver.Stmt.
func (s *cancelStmt) Close() error { return s.stmt.Close() }

// NumInput implements driver.Stmt.
func (s *cancelStmt) NumInput() int { return s.stmt.NumInput() }

// Exec implements driver.Stmt.
func (s *cancelStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.stmt.Exec(args)
}

// Query implements driver.Stmt.
func (s *cancelStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.stmt.Query(args)
}

// ColumnConverter implements driver.ColumnConverter.
func (s *cancelStmt) ColumnConverter(idx int) driver.ValueConverter {
	if cc, ok := s.stmt.(driver.ColumnConverter); ok {
		return cc.ColumnConverter(idx)
	}
	return driver.DefaultParameterConverter
}

// CheckNamedValue implements driver.NamedValueChecker.
func (s *cancelStmt) CheckNamedValue(nv *driver.NamedValue) error {
	if nvc, ok := s.stmt.(driver.NamedValueChecker); ok {
		return nvc.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// ExecContext implements driver.StmtExecContext.
func (s *cancelStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	es, ok := s.stmt.(driver.StmtExecContext)
	if !ok {
		return nil, errz.New("mysql: statement does not support ExecContext")
	}
	return s.conn.runExec(ctx, func(ctx context.Context) (driver.Result, error) {
		return es.ExecContext(ctx, args)
	})
}

// QueryContext implements driver.StmtQueryContext.
func (s *cancelStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	qs, ok := s.stmt.(driver.StmtQueryContext)
	if !ok {
		return nil, errz.New("mysql: statement does not support QueryContext")
	}
	return s.conn.runQuery(ctx, func(ctx context.Context) (driver.Rows, error) {
		return qs.QueryContext(ctx, args)
	})
}

// cancelRows holds the cancellation watcher for a query's rows, and stops the
// watcher when the rows are closed. It preserves the optional column metadata
// interfaces of the wrapped driver.Rows.
type cancelRows struct {
	driver.Rows
	wait func() error
}

// Close implements driver.Rows.
func (r *cancelRows) Close() error {
	err := r.Rows.Close()
	_ = r.wait()
	return err
}

// ColumnTypeDatabaseTypeName implements
// driver.RowsColumnTypeDatabaseTypeName.
func (r *cancelRows) ColumnTypeDatabaseTypeName(i int) string {
	if t, ok := r.Rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return t.ColumnTypeDatabaseTypeName(i)
	}
	return ""
}

// ColumnTypeLength implements driver.RowsColumnTypeLength.
func (r *cancelRows) ColumnTypeLength(i int) (int64, bool) {
	if t, ok := r.Rows.(driver.RowsColumnTypeLength); ok {
		return t.ColumnTypeLength(i)
	}
	return 0, false
}

// ColumnTypeNullable implements driver.RowsColumnTypeNullable.
func (r *cancelRows) ColumnTypeNullable(i int) (bool, bool) {
	if t, ok := r.Rows.(driver.RowsColumnTypeNullable); ok {
		return t.ColumnTypeNullable(i)
	}
	return false, false
}

// ColumnTypePrecisionScale implements driver.RowsColumnTypePrecisionScale.
func (r *cancelRows) ColumnTypePrecisionScale(i int) (int64, int64, bool) {
	if t, ok := r.Rows.(driver.RowsColumnTypePrecisionScale); ok {
		return t.ColumnTypePrecisionScale(i)
	}
	return 0, 0, false
}

// ColumnTypeScanType implements driver.RowsColumnTypeScanType.
func (r *cancelRows) ColumnTypeScanType(i int) reflect.Type {
	if t, ok := r.Rows.(driver.RowsColumnTypeScanType); ok {
		return t.ColumnTypeScanType(i)
	}
	return nil
}

// cancelRowsNextResultSet preserves driver.RowsNextResultSet.
type cancelRowsNextResultSet struct {
	*cancelRows
	nrs driver.RowsNextResultSet
}

// HasNextResultSet implements driver.RowsNextResultSet.
func (r *cancelRowsNextResultSet) HasNextResultSet() bool { return r.nrs.HasNextResultSet() }

// NextResultSet implements driver.RowsNextResultSet.
func (r *cancelRowsNextResultSet) NextResultSet() error { return r.nrs.NextResultSet() }

// cancelRowsScanner preserves driver.RowsColumnScanner.
type cancelRowsScanner struct {
	*cancelRows
	scanner driver.RowsColumnScanner
}

// NextRow implements driver.RowsColumnScanner.
func (r *cancelRowsScanner) NextRow() error { return r.scanner.NextRow() }

// ScanColumn implements driver.RowsColumnScanner.
func (r *cancelRowsScanner) ScanColumn(ctx driver.ScanContext, i int, dest any) error {
	return r.scanner.ScanColumn(ctx, i, dest)
}

// cancelRowsScannerNextResultSet preserves both
// driver.RowsColumnScanner and driver.RowsNextResultSet.
type cancelRowsScannerNextResultSet struct {
	*cancelRowsNextResultSet
	scanner driver.RowsColumnScanner
}

// NextRow implements driver.RowsColumnScanner.
func (r *cancelRowsScannerNextResultSet) NextRow() error { return r.scanner.NextRow() }

// ScanColumn implements driver.RowsColumnScanner.
func (r *cancelRowsScannerNextResultSet) ScanColumn(ctx driver.ScanContext, i int, dest any) error {
	return r.scanner.ScanColumn(ctx, i, dest)
}

func wrapCancelRows(rows driver.Rows, wait func() error) driver.Rows {
	base := &cancelRows{Rows: rows, wait: wait}
	nrs, hasNRS := rows.(driver.RowsNextResultSet)
	scanner, hasScanner := rows.(driver.RowsColumnScanner)
	switch {
	case hasNRS && hasScanner:
		return &cancelRowsScannerNextResultSet{
			cancelRowsNextResultSet: &cancelRowsNextResultSet{cancelRows: base, nrs: nrs},
			scanner:                 scanner,
		}
	case hasNRS:
		return &cancelRowsNextResultSet{cancelRows: base, nrs: nrs}
	case hasScanner:
		return &cancelRowsScanner{cancelRows: base, scanner: scanner}
	default:
		return base
	}
}
