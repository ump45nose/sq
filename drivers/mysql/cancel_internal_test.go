package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/neilotoole/sq/libsq/core/errz"
	sqdriver "github.com/neilotoole/sq/libsq/driver"
)

func TestCancelConnector_ExecKillsQueryAndWaits(t *testing.T) {
	conn := newCancelTestConn(42)
	conn.blockExec = true

	killStarted := make(chan int64, 1)
	allowKill := make(chan struct{})
	db, cc := openCancelTestDB(t, conn)
	cc.killQuery = func(context.Context, int64) error {
		killStarted <- 42
		<-allowKill
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(ctx, "INSERT INTO t SELECT SLEEP(5)")
		errCh <- err
	}()

	<-conn.execStarted
	cancel()

	require.Equal(t, int64(42), <-killStarted)
	select {
	case err := <-errCh:
		t.Fatalf("ExecContext returned before KILL QUERY finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(allowKill)
	require.ErrorIs(t, <-errCh, context.Canceled)
	require.Equal(t, 1, conn.idQueryCount())
}

func TestCancelConnector_ExecKillFailureIsReported(t *testing.T) {
	conn := newCancelTestConn(42)
	conn.blockExec = true

	db, cc := openCancelTestDB(t, conn)
	cc.killQuery = func(context.Context, int64) error {
		return errz.New("access denied")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := db.ExecContext(ctx, "INSERT INTO t SELECT SLEEP(5)")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	stopErr, ok := errors.AsType[*sqdriver.ExecStopError](err)
	require.True(t, ok, "want *driver.ExecStopError, got: %T", err)
	require.Contains(t, stopErr.StopErr.Error(), "access denied")
	require.Contains(t, stopErr.HumanError(), "database stopped the statement")
	require.Contains(t, stopErr.HumanError(), "access denied")
}

func TestCancelConnector_NormalExecDoesNotKillAndCachesID(t *testing.T) {
	conn := newCancelTestConn(7)

	var mu sync.Mutex
	var kills []int64
	db, cc := openCancelTestDB(t, conn)
	cc.killQuery = func(_ context.Context, id int64) error {
		mu.Lock()
		defer mu.Unlock()
		kills = append(kills, id)
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	for range 2 {
		_, err := db.ExecContext(ctx, "UPDATE t SET a = 1")
		require.NoError(t, err)
	}
	cancel()
	time.Sleep(20 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, kills)
	require.Equal(t, 1, conn.idQueryCount(), "CONNECTION_ID() should be read once per connection")
}

func TestCancelConnector_QueryKillsWhileReadingRows(t *testing.T) {
	conn := newCancelTestConn(99)
	conn.blockRows = true

	killStarted := make(chan int64, 1)
	allowKill := make(chan struct{})
	db, cc := openCancelTestDB(t, conn)
	cc.killQuery = func(context.Context, int64) error {
		killStarted <- 99
		<-allowKill
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rows, err := db.QueryContext(ctx, "SELECT SLEEP(5)")
	require.NoError(t, err)

	nextDone := make(chan error, 1)
	go func() {
		for rows.Next() {
		}
		nextDone <- rows.Err()
	}()

	<-conn.rowsStarted
	cancel()
	require.Equal(t, int64(99), <-killStarted)

	select {
	case err = <-nextDone:
		t.Fatalf("rows.Next returned before KILL QUERY finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(allowKill)
	require.ErrorIs(t, <-nextDone, context.Canceled)
	require.NoError(t, rows.Close())
}

func TestCancelConnector_PreparedExecKillsQuery(t *testing.T) {
	conn := newCancelTestConn(55)
	conn.blockStmt = true

	killStarted := make(chan int64, 1)
	allowKill := make(chan struct{})
	db, cc := openCancelTestDB(t, conn)
	cc.killQuery = func(context.Context, int64) error {
		killStarted <- 55
		<-allowKill
		return nil
	}

	stmt, err := db.PrepareContext(context.Background(), "INSERT INTO t SELECT SLEEP(5)")
	require.NoError(t, err)
	defer func() { require.NoError(t, stmt.Close()) }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		_, err := stmt.ExecContext(ctx)
		errCh <- err
	}()

	<-conn.stmtStarted
	cancel()

	require.Equal(t, int64(55), <-killStarted)
	close(allowKill)
	require.ErrorIs(t, <-errCh, context.Canceled)
}

func TestCancelConnector_KillQuerySQL(t *testing.T) {
	baseConn := &killCaptureConn{}
	cc := newCancelConnector(&killCaptureConnector{conn: baseConn}, nil)
	require.NoError(t, cc.killQueryOnNewConn(context.Background(), 1234))

	baseConn.mu.Lock()
	defer baseConn.mu.Unlock()
	require.Equal(t, "KILL QUERY 1234", baseConn.query)
	require.True(t, baseConn.closed)
}

func openCancelTestDB(t *testing.T, conn *cancelTestConn) (*sql.DB, *cancelConnector) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cc := newCancelConnector(&cancelTestConnector{conn: conn}, log)
	db := sql.OpenDB(cc)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
	})
	return db, cc
}

type cancelTestConnector struct {
	conn *cancelTestConn
}

func (c *cancelTestConnector) Connect(context.Context) (driver.Conn, error) { return c.conn, nil }
func (c *cancelTestConnector) Driver() driver.Driver                        { return nil }

type cancelTestConn struct {
	id int64

	blockExec bool
	blockRows bool
	blockStmt bool

	execStarted chan struct{}
	stmtStarted chan struct{}
	rowsStarted chan struct{}

	mu        sync.Mutex
	idQueries int
	closed    bool
}

func newCancelTestConn(id int64) *cancelTestConn {
	return &cancelTestConn{
		id:          id,
		execStarted: make(chan struct{}, 1),
		stmtStarted: make(chan struct{}, 1),
		rowsStarted: make(chan struct{}, 1),
	}
}

func (c *cancelTestConn) signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (c *cancelTestConn) idQueryCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.idQueries
}

func (c *cancelTestConn) Prepare(string) (driver.Stmt, error) {
	return &cancelTestStmt{conn: c}, nil
}

func (c *cancelTestConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return &cancelTestStmt{conn: c}, nil
}

func (c *cancelTestConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func (c *cancelTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not implemented")
}

func (c *cancelTestConn) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	c.signal(c.execStarted)
	if c.blockExec {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return driver.RowsAffected(1), nil
}

func (c *cancelTestConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if query == "SELECT CONNECTION_ID()" {
		c.mu.Lock()
		c.idQueries++
		c.mu.Unlock()
		return &cancelTestRows{value: c.id}, nil
	}
	if c.blockRows {
		return &cancelTestBlockingRows{ctx: ctx, started: c.rowsStarted}, nil
	}
	return &cancelTestRows{value: int64(1)}, nil
}

type cancelTestStmt struct {
	conn *cancelTestConn
}

func (s *cancelTestStmt) Close() error  { return nil }
func (s *cancelTestStmt) NumInput() int { return -1 }

func (s *cancelTestStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("not implemented")
}

func (s *cancelTestStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("not implemented")
}

func (s *cancelTestStmt) ExecContext(ctx context.Context, _ []driver.NamedValue) (driver.Result, error) {
	s.conn.signal(s.conn.stmtStarted)
	if s.conn.blockStmt {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return driver.RowsAffected(1), nil
}

func (s *cancelTestStmt) QueryContext(context.Context, []driver.NamedValue) (driver.Rows, error) {
	return &cancelTestRows{value: int64(1)}, nil
}

type cancelTestRows struct {
	value driver.Value
	read  bool
}

func (r *cancelTestRows) Columns() []string { return []string{"v"} }
func (r *cancelTestRows) Close() error      { return nil }

func (r *cancelTestRows) Next(dest []driver.Value) error {
	if r.read {
		return io.EOF
	}
	r.read = true
	dest[0] = r.value
	return nil
}

type cancelTestBlockingRows struct {
	ctx     context.Context
	started chan struct{}
}

func (r *cancelTestBlockingRows) Columns() []string { return []string{"v"} }
func (r *cancelTestBlockingRows) Close() error      { return nil }

func (r *cancelTestBlockingRows) Next([]driver.Value) error {
	select {
	case r.started <- struct{}{}:
	default:
	}
	<-r.ctx.Done()
	return r.ctx.Err()
}

type killCaptureConnector struct {
	conn *killCaptureConn
}

func (c *killCaptureConnector) Connect(context.Context) (driver.Conn, error) {
	return c.conn, nil
}
func (c *killCaptureConnector) Driver() driver.Driver { return nil }

type killCaptureConn struct {
	mu     sync.Mutex
	query  string
	closed bool
}

func (c *killCaptureConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}

func (c *killCaptureConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func (c *killCaptureConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not implemented")
}

func (c *killCaptureConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue,
) (driver.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.query = query
	return driver.RowsAffected(0), nil
}
