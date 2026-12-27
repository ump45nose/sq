package mysql_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/neilotoole/sq/libsq/core/stringz"
	"github.com/neilotoole/sq/libsq/core/tablefq"
	"github.com/neilotoole/sq/testh"
	"github.com/neilotoole/sq/testh/tu"
)

// TestCancelStopsStatement checks issue #2375: a canceled INSERT must not keep
// running on the server and apply its changes after sq reports the
// cancellation.
func TestCancelStopsStatement(t *testing.T) {
	tu.SkipShort(t, true)
	t.Parallel()

	for _, handle := range handles() {
		t.Run(handle, func(t *testing.T) {
			t.Parallel()

			th, src, _, _, db := testh.NewWith(t, handle)
			tbl := stringz.UniqTableName(t.Name())
			_, err := db.ExecContext(th.Context, "CREATE TABLE `"+tbl+"` (a INT)")
			require.NoError(t, err)
			t.Cleanup(func() { th.DropTable(src, tablefq.From(tbl)) })

			ctx, cancel := context.WithTimeout(th.Context, 500*time.Millisecond)
			defer cancel()
			_, err = db.ExecContext(ctx, "INSERT INTO `"+tbl+"` SELECT SLEEP(2)")
			require.Error(t, err)

			// Wait past the point when SLEEP(2) would have finished if the
			// server had carried on with the statement.
			time.Sleep(3 * time.Second)

			var count int
			require.NoError(t, db.QueryRowContext(th.Context, "SELECT COUNT(*) FROM `"+tbl+"`").Scan(&count))
			require.Zero(t, count)
		})
	}
}
