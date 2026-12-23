package sessguard

import (
	"context"
	"database/sql"
	"time"
)

// TreeLease leases the writer of one tree database; call release once done.
type TreeLease func(context.Context) (writer *sql.DB, release func(), err error)

// Holds reports whether writer is the leased database's. A caller using writer
// already holds its lease, so this one does not wait.
func (l TreeLease) Holds(writer *sql.DB) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	leased, release, err := l(ctx)
	if err != nil {
		return false
	}
	defer release()
	return leased == writer
}
