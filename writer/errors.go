package writer

import "errors"

// Sentinel errors for Start.
var (
	// ErrConfig is returned when a field of Config is missing or wrong. Nothing was
	// sent to the database.
	ErrConfig = errors.New("wrong configuration of the writer")

	// ErrNoCell is returned when the database has no fence for the cell. It is
	// empty, or it holds another cell. Nothing was written.
	ErrNoCell = errors.New("the database doesn't hold this cell")

	// ErrReplication is returned when session_replication_role isn't origin. Foreign
	// keys may be off then. Nothing was written. It also stops a writer that meets it
	// on a later connection. If that one was for finding out what became of a commit,
	// the batch may be stored.
	ErrReplication = errors.New("session_replication_role isn't origin")

	// ErrHistory is returned when the last entry doesn't have the number of the
	// counter seq. Nothing was written. It also stops a writer that finds the cell in a
	// state that isn't its own, after a commit returned an error. Then the batch may be
	// stored.
	ErrHistory = errors.New("the cell isn't as its writer left it")
)

// Sentinel errors for Submit. The key can be used again after each of them.
var (
	// ErrRequest is returned for a request that breaks a limit. It will never be
	// accepted as it is. Nothing was stored.
	ErrRequest = errors.New("wrong request")

	// ErrNotHere is returned when the payer's account is in a bucket that the cell
	// doesn't hold. Nothing was stored.
	ErrNotHere = errors.New("the payer's account isn't in this cell")

	// ErrUnavailable is returned when the writer has no answer. The outcome may be
	// unknown, so the caller tries again with the same key.
	ErrUnavailable = errors.New("no answer, try again with the same key")
)

// Sentinel errors for the reason that a writer stopped, as Err returns it. The
// next Start reads the tables again.
var (
	// ErrFenced means that a newer writer or an upgrade of the schema has raised the
	// epoch, or that the fence is gone. Nothing of the last batch was stored, unless its
	// commit returned an error. Then the batch may be stored.
	ErrFenced = errors.New("a newer epoch exists")

	// ErrRefused means that the database refused a batch, or that a row wasn't as
	// the writer knew it. Nothing of the last batch was stored.
	ErrRefused = errors.New("the database refused a batch")

	// ErrFailing means that three batches in a row had a timeout, a full disk, a lost
	// connection or a commit that didn't happen. Nothing of them was stored.
	ErrFailing = errors.New("three batches in a row failed")

	// ErrCommit means that a commit returned an error, and that the writer didn't find
	// out what became of it. The batch may be stored.
	ErrCommit = errors.New("the outcome of a commit is unknown")
)
