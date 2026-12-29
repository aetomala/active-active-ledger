package schema

import "errors"

// Sentinel errors for Apply.
var (
	// ErrServer is returned when the PostgreSQL version, the encoding, the
	// locale or one of the two roles isn't what the ledger needs. Nothing was
	// written.
	ErrServer = errors.New("this PostgreSQL can't hold a cell")

	// ErrChanged is returned when a file was applied and has another name or
	// other bytes now. Nothing was written.
	ErrChanged = errors.New("an applied schema file has changed")

	// ErrUnknownVersion is returned when the database has a version that isn't
	// among the files — a newer program was here — or a gap in its versions.
	// Nothing was written.
	ErrUnknownVersion = errors.New("the database has an unknown schema version")

	// ErrFiles is returned when the files themselves are wrong. After a wrong
	// name or a gap in the numbers nothing was written. After a file that
	// commits, everything up to that commit is in the database, and a person has
	// to repair it.
	ErrFiles = errors.New("the schema files are wrong")
)
