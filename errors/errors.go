// Package errors defines the error variables that may be returned
// during vmbolt operations.
package errors

import "errors"

// These errors can be returned when opening or calling methods on a DB.
var (
	// ErrDatabaseNotOpen is returned when a DB instance is accessed before it
	// is opened or after it is closed.
	ErrDatabaseNotOpen = errors.New("database not open")

	// ErrVersionMismatch is retained for API compatibility.
	ErrVersionMismatch = errors.New("version mismatch")

	// ErrChecksum is returned when a snapshot checksum mismatch occurs.
	ErrChecksum = errors.New("checksum error")

	// ErrTimeout is retained for API compatibility.
	ErrTimeout = errors.New("timeout")

	// ErrSnapshotCorrupt is returned when a BMSP snapshot is malformed,
	// truncated, has trailing data, or fails its checksum.
	ErrSnapshotCorrupt = errors.New("snapshot corrupt")

	// ErrSnapshotMetaMismatch is returned when snapshot metadata does not match
	// the metadata expected by the caller.
	ErrSnapshotMetaMismatch = errors.New("snapshot metadata mismatch")

	// ErrSnapshotTooLarge is returned before a snapshot read or allocation would
	// exceed the configured or format-defined limit.
	ErrSnapshotTooLarge = errors.New("snapshot too large")

	// ErrSnapshotTargetNotEmpty is returned when restore is attempted on a
	// database that already contains buckets.
	ErrSnapshotTargetNotEmpty = errors.New("snapshot restore target is not empty")
)

// These errors can occur when beginning or committing a Tx.
var (
	// ErrTxNotWritable is returned when performing a write operation on a
	// read-only transaction.
	ErrTxNotWritable = errors.New("tx not writable")

	// ErrTxClosed is returned when committing or rolling back a transaction
	// that has already been committed or rolled back.
	ErrTxClosed = errors.New("tx closed")

	// ErrDatabaseReadOnly is returned when a mutating transaction is started on a
	// read-only database.
	ErrDatabaseReadOnly = errors.New("database is in read-only mode")
)

// These errors can occur when putting or deleting a value or a bucket.
var (
	// ErrBucketNotFound is returned when trying to access a bucket that has
	// not been created yet.
	ErrBucketNotFound = errors.New("bucket not found")

	// ErrBucketExists is returned when creating a bucket that already exists.
	ErrBucketExists = errors.New("bucket already exists")

	// ErrBucketNameRequired is returned when creating a bucket with a blank name.
	ErrBucketNameRequired = errors.New("bucket name required")

	// ErrKeyRequired is returned when inserting a zero-length key.
	ErrKeyRequired = errors.New("key required")

	// ErrKeyTooLarge is returned when inserting a key that is larger than MaxKeySize.
	ErrKeyTooLarge = errors.New("key too large")

	// ErrValueTooLarge is returned when inserting a value that is larger than MaxValueSize.
	ErrValueTooLarge = errors.New("value too large")

	// ErrMaxSizeReached is retained for API compatibility.
	ErrMaxSizeReached = errors.New("database reached maximum size")

	// ErrIncompatibleValue is returned when trying to create or delete a bucket
	// on an existing non-bucket key or when trying to create or delete a
	// non-bucket key on an existing bucket key.
	ErrIncompatibleValue = errors.New("incompatible value")
)
