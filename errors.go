package clickhousestats

import "errors"

// Errors that may be returned by the library's public API.
// It should be noted that certain errors that may be logged but are never returned are not included in this list.
var (
	ErrShutdown       = errors.New("shutting down")
	ErrBusy           = errors.New("channel is busy")
	ErrNotStruct      = errors.New("unsupported type - not a struct or struct pointer")
	ErrNoTable        = errors.New("table name isn't specified for type")
	ErrEmptyStruct    = errors.New("struct doesn't have any exported field")
	ErrColumnConflict = errors.New("conflicting column names")
	ErrMissingField   = errors.New("struct field is missing from the table")
	ErrNonNullable    = errors.New("struct field is a pointer, but the corresponding table column isn't Nullable")
	ErrTimePrecision  = errors.New("unsupported DateTime64 precision (use 3, 6, or 9")
)
