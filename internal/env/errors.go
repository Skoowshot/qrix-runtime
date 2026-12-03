package env

import "errors"

var (
	ErrNameAlreadyExists  = errors.New("name already exists")
	ErrTokenAlreadyExists = errors.New("token already exists")
	ErrClosed             = errors.New("closed")

	ErrEnvironmentInvalid    = errors.New("invalid environment")
	ErrEnvironmentNotPending = errors.New("environment not pending")

	ErrPipeAlreadyAttached = errors.New("pipe already attached")
)
