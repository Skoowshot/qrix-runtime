package env

import (
	"encoding/json"
	"errors"

	"github.com/Skoowshot/qrix-runtime/internal/rpc"
)

// ID is a unique runtime hot-path identifier of Environment.
type ID uint64

// Name is a unique cold-path name of Environment.
type Name string

// Metadata contains external Environment data.
type Metadata = json.RawMessage

// Environment represents a connected process.
type Environment struct {
	Metadata Metadata

	CallPipe   rpc.CallServicePipe
	StreamPipe rpc.StreamServicePipe
}

// Close terminates the environment and releases its resources.
func (e *Environment) Close() error {
	var errs []error
	if err := e.CallPipe.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := e.StreamPipe.Close(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
