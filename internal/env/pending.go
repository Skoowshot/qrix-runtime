package env

import (
	"errors"
	"time"

	"github.com/Skoowshot/qrix-runtime/internal/rpc"
)

// Pending holds state for an environment awaiting call and stream channel attachment.
type Pending struct {
	ttlTimer *time.Timer
	metadata Metadata

	callPipe   *rpc.CallServicePipe
	streamPipe *rpc.StreamServicePipe
}

// AttachCall binds the incoming and outgoing call frame channels to the pending environment.
func (s *Pending) AttachCall(pipe rpc.CallServicePipe) error {
	if s.callPipe != nil {
		return ErrPipeAlreadyAttached
	}
	s.callPipe = &pipe
	return nil
}

// AttachStream binds the incoming and outgoing stream frame channels to the pending environment.
func (s *Pending) AttachStream(pipe rpc.StreamServicePipe) error {
	if s.streamPipe != nil {
		return ErrPipeAlreadyAttached
	}
	s.streamPipe = &pipe
	return nil
}

// Close stops the expiration timer and releases resources held by the pending environment.
func (s *Pending) Close() error {
	var errs []error
	if s.ttlTimer != nil {
		s.ttlTimer.Stop()
	}
	if s.callPipe != nil {
		if err := s.callPipe.Close(); err != nil {
			errs = append(errs, err)
		}
		s.callPipe = nil
	}
	if s.streamPipe != nil {
		if err := s.streamPipe.Close(); err != nil {
			errs = append(errs, err)
		}
		s.streamPipe = nil
	}
	return errors.Join(errs...)
}
