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
func (p *Pending) AttachCall(pipe rpc.CallServicePipe) error {
	if p.callPipe != nil {
		return ErrPipeAlreadyAttached
	}
	p.callPipe = &pipe
	return nil
}

// AttachStream binds the incoming and outgoing stream frame channels to the pending environment.
func (p *Pending) AttachStream(pipe rpc.StreamServicePipe) error {
	if p.streamPipe != nil {
		return ErrPipeAlreadyAttached
	}
	p.streamPipe = &pipe
	return nil
}

// Close stops the expiration timer and releases resources held by the pending environment.
func (p *Pending) Close() error {
	var errs []error
	if p.ttlTimer != nil {
		p.ttlTimer.Stop()
	}
	if p.callPipe != nil {
		if err := p.callPipe.Close(); err != nil {
			errs = append(errs, err)
		}
		p.callPipe = nil
	}
	if p.streamPipe != nil {
		if err := p.streamPipe.Close(); err != nil {
			errs = append(errs, err)
		}
		p.streamPipe = nil
	}
	return errors.Join(errs...)
}
