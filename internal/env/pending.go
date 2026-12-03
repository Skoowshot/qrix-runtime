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

	ready chan *Environment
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
	if p.ready != nil {
		close(p.ready)
		p.ready = nil
	}
	return errors.Join(errs...)
}

func (p *Pending) attachCall(pipe rpc.CallServicePipe) error {
	if p.callPipe != nil {
		return ErrPipeAlreadyAttached
	}
	p.callPipe = &pipe
	return nil
}

func (p *Pending) attachStream(pipe rpc.StreamServicePipe) error {
	if p.streamPipe != nil {
		return ErrPipeAlreadyAttached
	}
	p.streamPipe = &pipe
	return nil
}
