package env

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Skoowshot/qrix-runtime/internal/rpc"
)

// Registry tracks pending and active Environment with name and token indexes.
type Registry struct {
	nextID uint64

	pending    map[ID]*Pending
	pendingTTL time.Duration
	active     map[ID]*Environment

	nameToID  map[Name]ID
	tokenToID map[Token]ID
	idToName  map[ID]Name
	idToToken map[ID]Token

	closed bool
	mu     sync.RWMutex
}

// NewRegistry creates a Registry whose pending environments expire after pendingTTL.
func NewRegistry(pendingTTL time.Duration) *Registry {
	return &Registry{
		pending:    make(map[ID]*Pending),
		pendingTTL: pendingTTL,
		active:     make(map[ID]*Environment),

		nameToID:  make(map[Name]ID),
		tokenToID: make(map[Token]ID),
		idToName:  make(map[ID]Name),
		idToToken: make(map[ID]Token),
	}
}

// PutPending registers a pending environment with the given name, token, and metadata,
// starting an expiration timer for pendingTTL.
func (r *Registry) PutPending(name Name, token Token, metadata Metadata) (ID, <-chan *Environment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, nil, ErrClosed
	}

	if _, exists := r.nameToID[name]; exists {
		return 0, nil, fmt.Errorf("%w: %s", ErrNameAlreadyExists, name)
	}
	if _, exists := r.tokenToID[token]; exists {
		return 0, nil, ErrTokenAlreadyExists
	}

	r.nextID++
	id := ID(r.nextID)
	ps := &Pending{
		ttlTimer: time.AfterFunc(r.pendingTTL, func() {
			r.removePending(id)
		}),
		metadata: metadata,
		ready:    make(chan *Environment, 1),
	}

	r.pending[id] = ps
	r.nameToID[name] = id
	r.tokenToID[token] = id
	r.idToName[id] = name
	r.idToToken[id] = token
	return id, ps.ready, nil
}

// RemoveActive deletes the active Environment by ID.
func (r *Registry) RemoveActive(id ID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}

	e, ok := r.active[id]
	if !ok {
		return
	}

	_ = e.Close()
	delete(r.active, id)
	r.deleteIndexes(id)
}

// GetPending returns a pending environment by the given ID.
func (r *Registry) GetPending(id ID) (*Pending, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, false
	}

	p, ok := r.pending[id]
	return p, ok
}

// GetByToken returns an ID by the given Token.
func (r *Registry) GetByToken(token Token) (ID, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return 0, false
	}

	id, ok := r.tokenToID[token]
	return id, ok
}

// AttachCall retrieves pending environment by the given token, and attaches the call io channels.
func (r *Registry) AttachCall(token Token, pipe rpc.CallServicePipe) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}

	id, ok := r.tokenToID[token]
	if !ok {
		return ErrEnvironmentInvalid
	}

	env, ok := r.pending[id]
	if !ok {
		return ErrEnvironmentNotPending
	}

	if err := env.attachCall(pipe); err != nil {
		return err
	}
	r.tryCompleteConnection(id, env)
	return nil
}

// AttachStream retrieves pending environment by the given token, and attaches the stream io channels.
func (r *Registry) AttachStream(token Token, pipe rpc.StreamServicePipe) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}

	id, ok := r.tokenToID[token]
	if !ok {
		return ErrEnvironmentInvalid
	}
	env, ok := r.pending[id]
	if !ok {
		return ErrEnvironmentNotPending
	}

	if err := env.attachStream(pipe); err != nil {
		return err
	}
	r.tryCompleteConnection(id, env)
	return nil
}

// Close shuts down the registry, closing all pending and active environments and joining any errors.
func (r *Registry) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}

	var errs []error

	if err := r.closePending(); err != nil {
		errs = append(errs, err)
	}
	if err := r.closeActive(); err != nil {
		errs = append(errs, err)
	}

	r.pending = nil
	r.active = nil
	r.nameToID = nil
	r.tokenToID = nil
	r.idToName = nil
	r.idToToken = nil
	r.closed = true
	return errors.Join(errs...)
}

func (r *Registry) tryCompleteConnection(id ID, p *Pending) {
	if p.callPipe == nil || p.streamPipe == nil {
		return
	}

	p.ttlTimer.Stop()
	delete(r.pending, id)
	env := &Environment{
		Metadata:   p.metadata,
		CallPipe:   *p.callPipe,
		StreamPipe: *p.streamPipe,
	}
	r.active[id] = env
	p.ready <- env
}

func (r *Registry) removePending(id ID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}

	p, ok := r.pending[id]
	if !ok {
		return
	}

	_ = p.Close()
	delete(r.pending, id)
	r.deleteIndexes(id)
}

func (r *Registry) closePending() error {
	var errs []error

	for _, s := range r.pending {
		if err := s.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *Registry) closeActive() error {
	var errs []error

	for _, s := range r.active {
		if err := s.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *Registry) deleteIndexes(id ID) {
	if name, ok := r.idToName[id]; ok {
		delete(r.nameToID, name)
		delete(r.idToName, id)
	}
	if token, ok := r.idToToken[id]; ok {
		delete(r.tokenToID, token)
		delete(r.idToToken, id)
	}
}
