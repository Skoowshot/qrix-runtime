package env

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Skoowshot/qrix-runtime/internal/rpc"
)

// SessionToken authenticates an Environment session.
type SessionToken string

// GenerateSessionToken returns a cryptographically secure random SessionToken.
func GenerateSessionToken() SessionToken {
	var b [32]byte
	_, _ = rand.Read(b[:])
	return SessionToken(base64.RawURLEncoding.EncodeToString(b[:]))
}

// Session represents an active Environment session.
type Session struct {
	metadata Metadata

	callPipe   rpc.CallServicePipe
	streamPipe rpc.StreamServicePipe
}

// Close terminates the session and releases its resources.
func (s *Session) Close() error {
	var errs []error
	if err := s.callPipe.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := s.streamPipe.Close(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// PendingSession holds state for an environment session awaiting call and stream channel attachment.
type PendingSession struct {
	ttlTimer *time.Timer
	metadata Metadata

	callPipe   *rpc.CallServicePipe
	streamPipe *rpc.StreamServicePipe
}

// AttachCall binds the incoming and outgoing call frame channels to the pending session.
func (s *PendingSession) AttachCall(pipe rpc.CallServicePipe) error {
	if s.callPipe != nil {
		return ErrPipeAlreadyAttached
	}
	s.callPipe = &pipe
	return nil
}

// AttachStream binds the incoming and outgoing stream frame channels to the pending session.
func (s *PendingSession) AttachStream(pipe rpc.StreamServicePipe) error {
	if s.streamPipe != nil {
		return ErrPipeAlreadyAttached
	}
	s.streamPipe = &pipe
	return nil
}

// Close stops the expiration timer and releases resources held by the pending session.
func (s *PendingSession) Close() error {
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

// SessionRegistry tracks pending and active Environment sessions with name and token indexes.
type SessionRegistry struct {
	nextID uint64

	pending    map[ID]*PendingSession
	pendingTTL time.Duration
	active     map[ID]*Session

	nameToID  map[Name]ID
	tokenToID map[SessionToken]ID
	idToName  map[ID]Name
	idToToken map[ID]SessionToken

	closed bool
	mu     sync.RWMutex
}

// NewSessionRegistry creates a SessionRegistry whose pending sessions expire after pendingTTL.
func NewSessionRegistry(pendingTTL time.Duration) *SessionRegistry {
	return &SessionRegistry{
		pending:    make(map[ID]*PendingSession),
		pendingTTL: pendingTTL,
		active:     make(map[ID]*Session),

		nameToID:  make(map[Name]ID),
		tokenToID: make(map[SessionToken]ID),
		idToName:  make(map[ID]Name),
		idToToken: make(map[ID]SessionToken),
	}
}

// PutPending registers a pending session with the given name, token, and metadata,
// starting an expiration timer for pendingTTL.
func (r *SessionRegistry) PutPending(name Name, token SessionToken, metadata Metadata) (ID, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, ErrClosed
	}

	if _, exists := r.nameToID[name]; exists {
		return 0, fmt.Errorf("%w: %s", ErrNameAlreadyExists, name)
	}
	if _, exists := r.tokenToID[token]; exists {
		return 0, ErrTokenAlreadyExists
	}

	r.nextID++
	id := ID(r.nextID)
	ps := &PendingSession{
		ttlTimer: time.AfterFunc(r.pendingTTL, func() {
			r.cleanPending(id)
		}),
		metadata: metadata,
	}

	r.pending[id] = ps
	r.nameToID[name] = id
	r.tokenToID[token] = id
	r.idToName[id] = name
	r.idToToken[id] = token
	return id, nil
}

// GetPending returns a pending session by the given ID.
func (r *SessionRegistry) GetPending(id ID) (*PendingSession, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, false
	}

	p, ok := r.pending[id]
	return p, ok
}

// GetByToken returns an ID by the given SessionToken.
func (r *SessionRegistry) GetByToken(token SessionToken) (ID, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return 0, false
	}

	id, ok := r.tokenToID[token]
	return id, ok
}

// AttachCall retrieves pending session by the given token, and attaches the call io channels.
func (r *SessionRegistry) AttachCall(token SessionToken, pipe rpc.CallServicePipe) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}

	id, ok := r.tokenToID[token]
	if !ok {
		return ErrSessionInvalid
	}

	sess, ok := r.pending[id]
	if !ok {
		return ErrSessionNotPending
	}

	if err := sess.AttachCall(pipe); err != nil {
		return err
	}
	r.tryCompleteConnection(id, sess)
	return nil
}

// AttachStream retrieves pending session by the given token, and attaches the stream io channels.
func (r *SessionRegistry) AttachStream(token SessionToken, pipe rpc.StreamServicePipe) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}

	id, ok := r.tokenToID[token]
	if !ok {
		return ErrSessionInvalid
	}
	sess, ok := r.pending[id]
	if !ok {
		return ErrSessionNotPending
	}

	if err := sess.AttachStream(pipe); err != nil {
		return err
	}
	r.tryCompleteConnection(id, sess)
	return nil
}

// Close shuts down the registry, closing all pending and active sessions and joining any errors.
func (r *SessionRegistry) Close() error {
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

func (r *SessionRegistry) tryCompleteConnection(id ID, p *PendingSession) {
	if p.callPipe == nil || p.streamPipe == nil {
		return
	}

	p.ttlTimer.Stop()
	delete(r.pending, id)
	sess := &Session{
		metadata:   p.metadata,
		callPipe:   *p.callPipe,
		streamPipe: *p.streamPipe,
	}
	r.active[id] = sess
}

func (r *SessionRegistry) cleanPending(id ID) {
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

func (r *SessionRegistry) closePending() error {
	var errs []error

	for _, s := range r.pending {
		if err := s.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *SessionRegistry) closeActive() error {
	var errs []error

	for _, s := range r.active {
		if err := s.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *SessionRegistry) deleteIndexes(id ID) {
	if name, ok := r.idToName[id]; ok {
		delete(r.nameToID, name)
		delete(r.idToName, id)
	}
	if token, ok := r.idToToken[id]; ok {
		delete(r.tokenToID, token)
		delete(r.idToToken, id)
	}
}
