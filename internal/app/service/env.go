package service

import (
	"context"
	"fmt"

	"github.com/Skoowshot/qrix-runtime/internal/env"
	"github.com/Skoowshot/qrix-runtime/internal/rpc"
	"github.com/Skoowshot/qrix-runtime/internal/workspace"
)

// Environment manages environment session handshakes and RPC channel attachment within workspaces.
type Environment struct {
	wsRepo *workspace.Registry
}

// NewEnvironment creates a new Environment service backed by the given workspace registry.
func NewEnvironment(workspaceRepo *workspace.Registry) *Environment {
	return &Environment{
		wsRepo: workspaceRepo,
	}
}

// Connect registers a pending environment session in the specified workspace and returns its session token.
func (e *Environment) Connect(ctx context.Context, wsID workspace.ID, name env.Name, metadata env.Metadata) (env.SessionToken, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	ws, ok := e.wsRepo.Get(wsID)
	if !ok {
		return "", fmt.Errorf("%w: %d", workspace.ErrNotFound, wsID)
	}

	token := env.GenerateSessionToken()
	if _, err := ws.Sessions.PutPending(name, token, metadata); err != nil {
		return "", err
	}

	return token, nil
}

// OpenCall creates a bidirectional call frame pipe and attaches it to the pending session identified by token.
func (e *Environment) OpenCall(ctx context.Context, wsID workspace.ID, token env.SessionToken) (rpc.CallPipe, error) {
	if err := ctx.Err(); err != nil {
		return rpc.CallPipe{}, err
	}

	ws, ok := e.wsRepo.Get(wsID)
	if !ok {
		return rpc.CallPipe{}, fmt.Errorf("%w: %d", workspace.ErrNotFound, wsID)
	}

	in := make(chan rpc.CallFrame)
	out := make(chan rpc.CallFrame)
	if err := ws.Sessions.AttachCall(token, in, out); err != nil {
		return rpc.CallPipe{}, err
	}
	pipe := rpc.CallPipe{
		In:  in,
		Out: out,
	}
	return pipe, nil
}

// OpenStream creates a bidirectional stream frame pipe and attaches it to the pending session identified by token.
func (e *Environment) OpenStream(ctx context.Context, wsID workspace.ID, token env.SessionToken) (rpc.StreamPipe, error) {
	if err := ctx.Err(); err != nil {
		return rpc.StreamPipe{}, err
	}

	ws, ok := e.wsRepo.Get(wsID)
	if !ok {
		return rpc.StreamPipe{}, fmt.Errorf("%w: %d", workspace.ErrNotFound, wsID)
	}

	in := make(chan rpc.StreamFrame)
	out := make(chan rpc.StreamFrame)
	if err := ws.Sessions.AttachStream(token, in, out); err != nil {
		return rpc.StreamPipe{}, err
	}
	pipe := rpc.StreamPipe{
		In:  in,
		Out: out,
	}
	return pipe, nil
}
