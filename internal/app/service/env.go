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
func (e *Environment) Connect(ctx context.Context, wsID workspace.ID, name env.Name, metadata env.Metadata) (env.Token, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	ws, ok := e.wsRepo.Get(wsID)
	if !ok {
		return "", fmt.Errorf("%w: %d", workspace.ErrNotFound, wsID)
	}

	token := env.GenerateToken()
	id, ready, err := ws.Environments.PutPending(name, token, metadata)
	if err != nil {
		return "", err
	}
	//todo move to another method maybe?
	go func() {
		e, ok := <-ready
		if !ok {
			return
		}
		defer ws.Environments.RemoveActive(id)
		_ = e
	}()

	return token, nil
}

// OpenCall creates a bidirectional call frame pipe and attaches it to the pending session identified by token.
func (e *Environment) OpenCall(ctx context.Context, wsID workspace.ID, token env.Token) (rpc.CallHandlerPipe, error) {
	if err := ctx.Err(); err != nil {
		return rpc.CallHandlerPipe{}, err
	}

	ws, ok := e.wsRepo.Get(wsID)
	if !ok {
		return rpc.CallHandlerPipe{}, fmt.Errorf("%w: %d", workspace.ErrNotFound, wsID)
	}

	in := make(chan rpc.CallFrame)
	out := make(chan rpc.CallFrame)
	servicePipe := rpc.CallServicePipe{
		In:  in,
		Out: out,
	}
	if err := ws.Environments.AttachCall(token, servicePipe); err != nil {
		return rpc.CallHandlerPipe{}, err
	}
	handlerPipe := rpc.CallHandlerPipe{
		In:  in,
		Out: out,
	}
	return handlerPipe, nil
}

// OpenStream creates a bidirectional stream frame pipe and attaches it to the pending session identified by token.
func (e *Environment) OpenStream(ctx context.Context, wsID workspace.ID, token env.Token) (rpc.StreamHandlerPipe, error) {
	if err := ctx.Err(); err != nil {
		return rpc.StreamHandlerPipe{}, err
	}

	ws, ok := e.wsRepo.Get(wsID)
	if !ok {
		return rpc.StreamHandlerPipe{}, fmt.Errorf("%w: %d", workspace.ErrNotFound, wsID)
	}

	in := make(chan rpc.StreamFrame)
	out := make(chan rpc.StreamFrame)
	servicePipe := rpc.StreamServicePipe{
		In:  in,
		Out: out,
	}
	if err := ws.Environments.AttachStream(token, servicePipe); err != nil {
		return rpc.StreamHandlerPipe{}, err
	}
	handlerPipe := rpc.StreamHandlerPipe{
		In:  in,
		Out: out,
	}
	return handlerPipe, nil
}
