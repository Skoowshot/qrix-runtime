package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Skoowshot/qrix-runtime/internal/env"
	"github.com/Skoowshot/qrix-runtime/internal/workspace"
)

func TestEnvironment_Connect(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(t *testing.T, svc *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.Name, env.Metadata)
		expectedErr error
		verify      func(t *testing.T, wsRepo *workspace.Registry, wsID workspace.ID, token env.SessionToken)
	}{
		{
			name: "connected successfully",
			setup: func(t *testing.T, _ *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.Name, env.Metadata) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				return context.Background(), wsID, "env-1", env.Metadata("{}")
			},
			expectedErr: nil,
			verify: func(t *testing.T, wsRepo *workspace.Registry, wsID workspace.ID, token env.SessionToken) {
				t.Helper()
				if token == "" {
					t.Fatal("token is empty, want non-empty")
				}
				ws, ok := wsRepo.Get(wsID)
				if !ok {
					t.Fatalf("workspace %d not found", wsID)
				}
				id, ok := ws.Sessions.GetByToken(token)
				if !ok {
					t.Fatalf("session token not found in registry")
				}
				if _, ok := ws.Sessions.GetPending(id); !ok {
					t.Fatalf("pending session %d not found in registry", id)
				}
			},
		},
		{
			name: "duplicate environment name returns error",
			setup: func(t *testing.T, svc *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.Name, env.Metadata) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				if _, err := svc.Connect(context.Background(), wsID, "env-1", env.Metadata("{}")); err != nil {
					t.Fatalf("failed to connect initial env: %v", err)
				}
				return context.Background(), wsID, "env-1", env.Metadata("{}")
			},
			expectedErr: env.ErrNameAlreadyExists,
		},
		{
			name: "missing workspace returns error",
			setup: func(_ *testing.T, _ *Environment, _ *workspace.Registry) (context.Context, workspace.ID, env.Name, env.Metadata) {
				return context.Background(), 999, "env-1", env.Metadata("{}")
			},
			expectedErr: workspace.ErrNotFound,
		},
		{
			name: "canceled context returns error",
			setup: func(t *testing.T, _ *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.Name, env.Metadata) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				return canceledContext(), wsID, "env-1", env.Metadata("{}")
			},
			expectedErr: context.Canceled,
		},
		{
			name: "closed session registry returns error",
			setup: func(t *testing.T, _ *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.Name, env.Metadata) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				ws, _ := wsRepo.Get(wsID)
				if err := ws.Sessions.Close(); err != nil {
					t.Fatalf("failed to close sessions: %v", err)
				}
				return context.Background(), wsID, "env-1", env.Metadata("{}")
			},
			expectedErr: env.ErrClosed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wsRepo := workspace.NewRegistry()
			svc := NewEnvironment(wsRepo)
			ctx, wsID, envName, metadata := tt.setup(t, svc, wsRepo)

			token, err := svc.Connect(ctx, wsID, envName, metadata)
			if !errors.Is(err, tt.expectedErr) {
				t.Errorf("error = %v, want %v", err, tt.expectedErr)
			}
			if tt.verify != nil {
				tt.verify(t, wsRepo, wsID, token)
			}
		})
	}
}

func TestEnvironment_OpenCall(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(t *testing.T, svc *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.SessionToken)
		expectedErr error
	}{
		{
			name: "attached call pipe successfully",
			setup: func(t *testing.T, svc *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.SessionToken) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				token, err := svc.Connect(context.Background(), wsID, "env-1", env.Metadata("{}"))
				if err != nil {
					t.Fatalf("failed to connect: %v", err)
				}
				return context.Background(), wsID, token
			},
			expectedErr: nil,
		},
		{
			name: "invalid token returns error",
			setup: func(t *testing.T, _ *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.SessionToken) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				return context.Background(), wsID, "invalid-token"
			},
			expectedErr: env.ErrSessionInvalid,
		},
		{
			name: "missing workspace returns error",
			setup: func(_ *testing.T, _ *Environment, _ *workspace.Registry) (context.Context, workspace.ID, env.SessionToken) {
				return context.Background(), 999, "some-token"
			},
			expectedErr: workspace.ErrNotFound,
		},
		{
			name: "canceled context returns error",
			setup: func(t *testing.T, _ *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.SessionToken) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				return canceledContext(), wsID, "some-token"
			},
			expectedErr: context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wsRepo := workspace.NewRegistry()
			svc := NewEnvironment(wsRepo)
			ctx, wsID, token := tt.setup(t, svc, wsRepo)

			pipe, err := svc.OpenCall(ctx, wsID, token)
			if !errors.Is(err, tt.expectedErr) {
				t.Errorf("error = %v, want %v", err, tt.expectedErr)
			}
			if tt.expectedErr == nil {
				if pipe.In == nil || pipe.Out == nil {
					t.Errorf("pipe channels = (%v, %v), want both non-nil", pipe.In, pipe.Out)
				}
			}
		})
	}
}

func TestEnvironment_OpenStream(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(t *testing.T, svc *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.SessionToken)
		expectedErr error
	}{
		{
			name: "attached stream pipe successfully",
			setup: func(t *testing.T, svc *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.SessionToken) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				token, err := svc.Connect(context.Background(), wsID, "env-1", env.Metadata("{}"))
				if err != nil {
					t.Fatalf("failed to connect: %v", err)
				}
				return context.Background(), wsID, token
			},
			expectedErr: nil,
		},
		{
			name: "invalid token returns error",
			setup: func(t *testing.T, _ *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.SessionToken) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				return context.Background(), wsID, "invalid-token"
			},
			expectedErr: env.ErrSessionInvalid,
		},
		{
			name: "missing workspace returns error",
			setup: func(_ *testing.T, _ *Environment, _ *workspace.Registry) (context.Context, workspace.ID, env.SessionToken) {
				return context.Background(), 999, "some-token"
			},
			expectedErr: workspace.ErrNotFound,
		},
		{
			name: "canceled context returns error",
			setup: func(t *testing.T, _ *Environment, wsRepo *workspace.Registry) (context.Context, workspace.ID, env.SessionToken) {
				wsID := mustCreateEnvWorkspace(t, wsRepo, "alpha")
				return canceledContext(), wsID, "some-token"
			},
			expectedErr: context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wsRepo := workspace.NewRegistry()
			svc := NewEnvironment(wsRepo)
			ctx, wsID, token := tt.setup(t, svc, wsRepo)

			pipe, err := svc.OpenStream(ctx, wsID, token)
			if !errors.Is(err, tt.expectedErr) {
				t.Errorf("error = %v, want %v", err, tt.expectedErr)
			}
			if tt.expectedErr == nil {
				if pipe.In == nil || pipe.Out == nil {
					t.Errorf("pipe channels = (%v, %v), want both non-nil", pipe.In, pipe.Out)
				}
			}
		})
	}
}

func mustCreateEnvWorkspace(t *testing.T, wsRepo *workspace.Registry, name workspace.Name) workspace.ID {
	t.Helper()
	id, err := wsRepo.Put(name, workspace.NewWorkspace(15*time.Second))
	if err != nil {
		t.Fatalf("failed to create workspace %q: %v", name, err)
	}
	return id
}
