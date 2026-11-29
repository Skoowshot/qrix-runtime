package grpchandler

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"testing"

	envv1 "github.com/Skoowshot/qrix-runtime/gen/go/env/v1"
	"github.com/Skoowshot/qrix-runtime/internal/app/middleware"
	"github.com/Skoowshot/qrix-runtime/internal/app/service"
	"github.com/Skoowshot/qrix-runtime/internal/rpc"
	"github.com/Skoowshot/qrix-runtime/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestEnvironment_Connect(t *testing.T) {
	tests := []struct {
		name         string
		setup        func(t *testing.T, client envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) *envv1.ConnectRequest
		expectedCode codes.Code
	}{
		{
			name: "connected successfully with valid metadata",
			setup: func(t *testing.T, _ envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) *envv1.ConnectRequest {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				return &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "env-1",
					Metadata:    []byte(`{"key":"val"}`),
				}
			},
			expectedCode: codes.OK,
		},
		{
			name: "connected successfully with empty metadata",
			setup: func(t *testing.T, _ envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) *envv1.ConnectRequest {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				return &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "env-1",
				}
			},
			expectedCode: codes.OK,
		},
		{
			name: "missing name returns InvalidArgument",
			setup: func(t *testing.T, _ envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) *envv1.ConnectRequest {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				return &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "",
				}
			},
			expectedCode: codes.InvalidArgument,
		},
		{
			name: "invalid metadata returns InvalidArgument",
			setup: func(t *testing.T, _ envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) *envv1.ConnectRequest {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				return &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "env-1",
					Metadata:    []byte("{invalid"),
				}
			},
			expectedCode: codes.InvalidArgument,
		},
		{
			name: "missing workspace returns NotFound",
			setup: func(_ *testing.T, _ envv1.EnvironmentServiceClient, _ *workspace.Registry) *envv1.ConnectRequest {
				return &envv1.ConnectRequest{
					WorkspaceId: 999,
					Name:        "env-1",
				}
			},
			expectedCode: codes.NotFound,
		},
		{
			name: "duplicate name returns AlreadyExists",
			setup: func(t *testing.T, client envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) *envv1.ConnectRequest {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				req := &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "env-1",
				}
				if _, err := client.Connect(context.Background(), req); err != nil {
					t.Fatalf("failed initial Connect: %v", err)
				}
				return req
			},
			expectedCode: codes.AlreadyExists,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, wsRepo := setupEnvClient(t)
			req := tt.setup(t, client, wsRepo)

			resp, err := client.Connect(context.Background(), req)
			if status.Code(err) != tt.expectedCode {
				t.Errorf("code = %v, want %v (err: %v)", status.Code(err), tt.expectedCode, err)
			}
			if tt.expectedCode == codes.OK && resp.GetSessionToken() == "" {
				t.Errorf("session_token is empty, want non-empty")
			}
		})
	}
}

func TestEnvironment_OpenCall(t *testing.T) {
	tests := []struct {
		name         string
		setup        func(t *testing.T, client envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context
		sendReq      *envv1.OpenCallRequest
		closeSend    bool
		expectedCode codes.Code
		expectEOF    bool
	}{
		{
			name: "missing workspace in context returns InvalidArgument",
			setup: func(_ *testing.T, _ envv1.EnvironmentServiceClient, _ *workspace.Registry) context.Context {
				return context.Background()
			},
			expectedCode: codes.InvalidArgument,
		},
		{
			name: "missing session token in context returns InvalidArgument",
			setup: func(t *testing.T, _ envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				return ctxWithWorkspace(wsID)
			},
			expectedCode: codes.InvalidArgument,
		},
		{
			name: "missing workspace in registry returns NotFound",
			setup: func(_ *testing.T, _ envv1.EnvironmentServiceClient, _ *workspace.Registry) context.Context {
				return ctxWithWorkspaceAndToken(999, "some-token")
			},
			expectedCode: codes.NotFound,
		},
		{
			name: "invalid session token returns Unauthenticated",
			setup: func(t *testing.T, _ envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				return ctxWithWorkspaceAndToken(wsID, "bad-token")
			},
			expectedCode: codes.Unauthenticated,
		},
		{
			name: "valid session closes cleanly on EOF",
			setup: func(t *testing.T, client envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				resp, err := client.Connect(context.Background(), &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "env-1",
				})
				if err != nil {
					t.Fatalf("failed to connect: %v", err)
				}
				return ctxWithWorkspaceAndToken(wsID, resp.GetSessionToken())
			},
			closeSend: true,
			expectEOF: true,
		},
		{
			name: "invalid frame returns InvalidArgument",
			setup: func(t *testing.T, client envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				resp, err := client.Connect(context.Background(), &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "env-1",
				})
				if err != nil {
					t.Fatalf("failed to connect: %v", err)
				}
				return ctxWithWorkspaceAndToken(wsID, resp.GetSessionToken())
			},
			sendReq:      &envv1.OpenCallRequest{Frame: nil},
			expectedCode: codes.InvalidArgument,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, wsRepo := setupEnvClient(t)
			ctx := tt.setup(t, client, wsRepo)

			stream, err := client.OpenCall(ctx)
			if err != nil {
				t.Fatalf("OpenCall failed: %v", err)
			}

			if tt.sendReq != nil {
				if err := stream.Send(tt.sendReq); err != nil {
					t.Fatalf("Send failed: %v", err)
				}
			}
			if tt.closeSend {
				if err := stream.CloseSend(); err != nil {
					t.Fatalf("CloseSend failed: %v", err)
				}
			}

			_, err = stream.Recv()
			if tt.expectEOF {
				if !errors.Is(err, io.EOF) {
					t.Errorf("err = %v, want io.EOF", err)
				}
				return
			}
			if status.Code(err) != tt.expectedCode {
				t.Errorf("code = %v, want %v (err: %v)", status.Code(err), tt.expectedCode, err)
			}
		})
	}
}

func TestEnvironment_OpenStream(t *testing.T) {
	tests := []struct {
		name         string
		setup        func(t *testing.T, client envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context
		sendReq      *envv1.OpenStreamRequest
		closeSend    bool
		expectedCode codes.Code
		expectEOF    bool
	}{
		{
			name: "missing workspace in context returns InvalidArgument",
			setup: func(_ *testing.T, _ envv1.EnvironmentServiceClient, _ *workspace.Registry) context.Context {
				return context.Background()
			},
			expectedCode: codes.InvalidArgument,
		},
		{
			name: "missing session token in context returns InvalidArgument",
			setup: func(t *testing.T, _ envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				return ctxWithWorkspace(wsID)
			},
			expectedCode: codes.InvalidArgument,
		},
		{
			name: "missing workspace in registry returns NotFound",
			setup: func(_ *testing.T, _ envv1.EnvironmentServiceClient, _ *workspace.Registry) context.Context {
				return ctxWithWorkspaceAndToken(999, "some-token")
			},
			expectedCode: codes.NotFound,
		},
		{
			name: "invalid session token returns Unauthenticated",
			setup: func(t *testing.T, _ envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				return ctxWithWorkspaceAndToken(wsID, "bad-token")
			},
			expectedCode: codes.Unauthenticated,
		},
		{
			name: "valid session closes cleanly on EOF",
			setup: func(t *testing.T, client envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				resp, err := client.Connect(context.Background(), &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "env-1",
				})
				if err != nil {
					t.Fatalf("failed to connect: %v", err)
				}
				return ctxWithWorkspaceAndToken(wsID, resp.GetSessionToken())
			},
			closeSend: true,
			expectEOF: true,
		},
		{
			name: "invalid frame returns InvalidArgument",
			setup: func(t *testing.T, client envv1.EnvironmentServiceClient, wsRepo *workspace.Registry) context.Context {
				wsID := mustCreateGRPCWorkspace(t, wsRepo, "alpha")
				resp, err := client.Connect(context.Background(), &envv1.ConnectRequest{
					WorkspaceId: uint64(wsID),
					Name:        "env-1",
				})
				if err != nil {
					t.Fatalf("failed to connect: %v", err)
				}
				return ctxWithWorkspaceAndToken(wsID, resp.GetSessionToken())
			},
			sendReq:      &envv1.OpenStreamRequest{Frame: nil},
			expectedCode: codes.InvalidArgument,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, wsRepo := setupEnvClient(t)
			ctx := tt.setup(t, client, wsRepo)

			stream, err := client.OpenStream(ctx)
			if err != nil {
				t.Fatalf("OpenStream failed: %v", err)
			}

			if tt.sendReq != nil {
				if err := stream.Send(tt.sendReq); err != nil {
					t.Fatalf("Send failed: %v", err)
				}
			}
			if tt.closeSend {
				if err := stream.CloseSend(); err != nil {
					t.Fatalf("CloseSend failed: %v", err)
				}
			}

			_, err = stream.Recv()
			if tt.expectEOF {
				if !errors.Is(err, io.EOF) {
					t.Errorf("err = %v, want io.EOF", err)
				}
				return
			}
			if status.Code(err) != tt.expectedCode {
				t.Errorf("code = %v, want %v (err: %v)", status.Code(err), tt.expectedCode, err)
			}
		})
	}
}

func TestMapProtoCallFrame(t *testing.T) {
	tests := []struct {
		name    string
		frame   *envv1.CallFrame
		want    rpc.CallFrame
		wantErr bool
	}{
		{
			name:  "request frame",
			frame: &envv1.CallFrame{Id: 1, Kind: &envv1.CallFrame_Request{Request: &envv1.CallRequest{}}},
			want:  rpc.NewCallFrameRequest(1),
		},
		{
			name:  "response frame",
			frame: &envv1.CallFrame{Id: 2, Kind: &envv1.CallFrame_Response{Response: &envv1.CallResponse{}}},
			want:  rpc.NewCallFrameResponse(2),
		},
		{
			name: "fail frame",
			frame: &envv1.CallFrame{
				Id: 3,
				Kind: &envv1.CallFrame_Fail{
					Fail: &envv1.CallFail{
						Error: &envv1.RpcError{Code: 404, Message: "not found"},
					},
				},
			},
			want: rpc.NewCallFrameFail(3, rpc.Error{Code: 404, Message: "not found"}),
		},
		{
			name:    "nil frame",
			frame:   nil,
			wantErr: true,
		},
		{
			name:    "unknown kind",
			frame:   &envv1.CallFrame{Id: 4},
			wantErr: true,
		},
		{
			name: "fail frame with nil error",
			frame: &envv1.CallFrame{
				Id:   5,
				Kind: &envv1.CallFrame_Fail{Fail: &envv1.CallFail{Error: nil}},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := mapProtoCallFrame(tt.frame)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("got = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestMapRpcCallFrame(t *testing.T) {
	tests := []struct {
		name    string
		frame   rpc.CallFrame
		wantErr bool
	}{
		{name: "request frame", frame: rpc.NewCallFrameRequest(1)},
		{name: "response frame", frame: rpc.NewCallFrameResponse(2)},
		{name: "fail frame", frame: rpc.NewCallFrameFail(3, rpc.Error{Code: 500, Message: "boom"})},
		{name: "unknown kind", frame: rpc.CallFrame{ID: 4, Kind: rpc.CallFrameKind(99)}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := mapRpcCallFrame(tt.frame)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			roundTrip, err := mapProtoCallFrame(got)
			if err != nil {
				t.Fatalf("round-trip mapProtoCallFrame failed: %v", err)
			}
			if roundTrip != tt.frame {
				t.Errorf("round-trip = %+v, want %+v", roundTrip, tt.frame)
			}
		})
	}
}

func TestMapProtoStreamFrame(t *testing.T) {
	tests := []struct {
		name    string
		frame   *envv1.StreamFrame
		want    rpc.StreamFrame
		wantErr bool
	}{
		{
			name:  "start frame",
			frame: &envv1.StreamFrame{Id: 1, Kind: &envv1.StreamFrame_Start{Start: &envv1.StreamStart{}}},
			want:  rpc.NewStreamFrameStart(1),
		},
		{
			name:  "chunk frame",
			frame: &envv1.StreamFrame{Id: 2, Kind: &envv1.StreamFrame_Chunk{Chunk: &envv1.StreamChunk{}}},
			want:  rpc.NewStreamFrameChunk(2),
		},
		{
			name:  "end frame",
			frame: &envv1.StreamFrame{Id: 3, Kind: &envv1.StreamFrame_End{End: &envv1.StreamEnd{}}},
			want:  rpc.NewStreamFrameEnd(3),
		},
		{
			name: "fail frame",
			frame: &envv1.StreamFrame{
				Id: 4,
				Kind: &envv1.StreamFrame_Fail{
					Fail: &envv1.StreamFail{
						Error: &envv1.RpcError{Code: 500, Message: "stream failed"},
					},
				},
			},
			want: rpc.NewStreamFrameFail(4, rpc.Error{Code: 500, Message: "stream failed"}),
		},
		{
			name:    "nil frame",
			frame:   nil,
			wantErr: true,
		},
		{
			name:    "unknown kind",
			frame:   &envv1.StreamFrame{Id: 5},
			wantErr: true,
		},
		{
			name: "fail frame with nil error",
			frame: &envv1.StreamFrame{
				Id:   6,
				Kind: &envv1.StreamFrame_Fail{Fail: &envv1.StreamFail{Error: nil}},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := mapProtoStreamFrame(tt.frame)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("got = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestMapRpcStreamFrame(t *testing.T) {
	tests := []struct {
		name    string
		frame   rpc.StreamFrame
		wantErr bool
	}{
		{name: "start frame", frame: rpc.NewStreamFrameStart(1)},
		{name: "chunk frame", frame: rpc.NewStreamFrameChunk(2)},
		{name: "end frame", frame: rpc.NewStreamFrameEnd(3)},
		{name: "fail frame", frame: rpc.NewStreamFrameFail(4, rpc.Error{Code: 500, Message: "boom"})},
		{name: "unknown kind", frame: rpc.StreamFrame{ID: 5, Kind: rpc.StreamFrameKind(99)}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := mapRpcStreamFrame(tt.frame)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			roundTrip, err := mapProtoStreamFrame(got)
			if err != nil {
				t.Fatalf("round-trip mapProtoStreamFrame failed: %v", err)
			}
			if roundTrip != tt.frame {
				t.Errorf("round-trip = %+v, want %+v", roundTrip, tt.frame)
			}
		})
	}
}

func setupEnvClient(t *testing.T) (envv1.EnvironmentServiceClient, *workspace.Registry) {
	t.Helper()

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			middleware.Error(),
			middleware.Workspace(),
		),
		grpc.ChainStreamInterceptor(
			middleware.StreamError(),
			middleware.StreamWorkspace(),
			middleware.StreamSessionToken(),
		),
	)

	wsRepo := workspace.NewRegistry()
	envSvc := service.NewEnvironment(wsRepo)
	envv1.RegisterEnvironmentServiceServer(srv, NewEnvironment(envSvc))

	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return envv1.NewEnvironmentServiceClient(conn), wsRepo
}

func ctxWithWorkspaceAndToken(wsID workspace.ID, token string) context.Context {
	return metadata.AppendToOutgoingContext(
		context.Background(),
		"workspace", strconv.FormatUint(uint64(wsID), 10),
		"session-token", token,
	)
}
