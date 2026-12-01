package grpcserver

import (
	"context"

	runtimev1 "github.com/kagent-dev/kagent/go/api/gen/kagent/runtime/v1"
	"github.com/kagent-dev/kagent/go/core/internal/service/delegation"
)

type delegationServer struct {
	runtimev1.UnimplementedDelegationServiceServer
	service *delegation.Service
}

var _ runtimev1.DelegationServiceServer = (*delegationServer)(nil)

func (s *delegationServer) GetDelegatedRevision(ctx context.Context, request *runtimev1.DelegationServiceGetDelegatedRevisionRequest) (*runtimev1.DelegationServiceGetDelegatedRevisionResponse, error) {
	return s.service.GetDelegatedRevision(ctx, request.GetRevision())
}
