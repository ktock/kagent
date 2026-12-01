// Package delegation serves the external runtime of a delegated revision what
// it needs to run the revision's actors as kagent would.
package delegation

import (
	"context"
	"errors"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/proto"

	runtimev1 "github.com/kagent-dev/kagent/go/api/gen/kagent/runtime/v1"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/runtimeauth"
	"github.com/kagent-dev/kagent/go/core/internal/service/serviceerrors"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
)

// RevisionStore loads a runtime revision.
type RevisionStore interface {
	GetRuntimeRevision(context.Context, string) (*database.RuntimeRevision, error)
}

// PolicyCompiler returns the egress policy kagent would give a revision's actors.
type PolicyCompiler interface {
	DelegatedActorEgressPolicy(ctx context.Context, atespace, revision string) (*ateapipb.EgressPolicy, error)
}

// Service answers the external runtime of a delegated revision.
type Service struct {
	revisions RevisionStore
	policies  PolicyCompiler
}

// NewService returns a Service reading revisions from revisions and compiling policies with policies.
func NewService(revisions RevisionStore, policies PolicyCompiler) *Service {
	return &Service{revisions: revisions, policies: policies}
}

// GetDelegatedRevision returns the compiled egress policy, the agent card, and the ActorTemplate of revision, or only the ActorTemplate when it is marked for deletion.
// Only the ServiceAccount the revision's Harness names as its delegation ServiceAccount may ask.
func (s *Service) GetDelegatedRevision(ctx context.Context, revision string) (*runtimev1.DelegationServiceGetDelegatedRevisionResponse, error) {
	if revision == "" {
		return nil, serviceerrors.NewInvalidArgument("revision is required", nil)
	}
	caller, ok := auth.AuthSessionFrom(ctx)
	if !ok {
		return nil, serviceerrors.NewUnauthenticated("authentication is required", nil)
	}
	username, _ := caller.Principal().Claims["username"].(string)
	stored, err := s.revisions.GetRuntimeRevision(ctx, revision)
	if errors.Is(err, database.ErrNotFound) {
		return nil, serviceerrors.NewPermissionDenied("caller is not the delegated runtime of this revision", nil)
	}
	if err != nil {
		return nil, serviceerrors.NewUnavailable("failed to load revision", err)
	}
	// An unknown and a foreign revision answer alike, so a caller learns nothing about revisions not delegated to it.
	if stored.DelegationURL == "" || !runtimeauth.ServiceAccountIs(username, stored.DelegationServiceAccount) {
		return nil, serviceerrors.NewPermissionDenied("caller is not the delegated runtime of this revision", nil)
	}
	// A revision marked for deletion can't be referenced, so its runtime only needs to know that.
	if stored.DeletedAt != nil {
		return &runtimev1.DelegationServiceGetDelegatedRevisionResponse{
			ActorTemplateAtespace: stored.ActorTemplateAtespace,
			ActorTemplateName:     stored.ActorTemplateName,
			Deleting:              true,
		}, nil
	}
	policy, err := s.policies.DelegatedActorEgressPolicy(ctx, stored.ActorTemplateAtespace, revision)
	if err != nil {
		return nil, serviceerrors.NewUnavailable("failed to load the revision's egress policy", err)
	}
	policyBytes, err := proto.Marshal(policy)
	if err != nil {
		return nil, serviceerrors.NewUnavailable("failed to encode the egress policy", err)
	}
	cardBytes, err := proto.Marshal(stored.AgentCard)
	if err != nil {
		return nil, serviceerrors.NewUnavailable("failed to encode the agent card", err)
	}
	return &runtimev1.DelegationServiceGetDelegatedRevisionResponse{
		EgressPolicy:          policyBytes,
		AgentCard:             cardBytes,
		ActorTemplateAtespace: stored.ActorTemplateAtespace,
		ActorTemplateName:     stored.ActorTemplateName,
	}, nil
}
