package delegation_test

import (
	"context"
	"testing"
	"time"

	a2apb "github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/stretchr/testify/require"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/proto"

	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/service/delegation"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
)

type revisions map[string]*database.RuntimeRevision

func (r revisions) GetRuntimeRevision(_ context.Context, revision string) (*database.RuntimeRevision, error) {
	if stored, ok := r[revision]; ok {
		return stored, nil
	}
	return nil, database.ErrNotFound
}

// policies compiles a policy naming the atespace and revision it was asked for.
type policies struct{}

func (policies) DelegatedActorEgressPolicy(_ context.Context, atespace, revision string) (*ateapipb.EgressPolicy, error) {
	return &ateapipb.EgressPolicy{Metadata: &ateapipb.ResourceMetadata{Atespace: atespace, Name: revision}}, nil
}

func caller(username string) context.Context {
	return auth.AuthSessionTo(context.Background(), auth.NewCredentialSession(auth.Principal{ID: "kubernetes:test/" + username, Claims: map[string]any{"username": username}}, nil))
}

func TestGetDelegatedRevision(t *testing.T) {
	card := &a2apb.AgentCard{Name: "helper", Version: "v1"}
	service := delegation.NewService(revisions{
		"delegated": {Revision: "delegated", ActorTemplateAtespace: "team-a", ActorTemplateName: "helper-delegated", AgentCard: card,
			DelegationURL: "http://runtime.example", DelegationServiceAccount: "runtime-ns/runtime"},
		"kagent": {Revision: "kagent", ActorTemplateAtespace: "team-a", ActorTemplateName: "helper-kagent", AgentCard: card},
	}, policies{})

	response, err := service.GetDelegatedRevision(caller("system:serviceaccount:runtime-ns:runtime"), "delegated")
	require.NoError(t, err)
	require.Equal(t, "team-a", response.GetActorTemplateAtespace())
	require.Equal(t, "helper-delegated", response.GetActorTemplateName())
	policy := &ateapipb.EgressPolicy{}
	require.NoError(t, proto.Unmarshal(response.GetEgressPolicy(), policy))
	require.Equal(t, "team-a", policy.GetMetadata().GetAtespace(), "the policy is compiled for the revision's atespace")
	require.Equal(t, "delegated", policy.GetMetadata().GetName())
	gotCard := &a2apb.AgentCard{}
	require.NoError(t, proto.Unmarshal(response.GetAgentCard(), gotCard))
	require.True(t, proto.Equal(card, gotCard))

	for _, tc := range []struct {
		name, username, revision string
	}{
		{"another ServiceAccount", "system:serviceaccount:runtime-ns:other", "delegated"},
		{"a revision kagent runs itself", "system:serviceaccount:runtime-ns:runtime", "kagent"},
		{"an unknown revision", "system:serviceaccount:runtime-ns:runtime", "missing"},
	} {
		_, err := service.GetDelegatedRevision(caller(tc.username), tc.revision)
		require.Error(t, err, tc.name)
	}
	_, err = service.GetDelegatedRevision(context.Background(), "delegated")
	require.Error(t, err, "an unauthenticated caller")

	// A revision marked for deletion answers only that, since kagent no longer compiles its policy.
	marked := time.Now()
	deleting := delegation.NewService(revisions{
		"delegated": {Revision: "delegated", ActorTemplateAtespace: "team-a", ActorTemplateName: "helper-delegated", AgentCard: card,
			DelegationURL: "http://runtime.example", DelegationServiceAccount: "runtime-ns/runtime", DeletedAt: &marked},
	}, policies{})
	response, err = deleting.GetDelegatedRevision(caller("system:serviceaccount:runtime-ns:runtime"), "delegated")
	require.NoError(t, err)
	require.True(t, response.GetDeleting())
	require.Equal(t, "helper-delegated", response.GetActorTemplateName())
	require.Empty(t, response.GetEgressPolicy())

}
