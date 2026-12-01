package session

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/substrate"
)

func TestActorWorkflowDelegatedLifecycle(t *testing.T) {
	store, session := lifecycleFixture(t)
	store.revision.DelegationURL = "http://checkpointd.example.svc"
	// A nil actor client panics on any call, which shows kagent leaves a delegated Session's actors alone.
	workflow := NewActorWorkflow(store, nil, make(chan struct{}, 1), time.Second)

	created, err := workflow.Create(context.Background(), session)
	require.NoError(t, err)
	require.Equal(t, apiv1.RuntimeState_RUNTIME_STATE_READY, created.GetState())
	require.Equal(t, substrate.ActorHost("team-a", substrate.ActorName(session.GetId()), ""), created.GetA2AAuthority())
	_, err = store.GetSessionForRuntime(t.Context(), session.GetId(), substrate.DelegatedRuntimeUID)
	require.NoError(t, err, "the TaskStore authorizes the external runtime by the recorded UID")

	_, err = workflow.Suspend(context.Background(), created)
	require.Error(t, err)

	deleted, err := workflow.Delete(context.Background(), created, false)
	require.NoError(t, err)
	require.Equal(t, apiv1.RuntimeState_RUNTIME_STATE_DELETED, deleted.GetState())
	_, err = store.GetSessionByID(t.Context(), session.GetId())
	require.ErrorIs(t, err, database.ErrNotFound)
}
