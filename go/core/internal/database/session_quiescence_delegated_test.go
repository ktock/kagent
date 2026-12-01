package database

import (
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestDelegatedSessionIsNeverQuiesced(t *testing.T) {
	client := NewClient(setupTestDB(t), "public")
	ctx := t.Context()
	revision := RuntimeRevision{
		Revision: "revision", Namespace: "team-a", AgentName: "assistant", AgentUID: "assistant-uid",
		SourceSnapshot: []byte("{}"), AgentCard: &a2apb.AgentCard{}, EgressDestinations: []string{},
		ActorTemplateAtespace: "team-a", ActorTemplateName: "revision-actor-template", ActorTemplateUID: "revision-actor-uid",
		DelegationURL: "http://checkpointd.example.svc",
	}
	require.NoError(t, client.UpsertAgentDefinition(ctx, AgentDefinition{Namespace: "team-a", AgentName: "assistant", AgentUID: "assistant-uid", DesiredRevision: "revision"}))
	_, err := client.RecordRuntimeRevision(ctx, revision, RecordRevisionOptions{Ready: true})
	require.NoError(t, err)
	stored, err := client.GetRuntimeRevision(ctx, "revision")
	require.NoError(t, err)
	require.Equal(t, revision.DelegationURL, stored.DelegationURL)
	session, _, err := client.CreateSession(ctx, newSessionRequest(uuid.NewString(), "assistant", "kagent", ""), uuid.NewString())
	require.NoError(t, err)
	session, err = markSessionReady(ctx, client, session.Id, "agent.example")
	require.NoError(t, err)
	task := &a2a.Task{ID: "task-1", ContextID: session.ContextId, Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}}
	version, err := client.CreateRuntimeTask(ctx, session.Id, taskMutationHash("request-1"), task, "")
	require.NoError(t, err)
	require.NoError(t, client.SettleSessionTask(ctx, session.Id, string(task.ID), version))

	_, err = client.ClaimSessionQuiescence(ctx)
	require.ErrorIs(t, err, ErrNotFound, "the external runtime cannot suspend a delegated Session between tasks")
	pending, err := client.HasPendingSessionQuiescence(ctx)
	require.NoError(t, err)
	require.False(t, pending)
}
