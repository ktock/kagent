package substrate

import (
	"context"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DelegatedRuntimeUID is the actor UID recorded for a delegated Session, which its external runtime presents to the TaskStore.
const DelegatedRuntimeUID = "delegated"

// DelegatedActors is the LifecycleClient of a delegated Session, whose actors its external runtime owns, so it touches no Substrate actor.
type DelegatedActors struct{}

var _ LifecycleClient = DelegatedActors{}

func (DelegatedActors) GetActor(context.Context, string, string) (*ateapipb.Actor, error) {
	return nil, status.Error(codes.NotFound, "the external runtime owns a delegated Session's actors")
}

// CreateActor only records the Session, since the external runtime creates its actors.
func (DelegatedActors) CreateActor(_ context.Context, atespace, name, templateAtespace, templateName string) (*ateapipb.Actor, error) {
	return &ateapipb.Actor{
		Metadata:      &ateapipb.ResourceMetadata{Atespace: atespace, Name: name, Uid: DelegatedRuntimeUID},
		ActorTemplate: &ateapipb.ObjectRef{Atespace: templateAtespace, Name: templateName},
		Status:        &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_SUSPENDED},
	}, nil
}

func (DelegatedActors) CreateActorFromTag(context.Context, string, string, string, string, string, string) (*ateapipb.Actor, error) {
	return nil, status.Error(codes.FailedPrecondition, "a delegated Session cannot be forked")
}

// CheckActorEgressPolicy accepts any revision, since the external runtime applies the policy kagent compiles for it.
func (DelegatedActors) CheckActorEgressPolicy(context.Context, string, string) error {
	return nil
}

// EnsureActorEgressPolicy does nothing, since the external runtime applies the policy kagent compiles for it.
func (DelegatedActors) EnsureActorEgressPolicy(context.Context, string, string, string) error {
	return nil
}

func (DelegatedActors) ResumeActor(context.Context, string, string) (*ateapipb.Actor, error) {
	return nil, status.Error(codes.FailedPrecondition, "the external runtime resumes a delegated Session's actors")
}

func (DelegatedActors) RevertActor(context.Context, string, string) (*ateapipb.Actor, error) {
	return nil, status.Error(codes.FailedPrecondition, "the external runtime recovers a delegated Session's actors")
}

func (DelegatedActors) SuspendActor(context.Context, string, string) (*ateapipb.Actor, error) {
	return nil, status.Error(codes.FailedPrecondition, "the external runtime suspends a delegated Session's actors")
}

func (DelegatedActors) DeleteActor(context.Context, string, string, string) error {
	return nil
}
