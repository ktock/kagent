// Package runtimeauth authenticates Substrate actors without granting user authority.
package runtimeauth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/substrate"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
	"github.com/kagent-dev/kagent/go/pkg/logging"
)

type actorJWTVerifier interface {
	Verify(context.Context, string) (substrate.ActorIdentity, error)
}

// Authenticator verifies runtime credentials. Session, atespace, and recorded
// Actor UID authorization remain in the service.
type Authenticator struct{ verifier actorJWTVerifier }

func NewAuthenticator(verifier actorJWTVerifier) *Authenticator {
	return &Authenticator{verifier: verifier}
}

var _ auth.AuthProvider = (*Authenticator)(nil)
var _ actorJWTVerifier = (*substrate.ActorJWTVerifier)(nil)

func (a *Authenticator) Authenticate(ctx context.Context, headers http.Header, _ url.Values) (auth.Session, error) {
	values := headers.Values("authorization")
	if len(values) != 1 {
		return nil, fmt.Errorf("one runtime authorization header is required")
	}
	scheme, token, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return nil, fmt.Errorf("runtime authorization requires a Bearer token")
	}
	identity, err := a.verifier.Verify(ctx, token)
	if err != nil {
		logging.FromContext(ctx).WarnContext(ctx, "runtime actor authentication failed", "error", err)
		return nil, err
	}
	id, err := identity.SessionID()
	if err != nil {
		return nil, err
	}
	return runtimeSession{sessionID: id, atespace: identity.Atespace, actorUID: identity.ActorUID}, nil
}

func (*Authenticator) UpstreamAuth(request *http.Request, session auth.Session, destinationSessionID string) error {
	identity, ok := session.(runtimeSession)
	if !ok || identity.owner == "" || destinationSessionID != identity.sessionID {
		return fmt.Errorf("actor cannot access the upstream session")
	}
	// The controller has authorized this call. Forward only the bound owner to
	// the private runtime; an Actor JWT must never become a user's credential.
	request.Header.Del("Authorization")
	request.Header.Set("X-User-Id", identity.owner)
	return nil
}

type runtimeSession struct{ sessionID, atespace, actorUID, owner string }

func (s runtimeSession) Principal() auth.Principal {
	return auth.Principal{ID: auth.PrincipalID("substrate-actor", s.atespace+"/"+s.actorUID), RuntimeBinding: &auth.RuntimeBinding{SessionID: s.sessionID, CreatorID: s.owner}}
}

type SessionStore interface {
	GetSessionForRuntime(context.Context, string, string) (*apiv1.Session, error)
}

// revisionStore resolves a delegated Session's revision, which names the ServiceAccount of its external runtime.
type revisionStore interface {
	GetRuntimeRevision(context.Context, string) (*database.RuntimeRevision, error)
}

// delegatedSession is a ServiceAccount that acts for Session sessionID as the external runtime of a delegated revision.
type delegatedSession struct{ sessionID, username, caller, owner string }

func (s delegatedSession) Principal() auth.Principal {
	return auth.Principal{ID: s.caller, RuntimeBinding: &auth.RuntimeBinding{SessionID: s.sessionID, CreatorID: s.owner}}
}

// delegatedSessionOf resolves Session s.sessionID for the external runtime s, which its revision must name as its delegation ServiceAccount.
// A missing Session answers NotFound, so the runtime can tell a Session kagent deleted from a refused one.
// It reads the database kagent commits to, never a replica or a cache, since the runtime ends its own session on NotFound.
func delegatedSessionOf(ctx context.Context, store SessionStore, s delegatedSession) (*apiv1.Session, error) {
	session, err := store.GetSessionForRuntime(ctx, s.sessionID, substrate.DelegatedRuntimeUID)
	if errors.Is(err, database.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "delegated session does not exist")
	}
	if err != nil {
		return nil, fmt.Errorf("resolve delegated session: %w", err)
	}
	revisions, ok := store.(revisionStore)
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "delegated runtimes are not supported by this session store")
	}
	revision, err := revisions.GetRuntimeRevision(ctx, session.GetPreparedRevision())
	if err != nil && !errors.Is(err, database.ErrNotFound) {
		return nil, fmt.Errorf("resolve delegated session revision: %w", err)
	}
	if err != nil || revision.DelegationURL == "" || !ServiceAccountIs(s.username, revision.DelegationServiceAccount) {
		return nil, status.Error(codes.PermissionDenied, "caller is not the delegated runtime of this session")
	}
	return session, nil
}

// Session resolves the current session binding, including the recorded actor UID.
// It never accepts caller-supplied user, agent, or share headers as authority.
func Session(ctx context.Context, store SessionStore) (*apiv1.Session, error) {
	authSession, _ := auth.AuthSessionFrom(ctx)
	if delegated, ok := authSession.(delegatedSession); ok {
		return delegatedSessionOf(ctx, store, delegated)
	}
	identity, ok := authSession.(runtimeSession)
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "runtime actor identity is required")
	}
	session, err := store.GetSessionForRuntime(ctx, identity.sessionID, identity.actorUID)
	if errors.Is(err, database.ErrNotFound) {
		return nil, status.Error(codes.PermissionDenied, "actor does not belong to an active session")
	}
	if err != nil {
		return nil, fmt.Errorf("resolve actor session: %w", err)
	}
	if session.A2AAuthority != substrate.ActorHost(identity.atespace, substrate.ActorName(identity.sessionID), "") {
		return nil, status.Error(codes.PermissionDenied, "actor does not belong to this session")
	}
	return session, nil
}
