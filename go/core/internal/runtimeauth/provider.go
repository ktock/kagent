package runtimeauth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/golang-jwt/jwt/v5"

	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/substrate"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
)

type Provider struct {
	users       auth.AuthProvider
	actors      *Authenticator
	store       SessionStore
	actorIssuer string
}

var _ auth.AuthProvider = (*Provider)(nil)

// NewProvider authenticates users and actors on the same HTTP and gRPC APIs.
// Actor credentials never fall back to the configured user provider.
func NewProvider(users auth.AuthProvider, verifier actorJWTVerifier, store SessionStore, actorIssuer string) *Provider {
	return &Provider{users: users, actors: NewAuthenticator(verifier), store: store, actorIssuer: actorIssuer}
}

// DelegatedSessionHeader names the Session the external runtime of a delegated revision acts for.
const DelegatedSessionHeader = "X-Kagent-Delegated-Session"

func (p *Provider) Authenticate(ctx context.Context, headers http.Header, query url.Values) (auth.Session, error) {
	if sessionID := headers.Get(DelegatedSessionHeader); sessionID != "" {
		return p.authenticateDelegated(ctx, headers, query, sessionID)
	}
	if !actorCredentials(headers, p.actorIssuer) {
		return p.users.Authenticate(ctx, headers, query)
	}
	identity, err := p.actors.Authenticate(ctx, headers, query)
	if err != nil {
		return nil, err
	}
	if headers.Get("X-Share-Token") != "" {
		return nil, fmt.Errorf("actors cannot use share credentials")
	}
	session, err := Session(auth.AuthSessionTo(ctx, identity), p.store)
	if err != nil {
		return nil, err
	}
	if session.Creator == "" || session.GetAgent().GetRef().GetNamespace() == "" || session.GetAgent().GetRef().GetName() == "" {
		return nil, fmt.Errorf("actor session has no owner or agent")
	}
	bound := identity.(runtimeSession)
	bound.owner = session.Creator
	return bound, nil
}

func (p *Provider) UpstreamAuth(request *http.Request, session auth.Session, destinationSessionID string) error {
	if _, delegated := session.(delegatedSession); delegated {
		return fmt.Errorf("a delegated runtime cannot forward requests")
	}
	if session != nil && session.Principal().RuntimeBinding != nil {
		if _, err := Session(auth.AuthSessionTo(request.Context(), session), p.store); err != nil {
			return err
		}
		return p.actors.UpstreamAuth(request, session, destinationSessionID)
	}
	return p.users.UpstreamAuth(request, session, destinationSessionID)
}

func actorCredentials(headers http.Header, actorIssuer string) bool {
	for _, value := range headers.Values("Authorization") {
		scheme, raw, ok := strings.Cut(value, " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") {
			continue
		}
		claims := jwt.MapClaims{}
		// Unverified claims only select the verifier; they never grant authority.
		// Opaque user credentials remain the configured provider's responsibility.
		if _, _, err := jwt.NewParser().ParseUnverified(raw, claims); err != nil && len(claims) == 0 {
			continue
		}
		issuer, issuerErr := claims.GetIssuer()
		_, actor := claims["actor.ate.dev"]
		if actor || (issuerErr == nil && actorIssuer != "" && issuer == actorIssuer) {
			return true
		}
	}
	return false
}

// authenticateDelegated binds a caller that authenticates as a Kubernetes ServiceAccount to Session sessionID.
// Session decides whether that ServiceAccount is the external runtime of the Session's revision, so a missing Session still authenticates and answers NotFound there.
func (p *Provider) authenticateDelegated(ctx context.Context, headers http.Header, query url.Values, sessionID string) (auth.Session, error) {
	caller, err := p.users.Authenticate(ctx, headers, query)
	if err != nil {
		return nil, err
	}
	username, _ := caller.Principal().Claims["username"].(string)
	if !strings.HasPrefix(username, serviceAccountPrefix) {
		return nil, fmt.Errorf("a delegated runtime must authenticate as a ServiceAccount")
	}
	bound := delegatedSession{sessionID: sessionID, username: username, caller: caller.Principal().ID}
	// The owner selects the Session's data partition, as an actor's does.
	session, err := p.store.GetSessionForRuntime(ctx, sessionID, substrate.DelegatedRuntimeUID)
	switch {
	case err == nil:
		bound.owner = session.Creator
	case !errors.Is(err, database.ErrNotFound):
		return nil, fmt.Errorf("resolve delegated session: %w", err)
	}
	return bound, nil
}

// serviceAccountPrefix starts every Kubernetes ServiceAccount's username.
const serviceAccountPrefix = "system:serviceaccount:"

// ServiceAccountIs reports whether username, as Kubernetes TokenReview reports it, is the ServiceAccount account names as namespace/name.
func ServiceAccountIs(username, account string) bool {
	namespace, name, ok := strings.Cut(account, "/")
	return ok && namespace != "" && name != "" && username == serviceAccountPrefix+namespace+":"+name
}
