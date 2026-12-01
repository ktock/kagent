package runtimeauth_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	authimpl "github.com/kagent-dev/kagent/go/core/internal/httpserver/auth"
	"github.com/kagent-dev/kagent/go/core/internal/jwttest"
	"github.com/kagent-dev/kagent/go/core/internal/runtimeauth"
	"github.com/kagent-dev/kagent/go/core/internal/substrate"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
)

type bindingStore struct {
	session  *apiv1.Session
	actorUID string
}

var _ runtimeauth.SessionStore = (*bindingStore)(nil)

func (s *bindingStore) GetSessionForRuntime(_ context.Context, id, uid string) (*apiv1.Session, error) {
	if s.session == nil || s.session.Id != id || uid != s.actorUID {
		return nil, database.ErrNotFound
	}
	return s.session, nil
}

func newBinding() *bindingStore {
	id := uuid.NewString()
	return &bindingStore{actorUID: "actor-uid", session: &apiv1.Session{
		Id: id, Creator: "owner",
		A2AAuthority: substrate.ActorHost("team-a", substrate.ActorName(id), ""), Agent: &apiv1.AgentProvenance{Ref: &apiv1.ResourceReference{Namespace: "team-a", Name: "agent"}},
	}}
}

func TestSharedAuthenticationNeverFallsBackForActorCredentials(t *testing.T) {
	issuer := jwttest.New(t)
	verifier, err := substrate.NewActorJWTVerifier(t.Context(), issuer.URL, issuer.CAFile, substrate.RuntimeJWTAudience)
	require.NoError(t, err)
	store := newBinding()
	provider := runtimeauth.NewProvider(&authimpl.InsecureAuthenticator{}, verifier, store, issuer.URL)
	for _, claims := range []jwt.MapClaims{
		issuer.Claims("team-a", substrate.ActorName(store.session.Id), "replaced-uid"),
		issuer.Claims("other", substrate.ActorName(store.session.Id), store.actorUID),
		issuer.Claims("team-a", substrate.ActorName(uuid.NewString()), store.actorUID),
		{"iss": issuer.URL, "sub": "forged-user"},
		{"iss": "other", "actor.ate.dev": map[string]any{}},
	} {
		headers := http.Header{"Authorization": {"Bearer " + issuer.Token(t, claims)}, "X-User-Id": {"admin"}}
		_, err := provider.Authenticate(t.Context(), headers, nil)
		require.Error(t, err)
	}
	user, err := provider.Authenticate(t.Context(), http.Header{"X-User-Id": {"alice"}, "X-Agent-Name": {"team-a/agent"}}, nil)
	require.NoError(t, err)
	require.Equal(t, "alice", user.Principal().ID)
	require.Nil(t, user.Principal().RuntimeBinding)
}

func TestSharedHTTPAuthenticationBindsActorsAndPreservesUserMode(t *testing.T) {
	issuer := jwttest.New(t)
	verifier, err := substrate.NewActorJWTVerifier(t.Context(), issuer.URL, issuer.CAFile, substrate.RuntimeJWTAudience)
	require.NoError(t, err)
	store := newBinding()
	token := "Bearer " + issuer.Token(t, issuer.Claims("team-a", substrate.ActorName(store.session.Id), store.actorUID))
	for _, mode := range []struct {
		name      string
		users     auth.AuthProvider
		anonymous int
	}{
		{"insecure", &authimpl.InsecureAuthenticator{}, http.StatusOK},
		{"proxy", authimpl.NewProxyAuthenticator("sub"), http.StatusUnauthorized},
	} {
		t.Run(mode.name, func(t *testing.T) {
			provider := runtimeauth.NewProvider(mode.users, verifier, store, issuer.URL)
			handler := auth.AuthnMiddleware(provider)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				session, ok := auth.AuthSessionFrom(r.Context())
				require.True(t, ok)
				if r.Header.Get("Authorization") == token {
					require.Equal(t, auth.Principal{ID: auth.PrincipalID("substrate-actor", "team-a/actor-uid"), RuntimeBinding: &auth.RuntimeBinding{SessionID: store.session.Id, CreatorID: "owner"}}, session.Principal())
				}
				w.WriteHeader(http.StatusOK)
			}))
			for _, test := range []struct {
				token, share string
				status       int
			}{
				{token, "", http.StatusOK}, {token, "share", http.StatusUnauthorized}, {"", "", mode.anonymous},
			} {
				request := httptest.NewRequest(http.MethodPost, "/mcp?user_id=forged", nil)
				request.Header.Set("Authorization", test.token)
				request.Header.Set("X-User-Id", "forged")
				request.Header.Set("X-Agent-Name", "other/agent")
				request.Header.Set("X-Share-Token", test.share)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				require.Equal(t, test.status, response.Code)
			}
		})
	}
}

func TestActorUpstreamIdentityIsBoundAndDoesNotForwardBearer(t *testing.T) {
	issuer := jwttest.New(t)
	verifier, err := substrate.NewActorJWTVerifier(t.Context(), issuer.URL, issuer.CAFile, substrate.RuntimeJWTAudience)
	require.NoError(t, err)
	store := newBinding()
	provider := runtimeauth.NewProvider(&authimpl.InsecureAuthenticator{}, verifier, store, issuer.URL)
	identity, err := provider.Authenticate(t.Context(), http.Header{"Authorization": {"Bearer " + issuer.Token(t, issuer.Claims("team-a", substrate.ActorName(store.session.Id), store.actorUID))}}, nil)
	require.NoError(t, err)
	target := store.session.Id
	request := httptest.NewRequest(http.MethodPost, "http://runtime", nil)
	request.Header.Set("Authorization", "Bearer untrusted")
	require.NoError(t, provider.UpstreamAuth(request, identity, target))
	require.Empty(t, request.Header.Get("Authorization"))
	require.Equal(t, "owner", request.Header.Get("X-User-Id"))
	require.Error(t, provider.UpstreamAuth(request, identity, ""), "an Actor cannot dispatch to an unbound upstream")
	require.Error(t, provider.UpstreamAuth(request, identity, uuid.NewString()))
	store.actorUID = "replacement"
	require.Error(t, provider.UpstreamAuth(request, identity, target))
}

// delegatedStore is a bindingStore that also knows the Session's revision.
type delegatedStore struct {
	*bindingStore
	revision *database.RuntimeRevision
}

func (s *delegatedStore) GetRuntimeRevision(_ context.Context, revision string) (*database.RuntimeRevision, error) {
	if s.revision == nil || s.revision.Revision != revision {
		return nil, database.ErrNotFound
	}
	return s.revision, nil
}

// serviceAccountUsers authenticates every caller as one Kubernetes username, as TokenReview reports it.
type serviceAccountUsers struct {
	authimpl.InsecureAuthenticator
	username string
}

func (u *serviceAccountUsers) Authenticate(context.Context, http.Header, url.Values) (auth.Session, error) {
	return auth.NewCredentialSession(auth.Principal{ID: "kubernetes:test/" + u.username, Claims: map[string]any{"username": u.username}}, nil), nil
}

func TestDelegatedRuntimeActsForItsSessions(t *testing.T) {
	issuer := jwttest.New(t)
	verifier, err := substrate.NewActorJWTVerifier(t.Context(), issuer.URL, issuer.CAFile, substrate.RuntimeJWTAudience)
	require.NoError(t, err)
	newStore := func(delegationURL, account string) *delegatedStore {
		binding := newBinding()
		binding.actorUID = substrate.DelegatedRuntimeUID
		binding.session.PreparedRevision = "revision-1"
		return &delegatedStore{bindingStore: binding, revision: &database.RuntimeRevision{
			Revision: "revision-1", ActorTemplateAtespace: "team-a", DelegationURL: delegationURL, DelegationServiceAccount: account,
		}}
	}
	const runtime = "system:serviceaccount:runtime-ns:runtime"
	for _, tc := range []struct {
		name          string
		caller        string
		delegationURL string
		account       string
		kagentActor   bool
		deleted       bool
		wantAuthErr   bool
		wantCode      codes.Code
	}{
		{name: "its delegation ServiceAccount", caller: runtime, delegationURL: "http://runtime.example", account: "runtime-ns/runtime", wantCode: codes.OK},
		{name: "a deleted Session", caller: runtime, delegationURL: "http://runtime.example", account: "runtime-ns/runtime", deleted: true, wantCode: codes.NotFound},
		{name: "another ServiceAccount", caller: "system:serviceaccount:runtime-ns:other", delegationURL: "http://runtime.example", account: "runtime-ns/runtime", wantCode: codes.PermissionDenied},
		{name: "a revision kagent runs itself", caller: runtime, account: "runtime-ns/runtime", wantCode: codes.PermissionDenied},
		{name: "a revision naming no ServiceAccount", caller: runtime, delegationURL: "http://runtime.example", wantCode: codes.PermissionDenied},
		{name: "a Session of kagent's own actor", caller: runtime, delegationURL: "http://runtime.example", account: "runtime-ns/runtime", kagentActor: true, wantCode: codes.NotFound},
		{name: "a user", caller: "alice", delegationURL: "http://runtime.example", account: "runtime-ns/runtime", wantAuthErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(tc.delegationURL, tc.account)
			if tc.kagentActor {
				store.actorUID = "actor-uid"
			}
			sessionID := store.session.Id
			if tc.deleted {
				store.session = nil
			}
			provider := runtimeauth.NewProvider(&serviceAccountUsers{username: tc.caller}, verifier, store, issuer.URL)
			headers := http.Header{"Authorization": {"Bearer token"}, runtimeauth.DelegatedSessionHeader: {sessionID}}
			session, err := provider.Authenticate(t.Context(), headers, nil)
			if tc.wantAuthErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, sessionID, session.Principal().RuntimeBinding.SessionID)
			// The TaskStore resolves the binding exactly as it does for an actor.
			bound, err := runtimeauth.Session(auth.AuthSessionTo(t.Context(), session), store)
			require.Equal(t, tc.wantCode, status.Code(err), "%v", err)
			if tc.wantCode == codes.OK {
				require.Equal(t, sessionID, bound.Id)
				require.Equal(t, store.session.Creator, session.Principal().RuntimeBinding.CreatorID)
			}
		})
	}
}

func TestServiceAccountIs(t *testing.T) {
	require.True(t, runtimeauth.ServiceAccountIs("system:serviceaccount:ns:name", "ns/name"))
	require.False(t, runtimeauth.ServiceAccountIs("system:serviceaccount:ns:name", "ns/other"))
	require.False(t, runtimeauth.ServiceAccountIs("system:serviceaccount:ns:name", ""))
	require.False(t, runtimeauth.ServiceAccountIs("ns:name", "ns/name"))
}
