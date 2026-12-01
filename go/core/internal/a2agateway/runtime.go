package a2agateway

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	a2atype "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2aext"
	a2agrpc "github.com/a2aproject/a2a-go/v2/a2agrpc/v1"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	apia2a "github.com/kagent-dev/kagent/go/api/a2a"
	"github.com/kagent-dev/kagent/go/api/client"
	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	configv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/config/v1"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/substrate"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
)

// RuntimeDialer connects public gateway calls to the single root Actor used by
// the current v0 Session implementation. Replacing this component with a
// member-store-backed dialer is sufficient when runtime topology becomes
// explicit; the gateway handler does not depend on Actor naming or Atenet.
type RuntimeDialer struct {
	target        string
	transport     credentials.TransportCredentials
	authenticator auth.AuthProvider
	// revisions route a delegated Session's calls to the external A2A runtime its revision names.
	revisions revisionReader
}

// revisionReader loads a Session's pinned revision, which names its delegation URL.
type revisionReader interface {
	GetRuntimeRevision(context.Context, string) (*database.RuntimeRevision, error)
}

// WithRevisions forwards the calls of delegated Sessions to the external A2A runtime of their revision.
func (d *RuntimeDialer) WithRevisions(revisions revisionReader) {
	d.revisions = revisions
}

// NewRuntimeDialer configures private A2A gRPC calls through Substrate's
// shared Atenet router; ate-target-actor selects the Actor.
func NewRuntimeDialer(cfg *configv1.SubstrateConfig, authenticator auth.AuthProvider) (*RuntimeDialer, error) {
	target, transport, err := substrate.RouterTransport(cfg)
	if err != nil {
		return nil, err
	}
	return &RuntimeDialer{target: target, transport: transport, authenticator: authenticator}, nil
}

func (d *RuntimeDialer) Dial(ctx context.Context, session *apiv1.Session) (*a2aclient.Client, error) {
	if d.revisions != nil {
		revision, err := d.revisions.GetRuntimeRevision(ctx, session.GetPreparedRevision())
		if err != nil {
			return nil, fmt.Errorf("load Session revision: %w", err)
		}
		if revision.DelegationURL != "" {
			return d.dialDelegated(ctx, session, revision)
		}
	}
	targetActor, err := substrate.ActorTargetFromHost(session.GetA2AAuthority())
	if err != nil {
		return nil, err
	}
	return a2aclient.NewFromEndpoints(ctx, []*a2atype.AgentInterface{{
		URL:             d.target,
		ProtocolBinding: a2atype.TransportProtocolGRPC,
		ProtocolVersion: a2atype.Version,
	}},
		a2agrpc.WithGRPCTransport(
			grpc.WithTransportCredentials(d.transport),
			grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(client.DefaultGRPCMaxMessageSize), grpc.MaxCallSendMsgSize(client.DefaultGRPCMaxMessageSize)),
		),
		a2aclient.WithCallInterceptors(
			a2aext.NewClientPropagator(nil),
			&upstreamAuthInterceptor{authenticator: d.authenticator, session: session, targetActor: targetActor},
		),
	)
}

// dialDelegated connects to the Session's Agent at <baseURL>/agents/<namespace>/<name>/ on the external A2A runtime.
// The caller's credentials and the dispatch reservation travel as HTTP headers like on the private runtime call.
func (d *RuntimeDialer) dialDelegated(ctx context.Context, session *apiv1.Session, revision *database.RuntimeRevision) (*a2aclient.Client, error) {
	endpoint := &a2atype.AgentInterface{
		URL:             strings.TrimRight(revision.DelegationURL, "/") + "/agents/" + session.GetAgent().GetRef().GetNamespace() + "/" + session.GetAgent().GetRef().GetName() + "/",
		ProtocolBinding: a2atype.TransportProtocolJSONRPC,
		ProtocolVersion: a2atype.Version,
	}
	opts := []a2aclient.FactoryOption{
		a2aclient.WithJSONRPCTransport(&http.Client{}),
		// The gateway's own route tenant is namespace/name, which means nothing to the external runtime.
		a2aclient.WithConfig(a2aclient.Config{DisableTenantPropagation: true}),
		a2aclient.WithCallInterceptors(
			a2aext.NewClientPropagator(nil),
			&upstreamAuthInterceptor{authenticator: d.authenticator, session: session, delegated: true},
		),
	}
	// A runtime whose card says it doesn't stream gets a plain send for a streaming call, which the client makes only when it knows the card.
	if capabilities := revision.AgentCard.GetCapabilities(); capabilities != nil && capabilities.Streaming != nil && !*capabilities.Streaming {
		card := &a2atype.AgentCard{SupportedInterfaces: []*a2atype.AgentInterface{endpoint}, Capabilities: a2atype.AgentCapabilities{Streaming: false}}
		return a2aclient.NewFromCard(ctx, card, opts...)
	}
	return a2aclient.NewFromEndpoints(ctx, []*a2atype.AgentInterface{endpoint}, opts...)
}

// upstreamAuthInterceptor mirrors the current gateway's per-request auth
// forwarding. ServiceParams make the resulting headers transport-neutral: the
// A2A gRPC transport carries them as metadata to the private runtime.
type upstreamAuthInterceptor struct {
	a2aclient.PassthroughInterceptor
	authenticator auth.AuthProvider
	session       *apiv1.Session
	targetActor   string
	// delegated marks a call to an external runtime, which needs the Session's revision.
	delegated bool
}

func (u *upstreamAuthInterceptor) Before(ctx context.Context, req *a2aclient.Request) (context.Context, any, error) {
	httpRequest, err := http.NewRequestWithContext(auth.UpstreamMethodTo(ctx, req.Method), http.MethodPost, "http://"+req.BaseURL, nil)
	if err != nil {
		return ctx, nil, err
	}
	if session, ok := auth.AuthSessionFrom(ctx); ok {
		if err := u.authenticator.UpstreamAuth(httpRequest, session, u.session.GetId()); err != nil {
			return ctx, nil, err
		}
	}
	for key, values := range httpRequest.Header {
		for _, value := range values {
			req.ServiceParams.Append(key, value)
		}
	}
	if u.targetActor != "" {
		req.ServiceParams["ate-target-actor"] = []string{u.targetActor}
	}
	// An external runtime runs the Session from its revision, which kagent keeps while the Session exists.
	if u.delegated {
		req.ServiceParams[apia2a.RevisionHeader] = []string{u.session.GetPreparedRevision()}
	}
	return ctx, nil, nil
}
