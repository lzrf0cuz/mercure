// Copyright (c) Kévin Dunglas <kevin@dunglas.dev>, https://mercure.rocks
// Licensed under AGPL-3.0-only with the Mercure Library Exception, see COPYRIGHT.

// Package caddy provides a handler for Caddy Server (https://caddyserver.com/)
// allowing to transform any Caddy instance into a Mercure hub.
package caddy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/caddyserver/caddy/v2/caddyconfig/httpcaddyfile"
	"github.com/caddyserver/caddy/v2/modules/caddyevents"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
	"github.com/dunglas/mercure"
	"github.com/dustin/go-humanize"
)

const defaultHubURL = "/.well-known/mercure"

var (
	// AllowNoPublish allows not setting the publisher JWT, and then disable the publish endpoint.
	//
	// EXPERIMENTAL.
	//
	// It is usually set to true in the init() function of Go applications allowing to publish programmatically by
	// calling mercure.Publish() directly.
	AllowNoPublish bool //nolint:gochecknoglobals

	errMultipleUnnamedHubs = errors.New("only one unnamed Mercure hub is allowed per configuration; set a name for each additional hub")

	errCompatibility = errors.New("compatibility mode only supports protocol versions 7 and 8")

	errLegacyVerifiersNeedCompatibility = errors.New(`the "publisher_jwt", "subscriber_jwt", "publisher_jwks_url" and "subscriber_jwks_url" directives work only in compatibility mode, which relaxes access-token validation: move them into an "issuer" block for modern mode, or set "protocol_version_compatibility 8" to opt in explicitly`)

	// hubs is a list of registered Mercure hubs, the key is the top-most subroute.
	hubs        = make(map[caddy.Module]*hubInfo)   //nolint:gochecknoglobals
	unnamedHubs = make(map[*caddyhttp.App]*Mercure) //nolint:gochecknoglobals
	hubsMu      sync.Mutex                          //nolint:gochecknoglobals
)

// exitState is the state shared by the stop handling; hubsMu guards it.
var exitState = struct { //nolint:gochecknoglobals
	// exitedAt is the exit signal: the time the first hub saw Caddy's
	// "stopping" event for the process exit; zero until then.
	exitedAt time.Time

	// retiredHubs maps each module replaced by a config reload while it has
	// requests in flight to a channel closed once they have all ended.
	retiredHubs map[*Mercure]chan struct{}

	// exitWaitApps holds the HTTP apps that already have waitForRetiredHubs
	// registered as a stop hook.
	exitWaitApps map[*caddyhttp.App]struct{}
}{
	retiredHubs:  make(map[*Mercure]chan struct{}),
	exitWaitApps: make(map[*caddyhttp.App]struct{}),
}

type hubInfo struct {
	hub       *mercure.Hub
	transport mercure.Transport
	name      string
}

func init() { //nolint:gochecknoinits
	caddy.RegisterModule(&Mercure{})
	httpcaddyfile.RegisterHandlerDirective("mercure", parseCaddyfile)
	httpcaddyfile.RegisterDirectiveOrder("mercure", "after", "encode")
}

// FindHub finds the Mercure hub configured for the current route.
//
// EXPERIMENTAL.
func FindHub(modules []caddy.Module) *mercure.Hub {
	hubsMu.Lock()
	defer hubsMu.Unlock()

	for _, m := range modules {
		if info, ok := hubs[m]; ok {
			return info.hub
		}
	}

	if info := hubs[nil]; info != nil {
		return info.hub
	}

	return nil
}

type JWTConfig struct {
	Key string `json:"key,omitempty"`
	Alg string `json:"alg,omitempty"`
}

// IssuerConfig binds a trusted issuer to its per-role verification material.
type IssuerConfig struct {
	// Identifier is the exact token iss claim value (RFC 9068 §4).
	Identifier string `json:"identifier,omitempty"`

	// AuthorizationServer advertises this issuer in the hub's RFC 9728
	// protected resource metadata. Leave false for self-issued tokens.
	AuthorizationServer bool `json:"authorization_server,omitempty"`

	// Publisher verifies publisher tokens from this issuer.
	Publisher VerifierConfig `json:"publisher,omitzero"`

	// Subscriber verifies subscriber tokens from this issuer.
	Subscriber VerifierConfig `json:"subscriber,omitzero"`
}

// VerifierConfig configures how one role's tokens are verified: either a static
// key (JWT) or a JWK Set (JWKSURL). The two are mutually exclusive.
type VerifierConfig struct {
	// JWT is a static key and its signing algorithm.
	JWT JWTConfig `json:"jwt,omitzero"`

	// JWKSURL is a JWK Set URL (the RFC 8414 jwks_uri member).
	JWKSURL string `json:"jwks_uri,omitempty"`

	// JWKSAlgorithms pins the allowed JWS algorithms for the JWK Set path
	// (RFC 8725). Defaults to the hub's asymmetric allowlist when empty.
	JWKSAlgorithms []string `json:"jwks_algorithms,omitempty"`
}

// isSet reports whether the verifier declares any material.
func (v VerifierConfig) isSet() bool {
	return v.JWT.Key != "" || v.JWKSURL != ""
}

// Mercure implements a Mercure hub as a Caddy module. Mercure is a protocol allowing to push data updates to web browsers and other HTTP clients in a convenient, fast, reliable and battery-efficient way.
type Mercure struct {
	deprecatedTransport

	// Human-readable name for this hub, used in health check endpoints and metrics.
	Name string `json:"name,omitempty"`

	// Allow subscribers with no valid JWT.
	Anonymous bool `json:"anonymous,omitempty"`

	// Dispatch updates when subscriptions are created or terminated
	Subscriptions bool `json:"subscriptions,omitempty"`

	// Enable the prod-safe debugger UI at /.well-known/mercure/debug/.
	Debugger bool `json:"debugger,omitempty"`

	// Enable the insecure playground (implies debugger): mints an all-access
	// token prefilled in the UI and registers the /playground/ endpoints. Dev only.
	Playground bool `json:"playground,omitempty"`

	// Maximum duration before closing the connection, defaults to 600s, set to 0 to disable.
	WriteTimeout *caddy.Duration `json:"write_timeout,omitempty"`

	// Maximum drain duration on termination, overriding write_timeout. Defaults to 0 (disabled).
	DrainTimeout *caddy.Duration `json:"drain_timeout,omitempty"`

	// Maximum duration of a write to a subscriber, one update or queued updates joined up to 4 KiB, defaults to 5s.
	DispatchTimeout *caddy.Duration `json:"dispatch_timeout,omitempty"`

	// Frequency of the heartbeat, defaults to 40s.
	Heartbeat *caddy.Duration `json:"heartbeat,omitempty"`

	// Maximum duration of a single dispatch, disabled by default. Dispatch runs
	// detached from the publisher's request. Bolt and Local ignore it; the Redis
	// transport checks it between commands (rate limit, pool wait, retries) and
	// also cuts a command already sent to the server. On timeout the publisher
	// gets a 504, but the update may already be stored.
	PublishTimeout *caddy.Duration `json:"publish_timeout,omitempty"`

	// Maximum size in bytes of publish and subscribe request bodies;
	// larger requests are rejected with a 413 status code. Defaults to 1MiB,
	// set to 0 to disable the in-hub limit.
	MaxRequestBodySize *int64 `json:"max_request_body_size,omitempty"`

	// Per-instance concurrent stream limits. Zero disables an individual limit.
	SubscriptionLimits *mercure.SubscriptionLimits `json:"subscription_limits,omitempty"`

	// Issuers binds each trusted issuer (RFC 9068 §4) to its own verification
	// material, so key material is never pooled across issuers.
	Issuers []IssuerConfig `json:"issuers,omitempty"`

	// Deprecated: use Issuers. Static publisher key and signing algorithm,
	// mapped to a single implicit issuer (usable only in compatibility mode).
	PublisherJWT JWTConfig `json:"publisher_jwt,omitzero"`

	// Deprecated: use Issuers. Publisher JWK Set URL, mapped to a single
	// implicit issuer (usable only in compatibility mode).
	PublisherJWKSURL string `json:"publisher_jwks_url,omitempty"`

	// Deprecated: use Issuers. Static subscriber key and signing algorithm,
	// mapped to a single implicit issuer (usable only in compatibility mode).
	SubscriberJWT JWTConfig `json:"subscriber_jwt,omitzero"`

	// Deprecated: use Issuers. Subscriber JWK Set URL, mapped to a single
	// implicit issuer (usable only in compatibility mode).
	SubscriberJWKSURL string `json:"subscriber_jwks_url,omitempty"`

	// Bindings requiring a JWT claim to agree with an HTTP header, e.g. the "groups"
	// claim with the "Group-ID" header. Every applicable binding must hold. A missing,
	// empty or repeated bound header is answered with a 400, a bound claim of unusable type
	// with a 401, and an absent or mismatched claim with a 403. With on_missing allow, a
	// genuinely absent header or claim is skipped.
	ClaimHeaderBindings []ClaimHeaderBindingConfig `json:"require_claim_headers,omitempty"`

	// Bindings requiring a JWT claim to hold at least one of a fixed set of values, e.g.
	// the "groups" claim with "red" and "blue". Every applicable binding must hold:
	// a bound claim of unusable type is answered with a 401, and an absent claim or one
	// holding none of the values with a 403.
	ClaimValueBindings []ClaimValueBindingConfig `json:"require_claim_values,omitempty"`

	// Origins allowed to publish updates
	PublishOrigins []string `json:"publish_origins,omitempty"`

	// Allowed CORS origins.
	CORSOrigins []string `json:"cors_origins,omitempty"`

	// Request headers the CORS preflight allows in addition to Authorization,
	// Cache-Control, Last-Event-ID and the headers claim bindings read. Needs cors_origins.
	CORSAllowedHeaders []string `json:"cors_allowed_headers,omitempty"`

	// How long a browser may cache a CORS preflight response, sent as
	// Access-Control-Max-Age in whole seconds. Defaults to 12h. Set it to 0 to send
	// no header; a negative value or a non-zero one under 1s fails provisioning.
	// Needs cors_origins.
	CORSMaxAge *caddy.Duration `json:"cors_max_age,omitempty"`

	// Match cache budget in 100-byte units; nonpositive disables it.
	// Defaults to DefaultTopicMatcherStoreCacheSize.
	TopicMatcherCacheSize *int `json:"topic_matcher_cache_size,omitempty"`

	SubscriberListCacheSize *int `json:"subscriber_list_cache_size,omitempty"`

	// Per-subscriber out-channel capacity, which also bounds the pre-ready
	// queue; defaults to 1000. Each connected subscriber commits this many
	// update slots up front, so a large fleet may want it lower to cut memory.
	// 0 keeps the default; a positive value below 16 is rejected.
	SubscriberOutBuffer *int `json:"subscriber_out_buffer,omitempty"`

	// The name of the authorization cookie. Defaults to
	// "__Secure-mercure_access_token"; plain-HTTP deployments must configure a
	// prefix-less name.
	CookieName string `json:"cookie_name,omitempty"`

	// Public URLs the hub answers on. When set, a request whose origin (scheme
	// and host) is not listed is rejected with 421 Misdirected Request, pinning
	// the scheme too. Leave empty to rely on the site's own host matching; set
	// it for a catch-all site block that would otherwise let a client pick the
	// derived public URL.
	PublicURLs []string `json:"public_urls,omitempty"`

	// Pins the hub's OAuth 2.0 resource identifier (the `aud` value access
	// tokens must carry) to a single value. When unset, the hub derives it from
	// each request (the public URL the client contacted), so several public
	// URLs work without configuration; set it to force one canonical audience.
	ResourceIdentifier string `json:"resource_identifier,omitempty"`

	// The version of the Mercure protocol to be backward compatible with (versions 7 and 8 are supported)
	ProtocolVersionCompatibility int `json:"protocol_version_compatibility,omitempty"`

	// The transport configuration.
	TransportRaw json.RawMessage `json:"transport,omitempty" caddy:"namespace=http.handlers.mercure inline_key=name"` //nolint:tagalign

	hub *mercure.Hub
	// identityFn: see newIdentityFunc.
	identityFn    func(context.Context, mercure.VerifiedIdentity)
	logger        *slog.Logger
	cancel        context.CancelFunc
	unnamedHubApp *caddyhttp.App
	httpApp       *caddyhttp.App

	// requestsMu guards requests and retiring. Lock it before hubsMu.
	requestsMu sync.Mutex
	// requests is the number of ServeHTTP calls in flight.
	requests int
	// retiring is set when a config reload replaced m; see handleStopping.
	retiring bool
	// lastArrivalAfterExit is when the latest request reached m after the exit
	// signal had fired, or zero. Guarded by hubsMu.
	lastArrivalAfterExit time.Time
}

// CaddyModule returns the Caddy module information.
func (*Mercure) CaddyModule() caddy.ModuleInfo {
	return caddy.ModuleInfo{
		ID:  "http.handlers.mercure",
		New: func() caddy.Module { return new(Mercure) },
	}
}

type stoppingHandlerFunc func()

func (s stoppingHandlerFunc) Handle(_ context.Context, _ caddy.Event) error {
	s()

	return nil
}

//nolint:wrapcheck
func (m *Mercure) Provision(ctx caddy.Context) (err error) { //nolint:funlen,gocognit,gocyclo,maintidx
	m.logger = slog.New(mercure.NewSlogHandler(ctx.Slogger().Handler()))

	if err := m.populateJWTConfig(ctx); err != nil {
		return err
	}

	cacheSize := mercure.DefaultTopicMatcherStoreCacheSize
	if m.TopicMatcherCacheSize != nil {
		cacheSize = *m.TopicMatcherCacheSize
	}

	tms, err := mercure.NewTopicMatcherStore(cacheSize)
	if err != nil {
		return err
	}

	name := m.Name
	if name == "" {
		name = "default"
	}

	// This config's registry, for the hub's metrics and for bindTransportMetrics.
	metricsRegistry := ctx.GetMetricsRegistry()
	metrics := mercure.NewPrometheusMetricsForHub(metricsRegistry, name)

	ctx = ctx.WithValue(HubNameContextKey, name)
	ctx = ctx.WithValue(SubscriptionsContextKey, m.Subscriptions)
	ctx = ctx.WithValue(WriteTimeoutContextKey, m.WriteTimeout)

	if m.SubscriberListCacheSize == nil {
		ctx = ctx.WithValue(SubscriberListCacheSizeContextKey, mercure.DefaultSubscriberListCacheSize)
	} else {
		ctx = ctx.WithValue(SubscriberListCacheSizeContextKey, *m.SubscriberListCacheSize)
	}

	if err := m.checkLegacyVerifiers(); err != nil {
		return err
	}

	var transport mercure.Transport
	if transport, err = m.createTransportDeprecated(); err != nil {
		return err
	}

	if err := m.registerUnnamedHub(ctx); err != nil {
		return err
	}

	if transport == nil {
		var mod any
		if m.TransportRaw == nil {
			mod, err = ctx.LoadModuleByID("http.handlers.mercure.bolt", nil)
		} else {
			mod, err = ctx.LoadModule(m, "TransportRaw")
		}

		if err != nil {
			return err
		}

		transport = mod.(Transport).GetTransport()
	}

	if err := bindTransportMetrics(transport, metricsRegistry, m.logger); err != nil {
		return err
	}

	opts := []mercure.Option{
		mercure.WithLogger(m.logger),
		mercure.WithTopicMatcherStore(tms),
		mercure.WithTransport(transport),
		mercure.WithMetrics(metrics),
		mercure.WithCookieName(m.CookieName),
		mercure.WithClientIPFunc(clientIP),
	}

	if m.ResourceIdentifier != "" {
		opts = append(opts, mercure.WithResourceIdentifier(m.ResourceIdentifier))
	}

	if len(m.PublicURLs) > 0 {
		opts = append(opts, mercure.WithPublicURLs(m.PublicURLs))
	}

	if m.logger.Enabled(ctx, slog.LevelDebug) {
		opts = append(opts, mercure.WithDebug())
	}

	issuers, err := m.buildIssuers(ctx)
	if err != nil {
		return err
	}

	if len(issuers) > 0 {
		opts = append(opts, mercure.WithIssuers(issuers))
	}

	bindings, err := m.claimHeaderBindings()
	if err != nil {
		return err
	}

	valueBindings, err := m.claimValueBindings()
	if err != nil {
		return err
	}

	bindings = append(bindings, valueBindings...)
	m.identityFn = newIdentityFunc(bindingPlaceholders(m))

	if len(bindings) > 0 {
		opts = append(opts, mercure.WithClaimHeaderBindings(bindings...))
	}

	if m.Anonymous {
		opts = append(opts, mercure.WithAnonymous())
	}

	if m.Playground {
		opts = append(opts, mercure.WithPlayground())

		if fn := m.playgroundTokenFunc(); fn != nil {
			opts = append(opts, mercure.WithPlaygroundTokenFunc(fn))
		} else if m.logger.Enabled(ctx, slog.LevelInfo) {
			m.logger.LogAttrs(ctx, slog.LevelInfo, `Playground enabled without a symmetric signing key: the UI won't prefill a token. Paste one, or mint one with "caddy mercure-token".`)
		}
	}

	if m.Debugger {
		opts = append(opts, mercure.WithDebugger())
	}

	if m.Subscriptions {
		opts = append(opts, mercure.WithSubscriptions())
	}

	if d := m.WriteTimeout; d != nil {
		opts = append(opts, mercure.WithWriteTimeout(time.Duration(*d)))
	}

	if d := m.DrainTimeout; d != nil {
		opts = append(opts, mercure.WithDrainTimeout(time.Duration(*d)))
	}

	if d := m.DispatchTimeout; d != nil {
		opts = append(opts, mercure.WithDispatchTimeout(time.Duration(*d)))
	}

	if d := m.Heartbeat; d != nil {
		opts = append(opts, mercure.WithHeartbeat(time.Duration(*d)))
	}

	if m.SubscriptionLimits != nil {
		opts = append(opts, mercure.WithSubscriptionLimits(*m.SubscriptionLimits))
	}

	if d := m.PublishTimeout; d != nil {
		opts = append(opts, mercure.WithPublishTimeout(time.Duration(*d)))
	}

	if m.SubscriberOutBuffer != nil {
		opts = append(opts, mercure.WithSubscriberOutBuffer(*m.SubscriberOutBuffer))
	}

	if s := m.MaxRequestBodySize; s != nil {
		opts = append(opts, mercure.WithMaxRequestBodySize(*s))
	}

	if len(m.PublishOrigins) > 0 {
		opts = append(opts, mercure.WithPublishOrigins(m.PublishOrigins))
	}

	if len(m.CORSOrigins) > 0 {
		opts = append(opts, mercure.WithCORSOrigins(m.CORSOrigins))
	}

	if len(m.CORSAllowedHeaders) > 0 {
		opts = append(opts, mercure.WithCORSAllowedHeaders(m.CORSAllowedHeaders))
	}

	if d := m.CORSMaxAge; d != nil {
		opts = append(opts, mercure.WithCORSMaxAge(time.Duration(*d)))
	}

	if m.ProtocolVersionCompatibility != 0 {
		opts = append(opts, mercure.WithProtocolVersionCompatibility(m.ProtocolVersionCompatibility))
	}

	eventApp, err := ctx.App("events")
	if err != nil {
		return err
	}

	var c context.Context

	c, m.cancel = context.WithCancel(ctx)

	h, err := mercure.NewHub(c, opts...)
	if err != nil {
		return err
	}

	m.hub = h

	// Cancel during the event: waiting for Cleanup would deadlock with the server shutdown.
	if err := eventApp.(*caddyevents.App).On("stopping", stoppingHandlerFunc(func() {
		m.handleStopping(caddy.Exiting())
	})); err != nil {
		return err
	}

	if err := m.registerExitWait(ctx); err != nil {
		return err
	}

	info := &hubInfo{
		hub:       h,
		transport: transport,
		name:      name,
	}

	var found bool

	hubsMu.Lock()
	defer hubsMu.Unlock()

	for _, m := range ctx.Modules() {
		if _, ok := m.(*caddyhttp.Subroute); ok {
			hubs[m] = info
			found = true

			break
		}
	}

	if !found {
		hubs[nil] = info
	}

	return nil
}

func (m *Mercure) Cleanup() error {
	if m.cancel != nil {
		m.cancel()
	}

	hubsMu.Lock()
	defer hubsMu.Unlock()

	if unnamedHubs[m.unnamedHubApp] == m {
		delete(unnamedHubs, m.unnamedHubApp)
	}

	delete(exitState.exitWaitApps, m.httpApp)

	for k, info := range hubs {
		if info.hub == m.hub {
			delete(hubs, k)
		}
	}

	return m.cleanupTransportDeprecated()
}

func (m *Mercure) ServeHTTP(w http.ResponseWriter, r *http.Request, next caddyhttp.Handler) error {
	// The playground echo endpoints live at a root prefix (outside the reserved
	// hub namespace so their resources are valid topics), so forward them too,
	// but only when the playground is enabled, to avoid shadowing an operator's
	// own routes on a hub that never serves them.
	handled := strings.HasPrefix(r.URL.Path, defaultHubURL) ||
		r.URL.Path == mercure.ProtectedResourceMetadataPath ||
		(m.Playground && strings.HasPrefix(r.URL.Path, mercure.PlaygroundURLPrefix))
	if !handled {
		return next.ServeHTTP(w, r) //nolint:wrapcheck
	}

	// Resolve the public origin from Caddy's request placeholders, which report
	// the request's own Host and TLS state. Forwarded headers are honored only
	// from trusted_proxies: anyone else could point discovery at their origin.
	// The hub derives its RFC 9728 metadata from this origin and enforces
	// public_urls against it.
	repl := r.Context().Value(caddy.ReplacerCtxKey).(*caddy.Replacer) //nolint:forcetypeassert
	host, _ := repl.GetString("http.request.hostport")
	scheme, _ := repl.GetString("http.request.scheme")

	if trusted, _ := caddyhttp.GetVar(r.Context(), caddyhttp.TrustedProxyVarKey).(bool); trusted {
		scheme, host = forwardedOrigin(r.Header, scheme, host)
	}

	m.requestStarted()
	defer m.requestEnded()

	// Pass the origin out-of-band via the context, never by mutating r.URL: the
	// playground handler builds its rel="self" Link from r.URL.String(), which
	// must stay a relative path. Writing scheme/host onto r.URL would corrupt
	// that Link by turning it into an absolute URL.
	ctx := mercure.NewRequestOriginContext(r.Context(), scheme, host)
	ctx = mercure.NewVerifiedIdentityContext(ctx, m.identityFn)

	m.hub.ServeHTTP(w, r.WithContext(ctx))

	return nil
}

const bindingPlaceholderPrefix = "http.mercure.binding."

// bindingPlaceholders maps each bound claim to its placeholder name.
func bindingPlaceholders(m *Mercure) map[string]string {
	names := make(map[string]string, len(m.ClaimHeaderBindings)+len(m.ClaimValueBindings))

	for _, c := range m.ClaimHeaderBindings {
		names[c.Claim] = bindingPlaceholderPrefix + c.Claim
	}

	for _, c := range m.ClaimValueBindings {
		names[c.Claim] = bindingPlaceholderPrefix + c.Claim
	}

	return names
}

// newIdentityFunc returns the callback that sets the verified identity as request
// placeholders. The hub calls it only after verification and bindings, so the placeholders
// stay unset otherwise. It overwrites an earlier {http.auth.user.id} when the token has a
// sub, and never deletes one. For binding precedence, see docs/deployment/configuration.md.
func newIdentityFunc(bindingNames map[string]string) func(context.Context, mercure.VerifiedIdentity) {
	return func(ctx context.Context, id mercure.VerifiedIdentity) {
		repl, ok := ctx.Value(caddy.ReplacerCtxKey).(*caddy.Replacer)
		if !ok {
			return
		}

		if id.Subject != "" {
			repl.Set("http.auth.user.id", id.Subject)
		}

		if id.ClientID != "" {
			repl.Set("http.auth.user.client_id", id.ClientID)
		}

		if id.JWTID != "" {
			repl.Set("http.auth.user.jti", id.JWTID)
		}

		repl.Set("http.mercure.role", id.Role)

		for _, b := range id.Bindings {
			repl.Set(bindingNames[b.Claim], b.Value)
		}
	}
}

// forwardedOrigin overrides scheme and host with the X-Forwarded-Proto and
// X-Forwarded-Host headers set by a trusted proxy, ignoring malformed values.
func forwardedOrigin(h http.Header, scheme, host string) (string, string) {
	if p := strings.ToLower(firstHeaderValue(h, "X-Forwarded-Proto")); p == "http" || p == "https" {
		scheme = p
	}

	if fh := firstHeaderValue(h, "X-Forwarded-Host"); fh != "" {
		if u, err := url.Parse("//" + fh); err == nil && u.Host == fh {
			host = fh
		}
	}

	return scheme, host
}

func firstHeaderValue(h http.Header, name string) string {
	v, _, _ := strings.Cut(h.Get(name), ",")

	return strings.TrimSpace(v)
}

// UnmarshalCaddyfile sets up the handler from Caddyfile tokens.
//
//nolint:wrapcheck
func (m *Mercure) UnmarshalCaddyfile(d *caddyfile.Dispenser) (err error) { //nolint:maintidx,funlen,gocognit,gocyclo
	for d.Next() {
		for d.NextBlock(0) {
			switch d.Val() {
			case "name":
				if !d.NextArg() {
					return d.ArgErr()
				}

				m.Name = d.Val()

			case "anonymous":
				m.Anonymous = true

			case "playground":
				m.Playground = true

			case "debugger":
				m.Debugger = true

			case "subscriptions":
				m.Subscriptions = true

			case "write_timeout":
				if m.WriteTimeout, err = parseDurationParameter(d); err != nil {
					return err
				}

			case "drain_timeout":
				if m.DrainTimeout, err = parseDurationParameter(d); err != nil {
					return err
				}

				if *m.DrainTimeout < 0 {
					return d.Errf("drain_timeout must be >= 0, got %s", d.Val())
				}

			case "dispatch_timeout":
				if m.DispatchTimeout, err = parseDurationParameter(d); err != nil {
					return err
				}

			case "heartbeat":
				if m.Heartbeat, err = parseDurationParameter(d); err != nil {
					return err
				}

			case "subscription_limits":
				args := d.RemainingArgs()
				if len(args) != 3 {
					return d.ArgErr()
				}

				var limits [3]int

				for i, arg := range args {
					value, err := strconv.Atoi(arg)
					if err != nil || value < 0 {
						return d.Errf("invalid subscription limit %q", arg)
					}

					limits[i] = value
				}

				m.SubscriptionLimits = &mercure.SubscriptionLimits{Total: limits[0], PerToken: limits[1], PerClient: limits[2]}

			case "publish_timeout":
				if m.PublishTimeout, err = parseDurationParameter(d); err != nil {
					return err
				}

			case "max_request_body_size":
				if !d.NextArg() {
					return d.ArgErr()
				}

				size, err := humanize.ParseBytes(d.Val())
				if err != nil || size > math.MaxInt64 {
					return d.Errf("invalid max_request_body_size %q", d.Val())
				}

				s := int64(size)
				m.MaxRequestBodySize = &s

			case "publisher_jwks_url":
				if !d.NextArg() {
					return d.ArgErr()
				}

				m.PublisherJWKSURL = d.Val()

			case "publisher_jwt":
				if !d.NextArg() {
					return d.ArgErr()
				}

				m.PublisherJWT.Key = d.Val()
				if d.NextArg() {
					m.PublisherJWT.Alg = d.Val()
				}

			case "subscriber_jwks_url":
				if !d.NextArg() {
					return d.ArgErr()
				}

				m.SubscriberJWKSURL = d.Val()

			case "subscriber_jwt":
				if !d.NextArg() {
					return d.ArgErr()
				}

				m.SubscriberJWT.Key = d.Val()
				if d.NextArg() {
					m.SubscriberJWT.Alg = d.Val()
				}

			case "publish_origins":
				m.PublishOrigins = d.RemainingArgs()
				if len(m.PublishOrigins) == 0 {
					return d.ArgErr()
				}

			case "cors_origins":
				m.CORSOrigins = d.RemainingArgs()
				if len(m.CORSOrigins) == 0 {
					return d.ArgErr()
				}

			case "cors_allowed_headers":
				m.CORSAllowedHeaders = d.RemainingArgs()
				if len(m.CORSAllowedHeaders) == 0 {
					return d.ArgErr()
				}

			case "cors_max_age":
				if m.CORSMaxAge, err = parseDurationParameter(d); err != nil {
					return err
				}

				if d.NextArg() {
					return d.ArgErr()
				}

			case "transport":
				if !d.NextArg() {
					return d.ArgErr()
				}

				name := d.Val()
				modID := "http.handlers.mercure." + name

				unm, err := caddyfile.UnmarshalModule(d, modID)
				if err != nil {
					return err
				}

				t, ok := unm.(Transport)
				if !ok {
					return d.Errf(`module %s (%T) is not a supported transport implementation (requires "github.com/dunglas/mercure/caddy".Transport)`, modID, unm)
				}

				m.TransportRaw = caddyconfig.JSONModuleObject(t, "name", name, nil)

			case "transport_url":
				if !d.NextArg() {
					return d.ArgErr()
				}

				m.assignDeprecatedTransportURL(d.Val())

			case "topic_matcher_cache":
				if !d.NextArg() {
					return d.ArgErr()
				}

				size, err := strconv.Atoi(d.Val())
				if err != nil {
					return d.WrapErr(err)
				}

				m.TopicMatcherCacheSize = &size
			case "subscriber_list_cache_size":
				if !d.NextArg() {
					return d.ArgErr()
				}

				size, err := strconv.Atoi(d.Val())
				if err != nil {
					return d.WrapErr(err)
				}

				if size < 0 {
					return d.Errf("subscriber_list_cache_size must be >= 0, got %d", size)
				}

				m.SubscriberListCacheSize = &size

			case "subscriber_out_buffer":
				if !d.NextArg() {
					return d.ArgErr()
				}

				size, err := strconv.Atoi(d.Val())
				if err != nil {
					return d.WrapErr(err)
				}

				if size != 0 && size < mercure.MinSubscriberOutBuffer {
					return d.Errf("subscriber_out_buffer must be 0 (use the default) or at least %d, got %d", mercure.MinSubscriberOutBuffer, size)
				}

				m.SubscriberOutBuffer = &size

			case "cookie_name":
				if !d.NextArg() {
					return d.ArgErr()
				}

				m.CookieName = d.Val()

			case "public_urls":
				m.PublicURLs = d.RemainingArgs()
				if len(m.PublicURLs) == 0 {
					return d.ArgErr()
				}

			case "resource_identifier":
				if !d.NextArg() {
					return d.ArgErr()
				}

				m.ResourceIdentifier = d.Val()

			case "issuer":
				ic, err := parseIssuerBlock(d)
				if err != nil {
					return err
				}

				m.Issuers = append(m.Issuers, ic)

			case "protocol_version_compatibility":
				if !d.NextArg() {
					return d.ArgErr()
				}

				v, err := strconv.Atoi(d.Val())
				if err != nil {
					return d.WrapErr(err)
				}

				if v != 7 && v != 8 {
					return d.WrapErr(errCompatibility)
				}

				m.ProtocolVersionCompatibility = v

			case requireClaimHeader:
				cfg, err := parseRequireClaimHeader(d)
				if err != nil {
					return err
				}

				// NewHub rejects this too, but without a file:line.
				if cfg.CountSubscribers && slices.ContainsFunc(m.ClaimHeaderBindings, func(c ClaimHeaderBindingConfig) bool { return c.CountSubscribers }) {
					backToCountSubscribers(d)

					return directiveErr(requireClaimHeader, d.Errf("option %q may be set on only one binding", countSubscribers))
				}

				m.ClaimHeaderBindings = append(m.ClaimHeaderBindings, cfg)

			case requireClaimValue:
				cfg, err := parseRequireClaimValue(d)
				if err != nil {
					return err
				}

				m.ClaimValueBindings = append(m.ClaimValueBindings, cfg)

			default:
				// Fail loudly: silently ignoring a typo would disable whatever
				// the operator meant to configure, including the origin and
				// CORS allowlists.
				return d.Errf("unknown mercure directive %q", d.Val())
			}
		}
	}

	m.assignDeprecatedTransportURLForEnv()

	// Expand the playground's permissive dev defaults here, at Caddyfile-parse
	// time, so `caddy adapt` output reflects what the hub actually runs.
	m.applyPlaygroundDefaults()

	return nil
}

func (m *Mercure) registerUnnamedHub(ctx caddy.Context) error {
	if m.Name != "" {
		return nil
	}

	app, err := ctx.App("http")
	if err != nil {
		return fmt.Errorf("getting HTTP app: %w", err)
	}

	// App instances separate overlapping configurations during reload.
	httpApp := app.(*caddyhttp.App)

	hubsMu.Lock()
	defer hubsMu.Unlock()

	if unnamedHubs[httpApp] != nil {
		return errMultipleUnnamedHubs
	}

	unnamedHubs[httpApp] = m
	m.unnamedHubApp = httpApp

	return nil
}

// parseIssuerBlock parses an "issuer <identifier> { ... }" Caddyfile block.
func parseIssuerBlock(d *caddyfile.Dispenser) (IssuerConfig, error) {
	var ic IssuerConfig

	if !d.NextArg() {
		return ic, d.ArgErr() //nolint:wrapcheck
	}

	ic.Identifier = d.Val()

	for d.NextBlock(1) {
		switch d.Val() {
		case "authorization_server":
			ic.AuthorizationServer = true

		case "publisher":
			v, err := parseVerifierBlock(d)
			if err != nil {
				return ic, err
			}

			ic.Publisher = v

		case "subscriber":
			v, err := parseVerifierBlock(d)
			if err != nil {
				return ic, err
			}

			ic.Subscriber = v

		default:
			return ic, d.Errf("unknown issuer directive %q", d.Val()) //nolint:wrapcheck
		}
	}

	return ic, nil
}

// parseVerifierBlock parses a "publisher"/"subscriber" verifier subblock. The
// "jwt" and "jwks_uri" directives are mutually exclusive.
func parseVerifierBlock(d *caddyfile.Dispenser) (VerifierConfig, error) {
	var v VerifierConfig

	for d.NextBlock(2) {
		switch d.Val() {
		case "jwt":
			if v.JWKSURL != "" {
				return v, d.Err(`"jwt" and "jwks_uri" are mutually exclusive`) //nolint:wrapcheck
			}

			if !d.NextArg() {
				return v, d.ArgErr() //nolint:wrapcheck
			}

			v.JWT.Key = d.Val()
			if d.NextArg() {
				v.JWT.Alg = d.Val()
			}

		case "jwks_uri":
			if v.JWT.Key != "" {
				return v, d.Err(`"jwt" and "jwks_uri" are mutually exclusive`) //nolint:wrapcheck
			}

			if !d.NextArg() {
				return v, d.ArgErr() //nolint:wrapcheck
			}

			v.JWKSURL = d.Val()
			v.JWKSAlgorithms = d.RemainingArgs()

		default:
			return v, d.Errf("unknown verifier directive %q", d.Val()) //nolint:wrapcheck
		}
	}

	return v, nil
}

// pemMarker opens a PEM block, possibly after a preamble such as OpenSSL's
// "Bag Attributes". Here it only decides which algorithm defaults apply;
// pairing such a key with HMAC is refused by the verifier
// (mercure.ErrPEMKeyHMACAlgorithm).
const pemMarker = "-----BEGIN"

// defaultJWTAlgorithm is assumed for a raw shared secret whose algorithm is not
// stated. A PEM-encoded key gets no default (see normalizeJWT).
const defaultJWTAlgorithm = "HS256"

var (
	errPEMKeyMissingAlgorithm = errors.New("the JWT key is PEM-encoded, so its signing algorithm must be set explicitly (for example RS256, ES256 or EdDSA)")
	// Signing-side counterpart of mercure.ErrPEMKeyHMACAlgorithm: the token
	// command parses a private key, which never reaches a verifier.
	errPEMKeyHMACAlgorithm = errors.New("the JWT key is PEM-encoded but an HMAC algorithm would use the public key as a shared secret, letting anyone holding it forge tokens")
)

// normalizeJWT applies Caddy placeholder replacement to a static-key verifier
// and defaults its algorithm to HS256 for a raw secret. It is a no-op when a
// JWK Set URL is used or no key is configured. A PEM-encoded key gets no
// default, which would make the verifier cite an algorithm the operator never
// wrote.
func normalizeJWT(repl *caddy.Replacer, c *JWTConfig, jwksURL, role string) error {
	if jwksURL != "" {
		return nil
	}

	c.Key = repl.ReplaceKnown(c.Key, "")
	if c.Key == "" {
		return nil
	}

	c.Alg = repl.ReplaceKnown(c.Alg, "")

	if strings.Contains(c.Key, pemMarker) {
		if c.Alg == "" {
			return fmt.Errorf("%s: %w", role, errPEMKeyMissingAlgorithm)
		}

		return nil
	}

	if c.Alg == "" {
		c.Alg = defaultJWTAlgorithm
	}

	return nil
}

// applyPlaygroundDefaults fills in the permissive dev settings the insecure
// playground needs so the `playground` directive alone (plus signing keys) yields
// a hub fully usable from the built-in UI: anonymous subscriptions and the
// subscriptions API are forced on (a Caddyfile boolean directive has no "off"
// form anyway), while the cookie name and CORS/publish origins are only
// defaulted when the operator left them unset, so an explicit setting there
// always wins.
//
// INSECURE: never enable playground in production.
func (m *Mercure) applyPlaygroundDefaults() {
	if !m.Playground {
		return
	}

	m.Anonymous = true
	m.Subscriptions = true

	if m.CookieName == "" {
		m.CookieName = "mercure_access_token"
	}

	if m.CORSOrigins == nil {
		m.CORSOrigins = []string{"*"}
	}

	if m.PublishOrigins == nil {
		m.PublishOrigins = []string{"*"}
	}

	// Stopping a local hub shouldn't wait for every subscriber's write deadline
	if m.DrainTimeout == nil {
		drainTimeout := caddy.Duration(time.Second)
		m.DrainTimeout = &drainTimeout
	}
}

var errMissingVerifier = errors.New("a JWT key or the URL of a JWK Set must be provided")

func (m *Mercure) populateJWTConfig(ctx caddy.Context) error {
	repl := caddy.NewReplacer()

	if err := normalizeJWT(repl, &m.PublisherJWT, m.PublisherJWKSURL, "publisher"); err != nil {
		return err
	}

	if err := normalizeJWT(repl, &m.SubscriberJWT, m.SubscriberJWKSURL, "subscriber"); err != nil {
		return err
	}

	hasPublisher := m.PublisherJWT.Key != "" || m.PublisherJWKSURL != ""
	hasSubscriber := m.SubscriberJWT.Key != "" || m.SubscriberJWKSURL != ""

	for i := range m.Issuers {
		iss := &m.Issuers[i]

		if err := normalizeJWT(repl, &iss.Publisher.JWT, iss.Publisher.JWKSURL, "publisher"); err != nil {
			return fmt.Errorf("issuer %q: %w", iss.Identifier, err)
		}

		if err := normalizeJWT(repl, &iss.Subscriber.JWT, iss.Subscriber.JWKSURL, "subscriber"); err != nil {
			return fmt.Errorf("issuer %q: %w", iss.Identifier, err)
		}

		if iss.Publisher.isSet() {
			hasPublisher = true
		}

		if iss.Subscriber.isSet() {
			hasSubscriber = true
		}
	}

	// Convenience: a `playground` hub with nothing configured at all (the
	// quickstart's MERCURE_EXTRA_DIRECTIVES=playground, no JWT key env vars)
	// still needs a key to sign and verify its own prefilled token. Default the
	// sole issuer's key rather than guessing among several.
	//
	// INSECURE: only ever applies to the insecure playground.
	if m.Playground && !hasPublisher && !hasSubscriber && len(m.Issuers) == 1 {
		key := JWTConfig{Key: devKeyFallback, Alg: defaultJWTAlgorithm}
		m.Issuers[0].Publisher.JWT = key
		m.Issuers[0].Subscriber.JWT = key
		hasPublisher, hasSubscriber = true, true

		if m.logger.Enabled(ctx, slog.LevelInfo) {
			m.logger.LogAttrs(ctx, slog.LevelInfo, "Playground enabled with no JWT key configured: defaulting to the well-known dev secret. Never do this in production.")
		}
	}

	if !m.Playground {
		m.warnAboutWellKnownKeys(ctx)
	}

	if !hasPublisher && !AllowNoPublish {
		return fmt.Errorf("publishers: %w", errMissingVerifier)
	}

	if !hasSubscriber && !m.Anonymous {
		return fmt.Errorf("subscribers: %w", errMissingVerifier)
	}

	return nil
}

// warnAboutWellKnownKeys flags the development secrets outside the playground:
// they are published, so anyone can forge tokens the hub accepts.
func (m *Mercure) warnAboutWellKnownKeys(ctx context.Context) {
	keys := map[string]string{"publisher": m.PublisherJWT.Key, "subscriber": m.SubscriberJWT.Key}
	for _, iss := range m.Issuers {
		keys["issuer "+iss.Identifier+" publisher"] = iss.Publisher.JWT.Key
		keys["issuer "+iss.Identifier+" subscriber"] = iss.Subscriber.JWT.Key
	}

	for role, key := range keys {
		if (key == devKeyFallback || key == "!ChangeMe!") && m.logger.Enabled(ctx, slog.LevelWarn) {
			m.logger.LogAttrs(ctx, slog.LevelWarn, "The JWT key is a development secret published in the documentation: anyone can forge tokens with it. Generate a random key.", slog.String("role", role))
		}
	}
}

// buildVerifier turns a configured VerifierConfig into a mercure.Verifier. A
// JWK Set URL takes precedence over a static key. It is only called for a
// VerifierConfig that isSet reports as configured.
func (m *Mercure) buildVerifier(ctx context.Context, c VerifierConfig, role string) (mercure.Verifier, error) { //nolint:ireturn
	if c.JWKSURL != "" {
		k, err := newJWKSetKeyfunc(ctx, m.logger, c.JWKSURL)
		if err != nil {
			return nil, fmt.Errorf("failed to retrieve %s JWK Set: %w", role, err)
		}

		return mercure.KeyFunc{Keyfunc: k.Keyfunc, Algorithms: c.JWKSAlgorithms}, nil
	}

	return mercure.Static{Key: []byte(c.JWT.Key), Algorithm: c.JWT.Alg}, nil
}

// buildIssuer builds one mercure.Issuer, skipping the verifier for an
// unconfigured role.
func (m *Mercure) buildIssuer(ctx context.Context, id string, authServer bool, pub, sub VerifierConfig) (mercure.Issuer, error) {
	issuer := mercure.Issuer{Identifier: id, AuthorizationServer: authServer}

	if pub.isSet() {
		v, err := m.buildVerifier(ctx, pub, "publisher")
		if err != nil {
			return issuer, err
		}

		issuer.Publisher = v
	}

	if sub.isSet() {
		v, err := m.buildVerifier(ctx, sub, "subscriber")
		if err != nil {
			return issuer, err
		}

		issuer.Subscriber = v
	}

	return issuer, nil
}

// legacyVerifiers returns the publisher and subscriber verifiers configured
// through the deprecated top-level directives (the single implicit issuer).
func (m *Mercure) legacyVerifiers() (VerifierConfig, VerifierConfig) {
	return VerifierConfig{JWT: m.PublisherJWT, JWKSURL: m.PublisherJWKSURL},
		VerifierConfig{JWT: m.SubscriberJWT, JWKSURL: m.SubscriberJWKSURL}
}

// hasLegacyVerifiers reports whether any deprecated top-level JWT directive is set.
func (m *Mercure) hasLegacyVerifiers() bool {
	pub, sub := m.legacyVerifiers()

	return pub.isSet() || sub.isSet()
}

// checkLegacyVerifiers refuses the deprecated top-level JWT directives unless
// compatibility mode was asked for by name. They map to an implicit issuer with
// no identifier, which only that mode accepts, and turning it on does more than
// accept the legacy token format: it also drops the required exp, the audience
// check, the at+jwt typ check and the verified-issuer check, and it re-accepts
// the access token in the URL query string. Losing those should be a decision
// the operator wrote down, not something a leftover directive switches on.
func (m *Mercure) checkLegacyVerifiers() error {
	if m.ProtocolVersionCompatibility != 0 || !m.hasLegacyVerifiers() {
		return nil
	}

	return errLegacyVerifiersNeedCompatibility
}

// buildIssuers assembles the hub's issuer bindings from the explicit issuer
// blocks and the deprecated top-level directives (a single implicit issuer).
func (m *Mercure) buildIssuers(ctx context.Context) ([]mercure.Issuer, error) {
	issuers := make([]mercure.Issuer, 0, len(m.Issuers)+1)

	for _, ic := range m.Issuers {
		issuer, err := m.buildIssuer(ctx, ic.Identifier, ic.AuthorizationServer, ic.Publisher, ic.Subscriber)
		if err != nil {
			return nil, err
		}

		issuers = append(issuers, issuer)
	}

	legacyPub, legacySub := m.legacyVerifiers()

	if legacyPub.isSet() || legacySub.isSet() {
		issuer, err := m.buildIssuer(ctx, "", false, legacyPub, legacySub)
		if err != nil {
			return nil, err
		}

		issuers = append(issuers, issuer)
	}

	return issuers, nil
}

// isHMACSigningKey reports whether c is a static symmetric (HMAC) key the hub
// can sign with, not just verify: a raw secret with an HS* (or empty → HS256)
// algorithm. A PEM key is asymmetric — only its public half is configured here —
// so it can verify but never sign locally.
func isHMACSigningKey(c JWTConfig) bool {
	if c.Key == "" || strings.Contains(c.Key, pemMarker) {
		return false
	}

	return c.Alg == "" || strings.HasPrefix(c.Alg, "HS")
}

// playgroundSigningKey picks the issuer whose token the debugger UI prefills: the first
// one whose subscriber verifier is a static HMAC secret. pub reports whether the
// same issuer's publisher uses that same secret, so a single token can carry
// both the subscribe and publish grants.
func (m *Mercure) playgroundSigningKey() (id string, sub JWTConfig, pub, ok bool) {
	pick := func(identifier string, p, s VerifierConfig) bool {
		if s.JWKSURL != "" || !isHMACSigningKey(s.JWT) {
			return false
		}

		id, sub = identifier, s.JWT
		pub = p.JWKSURL == "" && isHMACSigningKey(p.JWT) && p.JWT.Key == s.JWT.Key

		return true
	}

	for i := range m.Issuers {
		ic := &m.Issuers[i]
		if pick(ic.Identifier, ic.Publisher, ic.Subscriber) {
			return id, sub, pub, true
		}
	}

	if lp, ls := m.legacyVerifiers(); pick("", lp, ls) {
		return id, sub, pub, true
	}

	return "", JWTConfig{}, false, false
}

// playgroundTokenFunc returns the per-request minter wired into the debugger UI, or
// nil when the hub has no symmetric key to sign a token with. The aud is filled per
// request by the hub (the resource identifier it derived), so the token is valid
// on whatever public URL the playground answers on.
//
// INSECURE + EXPERIMENTAL: the minted token grants publish and subscribe on
// every topic. Not covered by the backward compatibility promise.
func (m *Mercure) playgroundTokenFunc() func(string) (string, error) {
	id, sub, pub, ok := m.playgroundSigningKey()
	if !ok {
		return nil
	}

	return func(resourceIdentifier string) (string, error) {
		p := tokenParams{
			iss:       id,
			aud:       resourceIdentifier,
			key:       sub.Key,
			alg:       sub.Alg,
			exp:       devExp,
			subscribe: []string{"*"},
			payload:   `{"playground":true}`,
		}
		if pub {
			p.publish = []string{"*"}
		}

		signed, _, _, err := mint(p)

		return signed, err
	}
}

var (
	errInvalidJWKSetFileHost = errors.New(`file:// JWK Set URL host must be empty or "localhost"`)
	errRelativeJWKSetFile    = errors.New("file: JWK Set URL must name an absolute path")
	errEmptyJWKSet           = errors.New("the JWK Set holds no key that could be decoded")
	errJWKSetRedirect        = errors.New("refusing to follow JWK Set redirect")
)

func refuseJWKSetRedirect(req *http.Request, _ []*http.Request) error {
	return fmt.Errorf("%w to %s: configure the final URL as jwks_uri", errJWKSetRedirect, req.URL.Redacted())
}

// jwksHTTPFetchTimeout bounds an HTTP(S) JWK Set's first fetch, made once per
// verifier at config load, and each scheduled refresh, so a slow or
// blackholing JWKS endpoint cannot hang the Caddy config load. The verifiers'
// first fetches run one after another, so a config load can wait this long
// for each of them. It does not bound an unknown-kid refetch (see
// jwksOverride).
const jwksHTTPFetchTimeout = 10 * time.Second

// checkJWKSetFileURL accepts only file:///absolute/path, with the host empty
// or "localhost".
func checkJWKSetFileURL(u *url.URL, rawURL string) error {
	if u.Host != "" && u.Host != "localhost" {
		return fmt.Errorf("%w, got %q in %q; the supported form is file:///absolute/path", errInvalidJWKSetFileHost, u.Host, rawURL)
	}

	if !path.IsAbs(u.Path) {
		return fmt.Errorf("%w, got %q; the supported form is file:///absolute/path", errRelativeJWKSetFile, rawURL)
	}

	return nil
}

// newJWKSetKeyfunc builds a Keyfunc from a JWK Set URL. Failed background
// refreshes are logged through logger.
//
// file:// URLs point to a local JSON file containing a JWK Set; the file is
// read once at provision time, so rotating the keys requires a forced Caddy
// config reload. Other URLs are forwarded to keyfunc.NewDefaultOverrideCtx
// with jwksOverride, which handles HTTP(S) and rejects unsupported schemes.
// HTTP(S) resources are fetched and refreshed using a client that refuses
// redirects, so a trusted JWK Set endpoint cannot redirect requests to other
// services.
//
// A hub whose key set is empty would start and then reject every token, so
// Provision fails instead. jwksOverride turns a failed first HTTP(S) fetch
// into an error, and checkJWKSetHasKeys rejects a set that decoded to no key
// (also for file://, which is read only once). The failure conditions are
// listed in the JWKS section of docs/deployment/configuration.md.
//
// Because the fetch runs during Provision, before any listener starts, a JWK
// Set served by this same Caddy config cannot be loaded at startup, and caddy
// validate needs network access to the URL.
//
// The errors returned here name the URL as configured (keyfunc's do), so a
// JWK Set URL must not carry credentials.
//
//nolint:ireturn
func newJWKSetKeyfunc(ctx context.Context, logger *slog.Logger, rawURL string) (keyfunc.Keyfunc, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid JWK Set URL: %w", err)
	}

	if u.Scheme == "file" {
		if err := checkJWKSetFileURL(u, rawURL); err != nil {
			return nil, err
		}

		b, err := os.ReadFile(u.Path)
		if err != nil {
			return nil, fmt.Errorf("failed to read JWK Set file %q: %w", u.Path, err)
		}

		k, err := keyfunc.NewJWKSetJSON(b)
		if err != nil {
			return nil, fmt.Errorf("failed to parse JWK Set file %q: %w", u.Path, err)
		}

		if err := checkJWKSetHasKeys(ctx, k, u.Path); err != nil {
			return nil, err
		}

		return k, nil
	}

	// ctx outlives the call: keyfunc ends its refresh goroutine when ctx is
	// done. HTTPTimeout, not ctx, bounds the first fetch.
	k, err := keyfunc.NewDefaultOverrideCtx(ctx, []string{rawURL}, jwksOverride(logger, u))
	if err != nil {
		// keyfunc's error names the URL.
		return nil, fmt.Errorf("failed to load JWK Set: %w", err)
	}

	// Nothing else names the URL here, so this error does.
	if err := checkJWKSetHasKeys(ctx, k, rawURL); err != nil {
		return nil, err
	}

	return k, nil
}

// checkJWKSetHasKeys fails when the loaded set holds no key jwkset could
// decode. Such a set can still hold keys unable to verify a token (e.g. only
// X25519 keys, or only oct keys under the asymmetric allowlist); this check
// does not look at that. Over HTTP, jwkset replaces the store with whatever
// the answer decoded to and skips keys of an unsupported type, so a
// well-formed answer can leave it empty. A file:// set containing any
// unsupported key is rejected as a whole by keyfunc.NewJWKSetJSON instead.
func checkJWKSetHasKeys(ctx context.Context, k keyfunc.Keyfunc, source string) error {
	keys, err := k.Storage().KeyReadAll(ctx)
	if err != nil {
		return fmt.Errorf("failed to read JWK Set from %q: %w", source, err)
	}

	if len(keys) == 0 {
		return fmt.Errorf("%w: %q", errEmptyJWKSet, source)
	}

	return nil
}

// jwksOverride returns the keyfunc settings for the HTTP(S) JWK Set at u. A
// failed first fetch is an error. Requests refuse redirects. The first fetch
// and each scheduled refresh are bounded by jwksHTTPFetchTimeout, and the set
// is refreshed every 5 minutes instead of keyfunc's 1-hour default.
//
// A failed refresh keeps the last good set and is logged through logger at
// Error, with the URL, because a status or decoding error does not name it.
//
// A token with an unknown kid also triggers a refetch, at most one every 5
// minutes. It runs in the request, bounded by keyfunc's RateLimitWaitMax
// (1 minute, rate-limit wait included), not by jwksHTTPFetchTimeout.
func jwksOverride(logger *slog.Logger, u *url.URL) keyfunc.Override {
	failFast := false

	return keyfunc.Override{
		Client:                    &http.Client{CheckRedirect: refuseJWKSetRedirect},
		NoErrorReturnFirstHTTPReq: &failFast,
		HTTPTimeout:               jwksHTTPFetchTimeout,
		RefreshInterval:           5 * time.Minute,
		// keyfunc passes the URL as configured, so log u redacted instead.
		RefreshErrorHandlerFunc: func(string) func(context.Context, error) {
			return func(ctx context.Context, err error) {
				// A refresh cancelled by a config unload is not a failure; a deadline means it timed out, which is.
				if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
					return
				}

				if logger.Enabled(ctx, slog.LevelError) {
					logger.LogAttrs(ctx, slog.LevelError, "Failed to refresh the JWK Set; the last good set stays in use", slog.String("jwks_url", u.Redacted()), slog.Any("error", err))
				}
			}
		},
	}
}

// parseCaddyfile unmarshals tokens from h into a new Middleware.
func parseCaddyfile(h httpcaddyfile.Helper) (caddyhttp.MiddlewareHandler, error) { //nolint:ireturn
	m := new(Mercure)

	return m, m.UnmarshalCaddyfile(h.Dispenser)
}

// logDrainWait tells why the process may not exit right away: without a drain, subscribers keep their connection until
// their write deadline.
func (m *Mercure) logDrainWait(ctx context.Context) {
	writeTimeout := mercure.DefaultWriteTimeout
	if m.WriteTimeout != nil {
		writeTimeout = time.Duration(*m.WriteTimeout)
	}

	if writeTimeout == 0 || !m.logger.Enabled(ctx, slog.LevelInfo) {
		return
	}

	m.logger.LogAttrs(ctx, slog.LevelInfo, "Open subscriber connections close at their write deadline: set drain_timeout to stop sooner, or interrupt again to force quit", slog.Duration("write_timeout", writeTimeout))
}

// handleStopping handles Caddy's "stopping" event, which fires both when the
// process exits and when a config reload replaces this configuration; exiting
// tells the two apart. An exit fires it only for the running configuration, so
// a hub replaced earlier by a reload while it had requests in flight is
// retired instead.
func (m *Mercure) handleStopping(exiting bool) {
	if exiting {
		fireExitSignal()

		if shouldDrainOnStopping(exiting, m.DrainTimeout) {
			m.hub.Drain()

			return
		}

		m.logDrainWait(context.Background())
		m.cancel()

		return
	}

	m.cancel()

	// With write_timeout 0, cancel has already closed the subscribers.
	if hasDrainTimeout(m.DrainTimeout) && (m.WriteTimeout == nil || *m.WriteTimeout != 0) {
		m.retire()
	}
}

// shouldDrainOnStopping reports whether to drain; "stopping" also fires on config reloads, which must not drain.
func shouldDrainOnStopping(exiting bool, drainTimeout *caddy.Duration) bool {
	return exiting && hasDrainTimeout(drainTimeout)
}

func hasDrainTimeout(drainTimeout *caddy.Duration) bool {
	return drainTimeout != nil && time.Duration(*drainTimeout) != 0
}

// retire marks m as replaced by a config reload. It stays in retiredHubs for
// as long as it has requests in flight, including ones its server accepts
// after the reload.
func (m *Mercure) retire() {
	m.requestsMu.Lock()
	defer m.requestsMu.Unlock()

	m.retiring = true
	if m.requests > 0 {
		addRetiredHub(m)
	}
}

func (m *Mercure) requestStarted() {
	m.requestsMu.Lock()
	defer m.requestsMu.Unlock()

	m.requests++

	switch {
	case !m.retiring:
		// Not replaced by a reload: nothing to track.
	case m.requests == 1:
		addRetiredHub(m)
	default:
		noteArrival(m)
	}
}

func (m *Mercure) requestEnded() {
	m.requestsMu.Lock()
	defer m.requestsMu.Unlock()

	m.requests--
	if m.retiring && m.requests == 0 {
		hubsMu.Lock()
		defer hubsMu.Unlock()

		close(exitState.retiredHubs[m])
		delete(exitState.retiredHubs, m)
	}
}

// addRetiredHub adds m to retiredHubs, and drains it if the process is
// already exiting. The caller holds m.requestsMu.
func addRetiredHub(m *Mercure) {
	hubsMu.Lock()
	defer hubsMu.Unlock()

	exitState.retiredHubs[m] = make(chan struct{})

	if !exitState.exitedAt.IsZero() {
		m.lastArrivalAfterExit = time.Now()
		m.hub.Drain()
	}
}

// noteArrival records a request reaching retired hub m after the exit signal;
// the caller holds m.requestsMu.
func noteArrival(m *Mercure) {
	hubsMu.Lock()
	defer hubsMu.Unlock()

	if !exitState.exitedAt.IsZero() {
		m.lastArrivalAfterExit = time.Now()
	}
}

// fireExitSignal records that the process is exiting and drains the retired
// hubs; later calls do nothing.
func fireExitSignal() {
	hubsMu.Lock()
	defer hubsMu.Unlock()

	if !exitState.exitedAt.IsZero() {
		return
	}

	exitState.exitedAt = time.Now()

	for m := range exitState.retiredHubs {
		m.hub.Drain()
	}
}

// registerExitWait registers waitForRetiredHubs as a stop hook of one server
// of the HTTP app that m belongs to, once per configuration. On a process exit
// Caddy runs the stop hooks once every server has shut down or the stop's
// grace_period has ended, so one server is enough.
func (m *Mercure) registerExitWait(ctx caddy.Context) error {
	app, err := ctx.App("http")
	if err != nil {
		return fmt.Errorf("getting HTTP app: %w", err)
	}

	httpApp := app.(*caddyhttp.App)

	hubsMu.Lock()
	defer hubsMu.Unlock()

	m.httpApp = httpApp

	if _, ok := exitState.exitWaitApps[httpApp]; ok {
		return nil
	}

	for _, srv := range httpApp.Servers {
		srv.RegisterOnStop(waitForRetiredHubs)

		exitState.exitWaitApps[httpApp] = struct{}{}

		return nil
	}

	return nil
}

// waitForRetiredHubs is the stop hook that registerExitWait registers. It
// waits until no retired hub has a request in flight, bounded per hub by
// nextRetiredHub's deadline and by ctx, and returns an error if ctx ends
// first. On a reload it returns at once.
//
// On an exit Caddy runs it after the servers have shut down and before Caddy
// cleans up the configuration's modules. That cleanup closes the transport and
// so every subscriber on it, including those of the retired hubs.
func waitForRetiredHubs(ctx context.Context) error {
	for {
		idle, deadline, ok := nextRetiredHub(time.Now())
		if !ok {
			return nil
		}

		timer := time.NewTimer(time.Until(deadline))

		select {
		case <-idle:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()

			return fmt.Errorf("waiting for the requests of hubs replaced by a reload: %w", context.Cause(ctx))
		}

		timer.Stop()
	}
}

// nextRetiredHub picks a retired hub to wait for while exiting. It returns the
// channel that closes once that hub has no request in flight, and the hub's
// deadline. The deadline is the end of its drain_timeout, counted from the
// later of the exit signal and the hub's latest request arrival after the exit
// signal. The third result is false when no exit is under way or no retired hub
// has a deadline after now.
func nextRetiredHub(now time.Time) (<-chan struct{}, time.Time, bool) {
	hubsMu.Lock()
	defer hubsMu.Unlock()

	if exitState.exitedAt.IsZero() {
		return nil, time.Time{}, false
	}

	for m, idle := range exitState.retiredHubs {
		// A request that arrives after the exit signal is drained relative to
		// its arrival, not to the exit signal.
		from := exitState.exitedAt
		if m.lastArrivalAfterExit.After(from) {
			from = m.lastArrivalAfterExit
		}

		if deadline := from.Add(time.Duration(*m.DrainTimeout)); deadline.After(now) {
			return idle, deadline, true
		}
	}

	return nil, time.Time{}, false
}

func parseDurationParameter(d *caddyfile.Dispenser) (*caddy.Duration, error) {
	if !d.NextArg() {
		return nil, d.ArgErr() //nolint:wrapcheck
	}

	du, err := caddy.ParseDuration(d.Val())
	if err != nil {
		return nil, d.WrapErr(err) //nolint:wrapcheck
	}

	cd := caddy.Duration(du)

	return &cd, nil
}

// Interface guards.
var (
	_ caddy.Provisioner           = (*Mercure)(nil)
	_ caddy.CleanerUpper          = (*Mercure)(nil)
	_ caddyhttp.MiddlewareHandler = (*Mercure)(nil)
	_ caddyfile.Unmarshaler       = (*Mercure)(nil)
)

// clientIP returns the client IP resolved by Caddy, which honors trusted_proxies.
func clientIP(r *http.Request) string {
	ip, _ := caddyhttp.GetVar(r.Context(), caddyhttp.ClientIPVarKey).(string)

	return ip
}
