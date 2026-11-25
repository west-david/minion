package ate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
)

// Identity is a verified actor identity. Every field comes from a signed token,
// never from a request body.
type Identity struct {
	Subject   string
	Atespace  string
	ActorName string
	ActorUID  string
}

// Verifier authenticates an actor bearer token.
type Verifier interface {
	Verify(ctx context.Context, bearer string) (Identity, error)
}

// OIDCVerifier verifies substrate actor JWTs against the install's idp, which
// serves OpenID Connect discovery under the issuer the control plane was given.
type OIDCVerifier struct {
	issuer   string
	audience string
	atespace string
	verifier *oidc.IDTokenVerifier
}

const actorClaim = "actor.ate.dev"

// NewOIDCVerifier discovers the provider's keys once. caPath is the trust
// bundle that validates the idp's serving certificate.
func NewOIDCVerifier(ctx context.Context, issuer, audience, atespace, caPath string) (*OIDCVerifier, error) {
	if issuer == "" || audience == "" || atespace == "" {
		return nil, errors.New("ate: issuer, audience and atespace are required")
	}
	roots, err := loadPool(caPath)
	if err != nil {
		return nil, err
	}
	client := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    roots,
		}},
	}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, client), issuer)
	if err != nil {
		return nil, fmt.Errorf("ate: discover %s: %w", issuer, err)
	}
	return &OIDCVerifier{
		issuer:   issuer,
		audience: audience,
		atespace: atespace,
		verifier: provider.Verifier(&oidc.Config{ClientID: audience}),
	}, nil
}

// Verify checks signature, issuer, audience and lifetime, then the actor
// claims. The subject must name the same actor the claims do.
func (v *OIDCVerifier) Verify(ctx context.Context, bearer string) (Identity, error) {
	bearer = strings.TrimSpace(strings.TrimPrefix(bearer, "Bearer "))
	if bearer == "" {
		return Identity{}, errors.New("ate: missing bearer token")
	}
	token, err := v.verifier.Verify(ctx, bearer)
	if err != nil {
		return Identity{}, fmt.Errorf("ate: verify actor token: %w", err)
	}
	if token.Issuer != v.issuer {
		return Identity{}, fmt.Errorf("ate: token issuer %q is not %q", token.Issuer, v.issuer)
	}
	var claims struct {
		Actor struct {
			Atespace  string `json:"atespace"`
			ActorName string `json:"actorName"`
			ActorUID  string `json:"actorUID"`
		} `json:"actor.ate.dev"`
	}
	if err := token.Claims(&claims); err != nil {
		return Identity{}, fmt.Errorf("ate: decode actor claims: %w", err)
	}
	id := Identity{
		Subject:   token.Subject,
		Atespace:  claims.Actor.Atespace,
		ActorName: claims.Actor.ActorName,
		ActorUID:  claims.Actor.ActorUID,
	}
	if id.Atespace != v.atespace {
		return Identity{}, fmt.Errorf("ate: token atespace %q is not %q", id.Atespace, v.atespace)
	}
	if id.ActorName == "" || id.ActorUID == "" {
		return Identity{}, errors.New("ate: token carries no actor identity")
	}
	want := path.Join("actor", id.Atespace, id.ActorName)
	if id.Subject != want {
		return Identity{}, fmt.Errorf("ate: subject %q is not %q", id.Subject, want)
	}
	return id, nil
}

// StaticVerifier is for tests and for a controller running with
// -actor-auth=off against a disposable local install. It never accepts a token
// from an untrusted caller in production: the controller chooses it only when
// explicitly configured.
type StaticVerifier struct {
	Atespace string
	UID      map[string]string
}

// Verify resolves the token as an agent id.
func (s StaticVerifier) Verify(_ context.Context, bearer string) (Identity, error) {
	id := strings.TrimSpace(strings.TrimPrefix(bearer, "Bearer "))
	if id == "" || !strings.HasPrefix(id, "ag-") {
		return Identity{}, errors.New("ate: static verifier needs an agent id token")
	}
	return Identity{Subject: "actor/" + s.Atespace + "/" + id, Atespace: s.Atespace, ActorName: id, ActorUID: s.UID[id]}, nil
}

// MTLSCAPool is exported for tests that need the same trust bundle parsing.
func MTLSCAPool(pemPath string) (*x509.CertPool, error) { return loadPool(pemPath) }

// ReadIdentityFile reads one projected actor metadata file, tolerating the
// trailing newline an editor may leave behind.
func ReadIdentityFile(p string) (string, error) {
	b, err := os.ReadFile(p)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}
