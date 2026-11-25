// Package ate is minion's only interface to Agent Substrate: template and
// actor lifecycle through the public ateapi gRPC control service, and calls
// into an actor through the substrate router.
package ate

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Errors the controller reacts to.
var (
	ErrExhausted        = errors.New("no worker capacity")
	ErrTemplateNotReady = errors.New("actor template golden snapshot is not ready")
	ErrActorCrashed     = errors.New("actor crashed")
)

// State is an actor's lifecycle state as minion cares about it.
type State string

const (
	StateResuming   State = "RESUMING"
	StateRunning    State = "RUNNING"
	StateSuspending State = "SUSPENDING"
	StateSuspended  State = "SUSPENDED"
	StateCrashed    State = "CRASHED"
	StateDeleting   State = "DELETING"
	StateReverting  State = "REVERTING"
	StateUnknown    State = "UNKNOWN"
)

// Config is the controller's ATE environment. Every path is inside the
// controller pod.
type Config struct {
	APIServer        string // host:port of the ateapi service
	ServerName       string // TLS server name for ateapi
	CAPath           string // servicedns ClusterTrustBundle projected by the pod
	TokenPath        string // projected ServiceAccount token, audience api.ate-system.svc
	Atespace         string
	ControlURL       string // http://minion-controller...:8081 as the actor reaches it
	ControlHost      string // host[:port] for the actor egress policy rule
	ControlAudience  string
	ActorImage       string // pinned by digest
	LiteLLMHost      string
	LiteLLMBaseURL   string
	LiteLLMSecretURI string
	WorkerLabel      string
	CPUMillicores    int64
	MemoryBytes      int64
	GitAuthorName    string // committer identity actors and published commits carry
	GitAuthorEmail   string

	RouterURL        string
	RouterServerName string
	RouterCertPath   string
	RouterCAPath     string
}

// Runtime is the actor lifecycle the controller depends on. Tests provide a
// fake; the production implementation is Client.
type Runtime interface {
	EnsureTemplate(ctx context.Context) (string, error)
	CreateAgent(ctx context.Context, agentID string) (actorUID string, err error)
	Resume(ctx context.Context, agentID string) error
	Suspend(ctx context.Context, agentID string) error
	Revert(ctx context.Context, agentID string) error
	Delete(ctx context.Context, agentID string) error
	State(ctx context.Context, agentID string) (State, error)
	Invoke(ctx context.Context, agentID string, req InvokeRequest) (*http.Response, error)
}

// InvokeRequest is one HTTP call into an actor's supervisor.
type InvokeRequest struct {
	Method string
	Path   string
	Body   []byte
	Header map[string]string
}

// Client implements Runtime against a real Substrate install.
type Client struct {
	cfg  Config
	conn *grpc.ClientConn
	api  ateapi.ControlClient

	routerOnce   sync.Once
	routerClient *Router
	routerErr    error
}

// New dials the ateapi service. The connection is lazy: the first RPC decides
// reachability.
func New(cfg Config) (*Client, error) {
	if cfg.APIServer == "" || cfg.Atespace == "" || cfg.CAPath == "" || cfg.TokenPath == "" {
		return nil, errors.New("ate: api server, atespace, CA path and token path are required")
	}
	if cfg.ServerName == "" {
		cfg.ServerName = "api.ate-system.svc"
	}
	roots, err := loadPool(cfg.CAPath)
	if err != nil {
		return nil, err
	}
	creds := credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: cfg.ServerName,
		RootCAs:    roots,
	})
	conn, err := grpc.NewClient(
		"dns:///"+cfg.APIServer,
		grpc.WithTransportCredentials(creds),
		grpc.WithPerRPCCredentials(&tokenCreds{path: cfg.TokenPath}),
		grpc.WithDefaultServiceConfig(`{"loadBalancingPolicy":"round_robin"}`),
	)
	if err != nil {
		return nil, fmt.Errorf("ate: dial: %w", err)
	}
	return &Client{cfg: cfg, conn: conn, api: ateapi.NewControlClient(conn)}, nil
}

// Close releases the gRPC connection.
func (c *Client) Close() error { return c.conn.Close() }

// tokenCreds re-reads the projected ServiceAccount token on every RPC: the
// kubelet rotates it underneath us.
type tokenCreds struct{ path string }

func (t *tokenCreds) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	b, err := os.ReadFile(t.path)
	if err != nil {
		return nil, fmt.Errorf("ate: read token: %w", err)
	}
	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(b))}, nil
}

func (t *tokenCreds) RequireTransportSecurity() bool { return true }

func loadPool(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("ate: read CA %s: %w", path, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("ate: no certificates in %s", path)
	}
	return pool, nil
}

func (c *Client) ref(agentID string) *ateapi.ObjectRef {
	return &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: agentID}
}

// TemplateName is the digest of the whole actor template. A template is
// immutable, so every field that shapes it — image, size, control URL,
// audience, model endpoint and credential, worker selector, git identity,
// mounts, snapshot config — has to move the name. A digest of only the image
// and size would silently keep the old template after any other change.
func (c *Client) TemplateName() (string, error) {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(c.template(""))
	if err != nil {
		return "", fmt.Errorf("ate: marshal actor template: %w", err)
	}
	sum := sha256.Sum256(raw)
	return "minion-omp-" + hex.EncodeToString(sum[:])[:12], nil
}

// EnsureTemplate creates the shared actor template when absent and reports
// ErrTemplateNotReady until its golden tag exists.
func (c *Client) EnsureTemplate(ctx context.Context) (string, error) {
	name, err := c.TemplateName()
	if err != nil {
		return "", err
	}
	tpl, err := c.api.GetActorTemplate(ctx, &ateapi.GetActorTemplateRequest{
		ActorTemplate: &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: name},
	})
	if err == nil {
		return name, templateReadiness(tpl)
	}
	if status.Code(err) != codes.NotFound {
		return "", fmt.Errorf("ate: get template %s: %w", name, err)
	}
	created, err := c.api.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: c.template(name)})
	if err != nil {
		if status.Code(err) == codes.AlreadyExists {
			return name, ErrTemplateNotReady
		}
		return "", fmt.Errorf("ate: create template %s: %w", name, err)
	}
	return name, templateReadiness(created)
}

func templateReadiness(tpl *ateapi.ActorTemplate) error {
	if tpl.GetStatus().GetGoldenSnapshotStatus().GetGoldenTag().GetName() != "" {
		return nil
	}
	if msg := tpl.GetStatus().GetGoldenSnapshotStatus().GetErrorMessage(); msg != "" {
		return fmt.Errorf("ate: template golden snapshot failed: %s", msg)
	}
	return ErrTemplateNotReady
}

func (c *Client) template(name string) *ateapi.ActorTemplate {
	const (
		durableName = "minion-state"
		systemName  = "system-info"
		trustName   = "trust-bundle"
		trustMount  = "/run/ate/egress-trust-bundle"
		trustFile   = trustMount + "/trust-bundle.pem"
	)
	env := []*ateapi.EnvVar{
		{Name: "MINION_CONTROL_URL", Value: c.cfg.ControlURL},
		{Name: "MINION_ACTOR_JWT_AUDIENCE", Value: c.cfg.ControlAudience},
		{Name: "MINION_ATES_PACE", Value: c.cfg.Atespace},
		{Name: "LITELLM_API_KEY", Value: "placeholder"},
		{Name: "LITELLM_BASE_URL", Value: c.cfg.LiteLLMBaseURL},
		{Name: "SSL_CERT_FILE", Value: trustFile},
		{Name: "GIT_SSL_CAINFO", Value: trustFile},
		{Name: "NODE_EXTRA_CA_CERTS", Value: trustFile},
		{Name: "HOME", Value: "/root"},
		{Name: "PI_PY", Value: "0"},
		{Name: "PI_JS", Value: "0"},
	}
	if c.cfg.GitAuthorName != "" && c.cfg.GitAuthorEmail != "" {
		env = append(env,
			&ateapi.EnvVar{Name: "MINION_GIT_AUTHOR_NAME", Value: c.cfg.GitAuthorName},
			&ateapi.EnvVar{Name: "MINION_GIT_AUTHOR_EMAIL", Value: c.cfg.GitAuthorEmail},
		)
	}
	workerLabel := c.cfg.WorkerLabel
	if workerLabel == "" {
		workerLabel = "workload: minion"
	}
	key, value, _ := strings.Cut(workerLabel, ":")
	return &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: c.cfg.Atespace, Name: name},
		WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{
			strings.TrimSpace(key): strings.TrimSpace(value),
		}},
		Containers: []*ateapi.Container{{
			Name:    "main",
			Image:   c.cfg.ActorImage,
			Command: []string{"/usr/local/bin/minion", "actor"},
			Env:     env,
			WakeupProbe: &ateapi.WakeupProbe{
				HttpGet:        &ateapi.HttpGetAction{Path: "/healthz", Port: 8080},
				TimeoutSeconds: 120,
			},
			VolumeMounts: []*ateapi.VolumeMount{
				{Name: durableName, MountPath: "/var/lib/minion"},
				{Name: systemName, MountPath: "/run/ate/actor"},
				{Name: trustName, MountPath: trustMount},
			},
		}},
		Volumes: []*ateapi.Volume{
			{Name: durableName, DurableDir: &ateapi.DurableDirVolumeSource{}},
			{Name: systemName, SystemInfo: &ateapi.SystemInfoVolumeSource{
				DataSources: []*ateapi.SystemInfoDataSource{{
					ActorMetadata: &ateapi.ActorMetadataDataSource{
						Items: []*ateapi.ActorMetadataItem{
							{Field: ateapi.ActorMetadataField_ACTOR_METADATA_FIELD_NAME, Path: "actor-name"},
							{Field: ateapi.ActorMetadataField_ACTOR_METADATA_FIELD_ATESPACE, Path: "atespace"},
							{Field: ateapi.ActorMetadataField_ACTOR_METADATA_FIELD_UID, Path: "actor-uid"},
						},
					},
				}},
			}},
			{Name: trustName, SystemInfo: &ateapi.SystemInfoVolumeSource{
				DataSources: []*ateapi.SystemInfoDataSource{{
					TrustBundle: &ateapi.TrustBundleDataSource{
						Names: []string{"egress-mitm.ate.dev", "system-roots.ate.dev"},
						Path:  "trust-bundle.pem",
					},
				}},
			}},
		},
		SnapshotConfig: &ateapi.SnapshotConfig{
			PreferredFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		},
		Resources: &ateapi.ResourceRequirements{Limits: &ateapi.Resources{
			CpuMillicores: c.cfg.CPUMillicores,
			MemoryBytes:   c.cfg.MemoryBytes,
		}},
	}
}

// CreateAgent creates the actor suspended, installs its singleton egress
// policy, then resumes it. It returns the actor UID the API assigned.
func (c *Client) CreateAgent(ctx context.Context, agentID string) (string, error) {
	name, err := c.TemplateName()
	if err != nil {
		return "", err
	}
	actor, err := c.api.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: c.cfg.Atespace, Name: agentID},
		ActorTemplate: &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: name},
	}})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return "", fmt.Errorf("ate: create actor %s: %w", agentID, err)
	}
	uid := actor.GetMetadata().GetUid()
	if uid == "" {
		existing, err := c.api.GetActor(ctx, &ateapi.GetActorRequest{Actor: c.ref(agentID)})
		if err != nil {
			return "", fmt.Errorf("ate: get actor %s: %w", agentID, err)
		}
		uid = existing.GetMetadata().GetUid()
	}
	if err := c.ensureEgressPolicy(ctx, agentID); err != nil {
		return uid, err
	}
	if err := c.Resume(ctx, agentID); err != nil {
		return uid, err
	}
	return uid, nil
}

func (c *Client) ensureEgressPolicy(ctx context.Context, agentID string) error {
	policy := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: c.cfg.Atespace, Name: "default"},
		Rules:    c.egressRules(),
	}
	_, err := c.api.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{
		Actor:        c.ref(agentID),
		EgressPolicy: policy,
	})
	if err == nil {
		return nil
	}
	if status.Code(err) == codes.AlreadyExists {
		current, gerr := c.api.GetActorEgressPolicy(ctx, &ateapi.GetActorEgressPolicyRequest{
			Actor: c.ref(agentID),
			Name:  "default",
		})
		if gerr != nil {
			return fmt.Errorf("ate: read egress policy for %s: %w", agentID, gerr)
		}
		meta := current.GetMetadata()
		_, uerr := c.api.UpdateActorEgressPolicy(ctx, &ateapi.UpdateActorEgressPolicyRequest{
			EgressPolicy: &ateapi.EgressPolicy{
				Metadata: &ateapi.ResourceMetadata{
					Atespace: c.cfg.Atespace,
					Name:     "default",
					Uid:      meta.GetUid(),
					Version:  meta.GetVersion(),
				},
				Rules: c.egressRules(),
			},
			Actor: c.ref(agentID),
		})
		if uerr != nil {
			return fmt.Errorf("ate: update egress policy for %s: %w", agentID, uerr)
		}
		return nil
	}
	return fmt.Errorf("ate: create egress policy for %s: %w", agentID, err)
}

// egressRules is the complete allowlist: the controller and the model gateway,
// in that order. There is no GitHub rule and no forge credential in an actor.
func (c *Client) egressRules() []*ateapi.EgressRule {
	host, port := splitHostPort(c.cfg.ControlHost)
	control := &ateapi.HttpRule{
		Hostnames: []string{host},
		Ports:     &ateapi.Ports{Numbers: []int32{int32(port)}},
		Effects: &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{{
			Header: "Authorization",
			Prefix: "Bearer ",
			ActorJwt: &ateapi.ActorJwtSource{
				Audiences:         []string{c.cfg.ControlAudience},
				ExpirationSeconds: 900,
			},
		}}},
	}
	rules := []*ateapi.EgressRule{{Http: control}}
	if c.cfg.LiteLLMHost != "" {
		llm := &ateapi.HttpsRule{
			Hostnames: []string{c.cfg.LiteLLMHost},
			Effects: &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{{
				Header:        "Authorization",
				Prefix:        "Bearer ",
				CredentialUri: c.cfg.LiteLLMSecretURI,
			}}},
		}
		rules = append(rules, &ateapi.EgressRule{Https: llm})
	}
	return rules
}

func splitHostPort(v string) (string, int) {
	if i := strings.LastIndex(v, ":"); i > 0 {
		var port int
		fmt.Sscanf(v[i+1:], "%d", &port)
		if port > 0 {
			return v[:i], port
		}
	}
	return v, 80
}

// Resume wakes an actor. A pool with no free capacity reports ErrExhausted so
// the controller leaves the agent pending and retries.
func (c *Client) Resume(ctx context.Context, agentID string) error {
	_, err := c.api.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: c.ref(agentID)})
	if err == nil {
		return nil
	}
	if status.Code(err) == codes.ResourceExhausted {
		return fmt.Errorf("%w: %s", ErrExhausted, agentID)
	}
	return fmt.Errorf("ate: resume %s: %w", agentID, err)
}

// Suspend checkpoints the actor and waits for the snapshot to be durable.
func (c *Client) Suspend(ctx context.Context, agentID string) error {
	_, err := c.api.SuspendActor(ctx, &ateapi.SuspendActorRequest{
		Actor: c.ref(agentID),
		Options: &ateapi.SuspendOptions{
			Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
		},
	})
	if err != nil {
		return fmt.Errorf("ate: suspend %s: %w", agentID, err)
	}
	return nil
}

// Revert rolls a crashed actor back to its last durable snapshot.
func (c *Client) Revert(ctx context.Context, agentID string) error {
	_, err := c.api.RevertActor(ctx, &ateapi.RevertActorRequest{Actor: c.ref(agentID)})
	if err != nil {
		return fmt.Errorf("ate: revert %s: %w", agentID, err)
	}
	return nil
}

// Delete removes the actor and the snapshot it owns.
func (c *Client) Delete(ctx context.Context, agentID string) error {
	_, err := c.api.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: c.ref(agentID)})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("ate: delete %s: %w", agentID, err)
	}
	return nil
}

// State reads the actor's lifecycle state.
func (c *Client) State(ctx context.Context, agentID string) (State, error) {
	actor, err := c.api.GetActor(ctx, &ateapi.GetActorRequest{Actor: c.ref(agentID)})
	if status.Code(err) == codes.NotFound {
		return StateUnknown, nil
	}
	if err != nil {
		return StateUnknown, fmt.Errorf("ate: get actor %s: %w", agentID, err)
	}
	switch actor.GetStatus().GetState() {
	case ateapi.ActorState_ACTOR_STATE_RESUMING:
		return StateResuming, nil
	case ateapi.ActorState_ACTOR_STATE_RUNNING:
		return StateRunning, nil
	case ateapi.ActorState_ACTOR_STATE_SUSPENDING:
		return StateSuspending, nil
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED:
		return StateSuspended, nil
	case ateapi.ActorState_ACTOR_STATE_CRASHED:
		return StateCrashed, nil
	case ateapi.ActorState_ACTOR_STATE_DELETING:
		return StateDeleting, nil
	case ateapi.ActorState_ACTOR_STATE_REVERTING:
		return StateReverting, nil
	default:
		return StateUnknown, nil
	}
}

// WaitState polls until the actor reports want or the deadline passes.
func (c *Client) WaitState(ctx context.Context, agentID string, want State, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		got, err := c.State(ctx, agentID)
		if err != nil {
			return err
		}
		if got == want {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("ate: %s stayed %s, wanted %s after %s", agentID, got, want, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}
