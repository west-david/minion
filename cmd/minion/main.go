// Command minion is the operator entrypoint: it provisioned the local stack,
// runs the in-cluster controller and the actor supervisor, and drives intents
// from a shell.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/west-david/minion/internal/actor"
	"github.com/west-david/minion/internal/ate"
	"github.com/west-david/minion/internal/cli"
	"github.com/west-david/minion/internal/controller"
	"github.com/west-david/minion/internal/domain"
	"github.com/west-david/minion/internal/forge"
	"github.com/west-david/minion/internal/registry"
	"github.com/west-david/minion/internal/store"
	"github.com/west-david/minion/internal/userconfig"
	registryassets "github.com/west-david/minion/registry"
	webui "github.com/west-david/minion/web"
)

func main() {
	if len(os.Args) < 2 {
		usage(os.Stderr)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "up":
		err = runUp(args)
	case "down":
		err = runScript(args, "hack/down.sh")
	case "serve":
		err = runServe(args)
	case "actor":
		err = runActor(args)
	case "ui":
		err = runUI(args)
	case "submit":
		err = runSubmit(args)
	case "list":
		err = runList(args)
	case "show":
		err = runShow(args)
	case "watch":
		err = runWatch(args)
	case "steer":
		err = runSteer(args)
	case "resolve":
		err = runResolve(args)
	case "cancel":
		err = runCancel(args)
	case "suspend":
		err = runSuspend(args)
	case "resume":
		err = runResume(args)
	case "republish":
		err = runRepublish(args)
	case "config":
		err = runConfig(args)
	case "promote":
		err = runPromote(args)
	case "workspace":
		err = runWorkspace(args)
	case "registry":
		err = runRegistry(args)
	case "-h", "--help", "help":
		usage(os.Stdout)
		return
	default:
		usage(os.Stderr)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "minion:", err)
		os.Exit(1)
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `minion — an agent stack for repository objectives

  up        provision the local ATE stack and the controller
  down      delete the local kind cluster
  serve     run the controller (in cluster)
  actor     run one agent supervisor (in cluster)
  ui        port-forward the controller and print its URL

  submit    create an intent
  list      list intents (--json for JSON output)
  show      show one intent, its agents and interventions
  watch     stream one intent's events
  steer     message one agent
  resolve   answer an intervention
  cancel    stop an intent
  suspend   checkpoint an idle agent
  resume    wake an agent
  promote   merge a fixture registry proposal
  workspace show an agent's git position and files
  republish retry a coder's publish with its retained bundle
  config    show the operator's settings, or set them with key=value pairs
  registry  show the registry commit and files agents run from
`)
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt64(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

// envBytes accepts a byte count or a Gi/Mi suffix.
func envBytes(key string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	mult := int64(1)
	switch {
	case strings.HasSuffix(v, "Gi"):
		mult, v = 1<<30, strings.TrimSuffix(v, "Gi")
	case strings.HasSuffix(v, "Mi"):
		mult, v = 1<<20, strings.TrimSuffix(v, "Mi")
	case strings.HasSuffix(v, "G"):
		mult, v = 1_000_000_000, strings.TrimSuffix(v, "G")
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil || n <= 0 {
		return def
	}
	return int64(n * float64(mult))
}

// runUp executes the provisioning script from the repository.
func runUp(args []string) error {
	fs := flag.NewFlagSet("up", flag.ExitOnError)
	script := fs.String("script", "hack/up.sh", "provisioning script")
	_ = fs.Parse(args)
	_, err := os.Stat(*script)
	if err != nil {
		return fmt.Errorf("%s is not runnable from %s: %w", *script, mustGetwd(), err)
	}
	cmd := exec.Command("/bin/bash", *script)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Stdin = os.Stdin
	return cmd.Run()
}

func runScript(args []string, script string) error {
	fs := flag.NewFlagSet("down", flag.ExitOnError)
	_ = fs.Parse(args)
	cmd := exec.Command("/bin/bash", script)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func mustGetwd() string {
	wd, _ := os.Getwd()
	return wd
}

// serve runs the controller.
func runServe(args []string) error {
	flags := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := flags.String("addr", env("MINION_ADDR", ":8080"), "operator listen address")
	internalAddr := flags.String("internal-addr", env("MINION_INTERNAL_ADDR", ":8081"), "actor listen address")
	_ = flags.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(env("MINION_DB", "/var/lib/minion/minion.db"))
	if err != nil {
		return err
	}
	defer db.Close()

	root := env("MINION_STATE", "/var/lib/minion")
	mirrorDir := env("MINION_MIRROR", root+"/repos")
	artifactDir := env("MINION_ARTIFACTS", root+"/artifacts")
	atespace := env("MINION_ATESPACE", "minion")
	audience := env("MINION_CONTROL_AUDIENCE", "https://minion.local/control")
	caFile := env("MINION_CA_FILE", "/var/run/ate/ca.pem")

	forgeName := env("MINION_FORGE", "fixture")
	cfgPath := env("MINION_CONFIG", root+"/config.json")
	userCfg, err := userconfig.Load(cfgPath)
	if err != nil {
		return err
	}
	// The operator's file wins: a redeploy may set anything it likes in the
	// environment, but it must not change who publishes commits.
	gitAuthorName, gitAuthorEmail := userCfg.Identity(env("MINION_GIT_AUTHOR_NAME", ""), env("MINION_GIT_AUTHOR_EMAIL", ""))
	var (
		fg  forge.Forge
		ins forge.Inspector
	)
	switch forgeName {
	case "fixture":
		fixtureRoot := env("MINION_FIXTURE_ROOT", root+"/fixture")
		f := &forge.FixtureForge{Root: fixtureRoot, Mirror: &forge.Mirror{Dir: mirrorDir}}
		fg, ins = f, f
	case "github":
		if gitAuthorName == "" || gitAuthorEmail == "" {
			return fmt.Errorf("github forge needs a signing identity: set git.author_name and git.author_email in %s (POST /api/v1/config)", cfgPath)
		}
		token, err := readSecret(env("MINION_GITHUB_TOKEN_FILE", "/var/run/secrets/minion/github/token"))
		if err != nil {
			return fmt.Errorf("github forge: %w", err)
		}
		signingKey := env("MINION_SIGNING_KEY_FILE", "")
		if signingKey != "" {
			if _, err := os.Stat(signingKey); err != nil {
				return fmt.Errorf("github forge: signing key %s: %w", signingKey, err)
			}
		}
		g := &forge.GitHubForge{
			API: env("MINION_GITHUB_API", ""), Token: token, Mirror: &forge.Mirror{Dir: mirrorDir, Token: token},
			SigningKeyFile: signingKey,
			SignName:       gitAuthorName,
			SignEmail:      gitAuthorEmail,
		}
		fg, ins = g, g
	default:
		return fmt.Errorf("unknown MINION_FORGE %q (fixture or github)", forgeName)
	}

	registryRepo := env("MINION_REGISTRY_REPO", "")
	if registryRepo == "" && forgeName == "fixture" {
		registryRepo = "fixture/registry"
	}
	registryBranch := env("MINION_REGISTRY_BRANCH", "main")
	reg, err := registry.NewManager(registryassets.FS(), registryRepo, registryBranch, env("MINION_REGISTRY_DIR", root+"/registry"), fg, ins)
	if err != nil {
		return err
	}

	runtime, err := ate.New(ate.Config{
		APIServer:        env("MINION_ATE_API", "api.ate-system.svc:443"),
		ServerName:       env("MINION_ATE_SERVER_NAME", "api.ate-system.svc"),
		CAPath:           caFile,
		TokenPath:        env("MINION_TOKEN_FILE", "/var/run/secrets/minion/api-token"),
		Atespace:         atespace,
		ControlURL:       env("MINION_CONTROL_URL", "http://minion-controller.minion-system.svc.cluster.local:8081"),
		ControlHost:      env("MINION_CONTROL_HOST", "minion-controller.minion-system.svc.cluster.local:8081"),
		ControlAudience:  audience,
		ActorImage:       os.Getenv("MINION_ACTOR_IMAGE"),
		LiteLLMHost:      env("MINION_LITELLM_HOST", "litellm-proxy.p.shared.int"),
		LiteLLMBaseURL:   env("MINION_LITELLM_BASE_URL", "https://litellm-proxy.p.shared.int/v1"),
		LiteLLMSecretURI: env("MINION_LITELLM_SECRET", "ate-secret://k8s.io/default/minion-system/minion-litellm/token"),
		WorkerLabel:      env("MINION_WORKER_LABEL", "workload: minion"),
		GitAuthorName:    env("MINION_GIT_AUTHOR_NAME", ""),
		GitAuthorEmail:   env("MINION_GIT_AUTHOR_EMAIL", ""),
		CPUMillicores:    envInt64("MINION_ACTOR_CPU_MILLICORES", 2000),
		MemoryBytes:      envBytes("MINION_ACTOR_MEMORY_BYTES", 4<<30),
		RouterURL:        env("MINION_ROUTER_URL", "https://atenet-router.ate-system.svc:443"),
		RouterServerName: env("MINION_ROUTER_SERVER_NAME", "atenet-router.ate-system.svc"),
		RouterCertPath:   env("MINION_ROUTER_CERT", "/var/run/router-client/credential-bundle.pem"),
		RouterCAPath:     env("MINION_ROUTER_CA", "/var/run/router-client/router-ca.pem"),
	})
	if err != nil {
		return err
	}
	defer runtime.Close()

	var verifier ate.Verifier
	if env("MINION_ACTOR_AUTH", "oidc") == "static" {
		verifier = staticVerifier{db: db, atespace: atespace}
	} else {
		issuer := env("MINION_IDP_ISSUER", "https://idp.ate-system.svc")
		var lastErr error
		for attempt := range 10 {
			v, err := ate.NewOIDCVerifier(ctx, issuer, audience, atespace, caFile)
			if err == nil {
				verifier = v
				break
			}
			lastErr = err
			fmt.Fprintf(os.Stderr, "minion: idp discovery attempt %d failed: %v\n", attempt+1, err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(6 * time.Second):
			}
		}
		if verifier == nil {
			return fmt.Errorf("idp discovery never succeeded: %w", lastErr)
		}
	}

	svc, err := controller.NewService(controller.Config{
		Store:          db,
		Forge:          fg,
		Registry:       reg,
		Runtime:        runtime,
		Verifier:       verifier,
		ArtifactDir:    artifactDir,
		UserConfigPath: cfgPath,
		RegistryRepo:   registryRepo,
		RegistryBranch: registryBranch,
		Model:          env("MINION_MODEL", domain.RoleModel),
		ModelForRole:   userconfig.Models(cfgPath),
	})
	if err != nil {
		return err
	}

	sub, err := fs.Sub(webui.Dist(), ".")
	if err != nil {
		return err
	}
	static := spa{fs: sub}

	server := &http.Server{
		Addr:              *addr,
		Handler:           svc.PublicHandler(static),
		ReadHeaderTimeout: 15 * time.Second,
	}
	actorServer := &http.Server{
		Addr:              *internalAddr,
		Handler:           svc.ActorHandler(),
		ReadHeaderTimeout: 15 * time.Second,
	}
	go func() {
		if err := svc.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintln(os.Stderr, "minion reconcile:", err)
		}
	}()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
		_ = actorServer.Shutdown(shutdown)
	}()
	fmt.Fprintf(os.Stderr, "minion controller listening on %s (operator) and %s (actors): forge=%s registry=%s\n",
		*addr, *internalAddr, forgeName, registryRepo)
	errs := make(chan error, 2)
	go func() { errs <- server.ListenAndServe() }()
	go func() { errs <- actorServer.ListenAndServe() }()
	var serveErr error
	for range 2 {
		err := <-errs
		if err != nil && !errors.Is(err, http.ErrServerClosed) && serveErr == nil {
			serveErr = err
			stop()
		}
	}
	return serveErr
}

// staticVerifier maps an agent id token to the stored actor uid. It exists for
// a disposable local install only; production runs the OIDC verifier.
type staticVerifier struct {
	db       *store.Store
	atespace string
}

func (v staticVerifier) Verify(ctx context.Context, bearer string) (ate.Identity, error) {
	id := strings.TrimSpace(strings.TrimPrefix(bearer, "Bearer "))
	if !strings.HasPrefix(id, "ag-") {
		return ate.Identity{}, errors.New("static verifier needs an agent id token")
	}
	agent, err := v.db.GetAgent(ctx, id)
	if err != nil {
		return ate.Identity{}, err
	}
	return ate.Identity{
		Subject:   "actor/" + v.atespace + "/" + id,
		Atespace:  v.atespace,
		ActorName: id,
		ActorUID:  agent.ActorUID,
	}, nil
}

func readSecret(path string) (string, error) {
	if v := os.Getenv("GH_TOKEN"); v != "" {
		return v, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return token, nil
}

// spa serves the built UI and falls back to index.html for client routes.
type spa struct{ fs fs.FS }

func (s spa) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	clean := path.Clean("/" + r.URL.Path)
	name := strings.TrimPrefix(clean, "/")
	if name != "" {
		if f, err := s.fs.Open(name); err == nil {
			_ = f.Close()
			if strings.HasPrefix(name, "assets/") {
				w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
			}
			http.ServeFileFS(w, r, s.fs, name)
			return
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	http.ServeFileFS(w, r, s.fs, "index.html")
}

// runActor is the supervisor process inside an ATE actor.
func runActor(args []string) error {
	flags := flag.NewFlagSet("actor", flag.ExitOnError)
	addr := flags.String("addr", env("MINION_ACTOR_ADDR", ":8080"), "probe listen address")
	ingress := flags.String("ingress-addr", env("MINION_ACTOR_INGRESS_ADDR", ":80"), "router-facing listen address")
	root := flags.String("root", env("MINION_ROOT", "/var/lib/minion"), "durable state directory")
	_ = flags.Parse(args)

	sup, err := actor.New(actor.Config{
		Root:        *root,
		Addr:        *addr,
		IngressAddr: *ingress,
		IdentityDir: env("MINION_IDENTITY_DIR", "/run/ate/actor"),
		ControlURL:  env("MINION_CONTROL_URL", ""),
		Model:       env("MINION_MODEL", domain.RoleModel),
	})
	if err != nil {
		return err
	}
	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigs)
	ctx, stop := actorSignals(sigs, sup.RequestEviction)
	defer stop()
	fmt.Fprintf(os.Stderr, "minion actor %s listening on %s\n", sup.Identity().Name, *addr)
	return sup.Run(ctx)
}

// actorSignals keeps this process alive through an ATE eviction. ATE signals
// only PID 1 and then captures the actor with a synchronous SuspendActor, so a
// SIGTERM that unwound the process would lose the turn in flight and leave the
// platform with nothing to snapshot. SIGTERM therefore asks the controller for
// a suspend and the supervisor keeps serving; SIGINT is a local stop.
func actorSignals(sigs <-chan os.Signal, requestEviction func()) (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case sig := <-sigs:
				if sig == syscall.SIGTERM {
					requestEviction()
					continue
				}
				cancel()
				return
			}
		}
	}()
	return ctx, func() {
		cancel()
		<-done
	}
}

// runUI port-forwards the controller and prints its URL.
func runUI(args []string) error {
	flags := flag.NewFlagSet("ui", flag.ExitOnError)
	namespace := flags.String("namespace", env("MINION_NAMESPACE", "minion-system"), "controller namespace")
	deployment := flags.String("deployment", "deployment/minion-controller", "controller deployment")
	port := flags.Int("port", 8080, "local port")
	_ = flags.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	url := fmt.Sprintf("http://localhost:%d", *port)
	// The operator API has no Service: a port-forward to the deployment is the
	// only way in, and it is authorized by Kubernetes RBAC.
	cmd := exec.CommandContext(ctx, "kubectl", "port-forward", "-n", *namespace, *deployment, fmt.Sprintf("%d:8080", *port))
	cmd.Stdout = io.Discard
	var errs bytes.Buffer
	cmd.Stderr = &errs
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("kubectl port-forward: %w", err)
	}
	// Wait for the local port, or for kubectl to give up. A forward that dies
	// must fail here rather than hand out a URL nothing answers on.
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", *port), 200*time.Millisecond); err == nil {
			conn.Close()
			break
		}
		select {
		case err := <-exited:
			return forwardError(err, errs.String())
		default:
		}
		if time.Now().After(deadline) {
			stop()
			return fmt.Errorf("kubectl port-forward: local port %d never opened: %s", *port, strings.TrimSpace(errs.String()))
		}
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Fprintln(os.Stdout, url)
	// The forward serves until interrupted; ending on its own is a failure.
	if err := <-exited; ctx.Err() == nil {
		return forwardError(err, errs.String())
	}
	return nil
}

// forwardError explains a forward that ended without being asked to.
func forwardError(err error, stderr string) error {
	detail := strings.TrimSpace(stderr)
	switch {
	case err != nil && detail != "":
		return fmt.Errorf("kubectl port-forward: %w: %s", err, detail)
	case err != nil:
		return fmt.Errorf("kubectl port-forward: %w", err)
	case detail != "":
		return fmt.Errorf("kubectl port-forward exited: %s", detail)
	}
	return errors.New("kubectl port-forward exited without an error")
}

// ---------------------------------------------------------------- commands

func runSubmit(args []string) error {
	flags := flag.NewFlagSet("submit", flag.ExitOnError)
	objective := flags.String("objective", "", "what the run must achieve")
	repo := flags.String("repo", "", "repository slug (owner/name)")
	base := flags.String("base", "main", "base branch")
	distill := flags.Bool("distill", false, "distill the run into a registry proposal")
	ticket := flags.String("ticket", "", "Jira key the run belongs to, e.g. BULL-71000")
	maxAgents := flags.Int("max-agents", 0, "agent ceiling (default 8)")
	maxDepth := flags.Int("max-depth", -1, "depth ceiling (default 2)")
	maxCost := flags.Float64("max-cost", 0, "cost ceiling in USD (default 25)")
	deadline := flags.String("deadline", "", "deadline as RFC3339 or a duration such as 2h")
	ciRepairs := flags.Int("max-ci-repairs", 0, "automatic CI repair rounds (default 3)")
	var accept multiFlag
	flags.Var(&accept, "accept", "acceptance criterion (repeatable)")
	_ = flags.Parse(args)
	if *objective == "" || *repo == "" {
		return errors.New("--objective and --repo are required")
	}
	if len(accept) == 0 {
		return errors.New("at least one --accept is required")
	}
	limits, err := cli.ParseLimits(*maxAgents, *maxDepth, *maxCost, *deadline, *ciRepairs)
	if err != nil {
		return err
	}
	return cli.RunSubmit(os.Stdout, cli.NewClient(), cli.SubmitOptions{
		Objective:  *objective,
		Repo:       *repo,
		Base:       *base,
		Acceptance: accept,
		Distill:    *distill,
		Ticket:     *ticket,
		Limits:     limits,
	})
}

func runList(args []string) error {
	flags := flag.NewFlagSet("list", flag.ExitOnError)
	jsonOutput := flags.Bool("json", false, "print intents as a JSON array")
	_ = flags.Parse(args)
	return cli.RunList(os.Stdout, cli.NewClient(), *jsonOutput)
}

func runShow(args []string) error {
	flags := flag.NewFlagSet("show", flag.ExitOnError)
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("show <intent-id>")
	}
	return cli.RunShow(os.Stdout, cli.NewClient(), flags.Arg(0))
}

func runWatch(args []string) error {
	flags := flag.NewFlagSet("watch", flag.ExitOnError)
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("watch <intent-id>")
	}
	return cli.RunWatch(os.Stdout, cli.NewClient(), flags.Arg(0))
}

func runSteer(args []string) error {
	flags := flag.NewFlagSet("steer", flag.ExitOnError)
	message := flags.String("message", "", "message text")
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("steer <agent-id> <message> | steer --message <text> <agent-id>")
	}
	// Go's flag package stops at the first non-flag argument, so a message
	// written after the id arrives as a positional.
	if *message == "" && flags.NArg() >= 2 {
		*message = strings.Join(flags.Args()[1:], " ")
	}
	if *message == "" {
		return errors.New("message is required")
	}
	id, err := cli.ParseAgentID(flags.Arg(0))
	if err != nil {
		return err
	}
	return cli.NewClient().Steer(id, *message)
}

func runResolve(args []string) error {
	flags := flag.NewFlagSet("resolve", flag.ExitOnError)
	answer := flags.String("answer", "", "answer text")
	intervention := flags.String("intervention", "", "intervention id")
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("resolve <intent-id> --intervention <id> --answer <text>")
	}
	if *intervention == "" && flags.NArg() >= 2 {
		*intervention = flags.Arg(1)
	}
	if *answer == "" && flags.NArg() >= 3 {
		*answer = strings.Join(flags.Args()[2:], " ")
	}
	if *intervention == "" || *answer == "" {
		return errors.New("resolve <intent-id> <intervention-id> <answer> is required")
	}
	return cli.NewClient().Resolve(flags.Arg(0), *intervention, *answer)
}

func runCancel(args []string) error {
	flags := flag.NewFlagSet("cancel", flag.ExitOnError)
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("cancel <intent-id>")
	}
	return cli.NewClient().Cancel(flags.Arg(0))
}

func runSuspend(args []string) error {
	flags := flag.NewFlagSet("suspend", flag.ExitOnError)
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("suspend <agent-id>")
	}
	id, err := cli.ParseAgentID(flags.Arg(0))
	if err != nil {
		return err
	}
	return cli.NewClient().Suspend(id)
}

func runResume(args []string) error {
	flags := flag.NewFlagSet("resume", flag.ExitOnError)
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("resume <agent-id>")
	}
	id, err := cli.ParseAgentID(flags.Arg(0))
	if err != nil {
		return err
	}
	return cli.NewClient().Resume(id)
}

func runRepublish(args []string) error {
	flags := flag.NewFlagSet("republish", flag.ExitOnError)
	head := flags.String("head", "", "head sha to publish (defaults to the agent's recorded head)")
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("republish <agent-id> [--head <sha>]")
	}
	id, err := cli.ParseAgentID(flags.Arg(0))
	if err != nil {
		return err
	}
	out, err := cli.NewClient().Republish(id, *head)
	if err != nil {
		return err
	}
	fmt.Fprintln(os.Stdout, string(out))
	return nil
}

func runConfig(args []string) error {
	flags := flag.NewFlagSet("config", flag.ExitOnError)
	_ = flags.Parse(args)
	return cli.RunConfig(os.Stdout, cli.NewClient(), flags.Args())
}

func runWorkspace(args []string) error {
	flags := flag.NewFlagSet("workspace", flag.ExitOnError)
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("workspace <agent-id>")
	}
	id, err := cli.ParseAgentID(flags.Arg(0))
	if err != nil {
		return err
	}
	out, err := cli.NewClient().Workspace(id)
	if err != nil {
		return err
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, out, "", "  "); err != nil {
		fmt.Fprintln(os.Stdout, string(out))
		return nil
	}
	fmt.Fprintln(os.Stdout, pretty.String())
	return nil
}

func runRegistry(args []string) error {
	_ = flag.NewFlagSet("registry", flag.ExitOnError).Parse(args)
	out, err := cli.NewClient().Registry()
	if err != nil {
		return err
	}
	var doc struct {
		Commit string   `json:"commit"`
		Files  []string `json:"files"`
	}
	if err := json.Unmarshal(out, &doc); err != nil {
		return err
	}
	fmt.Fprintf(os.Stdout, "commit %s\n", doc.Commit)
	for _, f := range doc.Files {
		fmt.Fprintln(os.Stdout, "  "+f)
	}
	return nil
}

func runPromote(args []string) error {
	flags := flag.NewFlagSet("promote", flag.ExitOnError)
	_ = flags.Parse(args)
	if flags.NArg() < 1 {
		return errors.New("promote <proposal-id>")
	}
	out, err := cli.NewClient().Promote(flags.Arg(0))
	if err != nil {
		return err
	}
	fmt.Fprintln(os.Stdout, string(out))
	return nil
}

// multiFlag is a repeatable string flag.
type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, "; ") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}
