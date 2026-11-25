package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/west-david/minion/internal/ate"
	"github.com/west-david/minion/internal/domain"
	"github.com/west-david/minion/internal/store"
	"github.com/west-david/minion/internal/userconfig"
)

// PublicHandler is the operator surface: the CLI, the UI and the probes. It is
// served on its own listener, which no Service exposes, so an operator reaches
// it through a port-forward and Kubernetes RBAC on pods/portforward is the
// authorization.
func (s *Service) PublicHandler(static http.Handler) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /api/v1/intents", s.submit)
	mux.HandleFunc("GET /api/v1/config", s.getConfig)
	mux.HandleFunc("PUT /api/v1/config", s.putConfig)
	mux.HandleFunc("GET /api/v1/intents", s.listIntents)
	mux.HandleFunc("GET /api/v1/intents/{id}", s.getIntent)
	mux.HandleFunc("GET /api/v1/intents/{id}/events", s.eventStream)
	mux.HandleFunc("POST /api/v1/intents/{id}/resolve", s.resolve)
	mux.HandleFunc("POST /api/v1/intents/{id}/cancel", s.cancel)
	mux.HandleFunc("GET /api/v1/agents/{id}/workspace", s.workspace)
	mux.HandleFunc("POST /api/v1/agents/{id}/messages", s.steer)
	mux.HandleFunc("POST /api/v1/agents/{id}/suspend", s.suspend)
	mux.HandleFunc("POST /api/v1/agents/{id}/resume", s.resume)
	mux.HandleFunc("POST /api/v1/agents/{id}/republish", s.republish)
	mux.HandleFunc("GET /api/v1/artifacts/{id}", s.getArtifact)
	mux.HandleFunc("GET /api/v1/artifacts/{id}/content", s.artifactContentHandler)
	mux.HandleFunc("GET /api/v1/proposals", s.listProposals)
	mux.HandleFunc("GET /api/v1/registry", s.registryInfo)
	mux.HandleFunc("POST /api/v1/registry/proposals/{id}/promote", s.promote)

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	if static != nil {
		mux.Handle("/", static)
	}
	return withLogging(mux, s.cfg.Log)
}

// ActorHandler is the surface an actor may reach, and nothing else. An ATE
// egress rule matches host and port rather than path, so the operator routes
// live on a different port instead of behind a narrowing rule.
func (s *Service) ActorHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /internal/v1/agents/{id}/workspace", s.authActor(s.internalWorkspace))
	mux.HandleFunc("GET /internal/v1/agents/{id}/role-bundle", s.authActor(s.internalRoleBundle))
	mux.HandleFunc("POST /internal/v1/agents/{id}/events", s.authActor(s.internalEvents))
	mux.HandleFunc("POST /internal/v1/agents/{id}/heartbeat", s.authActor(s.internalHeartbeat))
	mux.HandleFunc("POST /internal/v1/agents/{id}/recovery", s.authActor(s.internalRecovery))
	mux.HandleFunc("POST /internal/v1/agents/{id}/artifacts", s.authActor(s.internalArtifactUpload))
	mux.HandleFunc("POST /internal/v1/agents/{id}/spawn", s.authActor(s.internalSpawn))
	mux.HandleFunc("POST /internal/v1/agents/{id}/messages", s.authActor(s.internalMessage))
	mux.HandleFunc("POST /internal/v1/agents/{id}/result", s.authActor(s.internalResult))
	mux.HandleFunc("POST /internal/v1/agents/{id}/review", s.authActor(s.internalReview))
	mux.HandleFunc("POST /internal/v1/agents/{id}/interventions", s.authActor(s.internalIntervention))
	mux.HandleFunc("POST /internal/v1/agents/{id}/complete", s.authActor(s.internalComplete))
	mux.HandleFunc("POST /internal/v1/agents/{id}/evolution", s.authActor(s.internalEvolution))
	mux.HandleFunc("GET /internal/v1/agents/{id}/children", s.authActor(s.internalChildren))
	mux.HandleFunc("GET /internal/v1/agents/{id}/actions", s.authActor(s.internalActions))
	mux.HandleFunc("GET /internal/v1/artifacts/{id}", s.authArtifact(s.internalArtifact))

	return withLogging(mux, s.cfg.Log)
}

func withLogging(next http.Handler, logger interface{ Printf(string, ...any) }) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		if d := time.Since(start); d > 2*time.Second {
			logger.Printf("minion controller: slow %s %s: %s", r.Method, r.URL.Path, d)
		}
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]any{"error": err.Error()})
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, store.ErrConflict):
		return http.StatusConflict
	case errors.Is(err, store.ErrPolicyDenied), errors.Is(err, store.ErrBudgetExhausted):
		return http.StatusForbidden
	}
	var te ToolError
	if errors.As(err, &te) {
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

// ---------------------------------------------------------------- public API

func (s *Service) submit(w http.ResponseWriter, r *http.Request) {
	var spec domain.IntentSpec
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&spec); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	in, err := s.Submit(r.Context(), spec)
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, store.ErrPolicyDenied) {
			code = http.StatusForbidden
		}
		writeJSONError(w, code, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"intent": in, "url": "/intents/" + in.ID})
}

func (s *Service) listIntents(w http.ResponseWriter, r *http.Request) {
	intents, err := s.cfg.Store.ListIntents(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if intents == nil {
		intents = []domain.Intent{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"intents": intents})
}

// Snapshot is one intent's read model as the UI consumes it.
type Snapshot struct {
	Intent        domain.Intent         `json:"intent"`
	Agents        []domain.Agent        `json:"agents"`
	Events        []domain.Event        `json:"events"`
	Artifacts     []domain.Artifact     `json:"artifacts"`
	Interventions []domain.Intervention `json:"interventions"`
	Results       []store.Result        `json:"results"`
	Proposals     []store.Proposal      `json:"proposals"`
	Reviews       []store.Review        `json:"reviews"`
	Checks        []store.Check         `json:"checks"`
}

func (s *Service) snapshot(ctx context.Context, intentID string) (Snapshot, error) {
	in, err := s.cfg.Store.GetIntent(ctx, intentID)
	if err != nil {
		return Snapshot{}, err
	}
	agents, err := s.cfg.Store.AgentsByIntent(ctx, intentID)
	if err != nil {
		return Snapshot{}, err
	}
	events, err := s.cfg.Store.EventsTail(ctx, intentID, 500)
	if err != nil {
		return Snapshot{}, err
	}
	artifacts, err := s.cfg.Store.ArtifactsByIntent(ctx, intentID)
	if err != nil {
		return Snapshot{}, err
	}
	interventions, err := s.cfg.Store.Interventions(ctx, intentID)
	if err != nil {
		return Snapshot{}, err
	}
	results, err := s.cfg.Store.Results(ctx, intentID)
	if err != nil {
		return Snapshot{}, err
	}
	allProposals, err := s.cfg.Store.Proposals(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	proposals := []store.Proposal{}
	for _, p := range allProposals {
		if p.IntentID == intentID {
			proposals = append(proposals, p)
		}
	}
	lastEvents, err := s.cfg.Store.LastEventByAgent(ctx, intentID)
	if err != nil {
		return Snapshot{}, err
	}
	queuedReasons, err := s.cfg.Store.QueuedReasons(ctx, intentID)
	if err != nil {
		return Snapshot{}, err
	}
	annotateAgents(agents, lastEvents, queuedReasons)
	if agents == nil {
		agents = []domain.Agent{}
	}
	if events == nil {
		events = []domain.Event{}
	}
	if artifacts == nil {
		artifacts = []domain.Artifact{}
	}
	if interventions == nil {
		interventions = []domain.Intervention{}
	}
	if results == nil {
		results = []store.Result{}
	}
	reviews := []store.Review{}
	checks := []store.Check{}
	for _, a := range agents {
		if a.HeadSHA == "" {
			continue
		}
		if rev, err := s.cfg.Store.ReviewFor(ctx, a.ID, a.HeadSHA); err == nil {
			reviews = append(reviews, rev)
		}
		head, err := s.cfg.Store.Checks(ctx, in.Repo, a.HeadSHA)
		if err != nil {
			return Snapshot{}, err
		}
		checks = append(checks, head...)
	}
	return Snapshot{
		Intent: in, Agents: agents, Events: events, Artifacts: artifacts,
		Interventions: interventions, Results: results, Proposals: proposals,
		Reviews: reviews, Checks: checks,
	}, nil
}

// annotateAgents fills the liveness projections the UI and CLI read: when each
// agent last produced an event, and for a queued agent the recorded reason. A
// pending agent whose reason is unknown says so rather than looking idle.
func annotateAgents(agents []domain.Agent, last map[string]time.Time, reason map[string]string) {
	for i := range agents {
		if t, ok := last[agents[i].ID]; ok {
			agents[i].LastEventAt = &t
		}
		if agents[i].Phase == domain.AgentPending {
			agents[i].WaitingFor = reason[agents[i].ID]
			if agents[i].WaitingFor == "" {
				agents[i].WaitingFor = "awaiting dispatch"
			}
		}
	}
}

// getConfig serves the operator's file: the settings that belong to this stack
// and outlive any deployment.
func (s *Service) getConfig(w http.ResponseWriter, r *http.Request) {
	cfg, err := userconfig.Load(s.cfg.UserConfigPath)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, cfg)
}

// putConfig replaces the operator's file. A setting written here is what the
// next actor and the next publish use, with no redeploy.
func (s *Service) putConfig(w http.ResponseWriter, r *http.Request) {
	var cfg userconfig.Config
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&cfg); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	if err := userconfig.Save(s.cfg.UserConfigPath, cfg); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, cfg)
}

func (s *Service) republish(w http.ResponseWriter, r *http.Request) {
	var body struct {
		HeadSHA        string `json:"head_sha"`
		BundleArtifact string `json:"bundle_artifact"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.Republish(r.Context(), r.PathValue("id"), body.HeadSHA, body.BundleArtifact)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) getIntent(w http.ResponseWriter, r *http.Request) {
	snap, err := s.snapshot(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Service) listProposals(w http.ResponseWriter, r *http.Request) {
	proposals, err := s.cfg.Store.Proposals(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if proposals == nil {
		proposals = []store.Proposal{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"proposals": proposals})
}

// eventStream replays from Last-Event-ID (or ?after=) and then tails.
func (s *Service) eventStream(w http.ResponseWriter, r *http.Request) {
	intentID := r.PathValue("id")
	if _, err := s.cfg.Store.GetIntent(r.Context(), intentID); err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	after := int64(0)
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			after = n
		}
	}
	if v := r.URL.Query().Get("after"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > after {
			after = n
		}
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, errors.New("streaming unsupported"))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	live := map[int64]bool{}
	for {
		events, err := s.cfg.Store.EventsAfter(r.Context(), intentID, after, 500)
		if err != nil {
			return
		}
		for _, e := range events {
			if live[e.ID] {
				continue
			}
			data, err := json.Marshal(e)
			if err != nil {
				continue
			}
			fmt.Fprintf(w, "id: %d\nevent: minion\ndata: %s\n\n", e.ID, data)
			live[e.ID] = true
			after = e.ID
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (s *Service) resolve(w http.ResponseWriter, r *http.Request) {
	var p struct {
		InterventionID string `json:"intervention_id"`
		Answer         string `json:"answer"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	if err := s.Resolve(r.Context(), r.PathValue("id"), p.InterventionID, p.Answer); err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Service) cancel(w http.ResponseWriter, r *http.Request) {
	if err := s.Cancel(r.Context(), r.PathValue("id")); err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Service) workspace(w http.ResponseWriter, r *http.Request) {
	out, err := s.WorkspaceState(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
}

func (s *Service) steer(w http.ResponseWriter, r *http.Request) {
	var p struct {
		Message string `json:"message"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	id, err := s.Steer(r.Context(), r.PathValue("id"), p.Message)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "request_id": id})
}

func (s *Service) suspend(w http.ResponseWriter, r *http.Request) {
	if err := s.SuspendAgent(r.Context(), r.PathValue("id")); err != nil {
		writeJSONError(w, http.StatusConflict, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "phase": domain.AgentSuspended})
}

func (s *Service) resume(w http.ResponseWriter, r *http.Request) {
	if err := s.ResumeAgent(r.Context(), r.PathValue("id")); err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "phase": domain.AgentRunning})
}

func (s *Service) getArtifact(w http.ResponseWriter, r *http.Request) {
	a, err := s.cfg.Store.GetArtifact(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, a)
}

func (s *Service) artifactContentHandler(w http.ResponseWriter, r *http.Request) {
	a, err := s.cfg.Store.GetArtifact(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	f, err := openArtifact(a)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", a.ContentType)
	w.Header().Set("X-Minion-SHA256", a.SHA256)
	http.ServeContent(w, r, a.Name, a.CreatedAt, f)
}

func (s *Service) registryInfo(w http.ResponseWriter, _ *http.Request) {
	commit, files := s.RegistryInfo()
	if files == nil {
		files = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"commit": commit, "files": files})
}

func (s *Service) promote(w http.ResponseWriter, r *http.Request) {
	out, err := s.PromoteProposal(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// ---------------------------------------------------------------- auth

type actorRequest struct {
	agent    domain.Agent
	intent   domain.Intent
	identity ate.Identity
}

type actorHandler func(http.ResponseWriter, *http.Request, actorRequest)

// authActor derives identity from the token, then binds it to the stored agent
// record. The path and body can never name a different actor.
func (s *Service) authActor(next actorHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := s.cfg.Verifier.Verify(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			writeJSONError(w, http.StatusUnauthorized, err)
			return
		}
		pathAgent := r.PathValue("id")
		if id.ActorName != pathAgent {
			writeJSONError(w, http.StatusForbidden, errors.New("token does not name the requested agent"))
			return
		}
		agent, err := s.cfg.Store.GetAgent(r.Context(), pathAgent)
		if err != nil {
			writeJSONError(w, statusFor(err), err)
			return
		}
		if agent.ActorUID == "" || agent.ActorUID != id.ActorUID {
			writeJSONError(w, http.StatusForbidden, errors.New("token actor uid does not match the stored agent"))
			return
		}
		in, err := s.cfg.Store.GetIntent(r.Context(), agent.IntentID)
		if err != nil {
			writeJSONError(w, statusFor(err), err)
			return
		}
		next(w, r, actorRequest{agent: agent, intent: in, identity: id})
	}
}

// authActorArtifact authorizes a same-intent read.
func (s *Service) authArtifact(next func(http.ResponseWriter, *http.Request, actorRequest)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := s.cfg.Verifier.Verify(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			writeJSONError(w, http.StatusUnauthorized, err)
			return
		}
		a, err := s.cfg.Store.GetArtifact(r.Context(), r.PathValue("id"))
		if err != nil {
			writeJSONError(w, statusFor(err), err)
			return
		}
		agent, err := s.cfg.Store.GetAgent(r.Context(), id.ActorName)
		if err != nil {
			writeJSONError(w, statusFor(err), err)
			return
		}
		if agent.ActorUID != id.ActorUID {
			writeJSONError(w, http.StatusForbidden, errors.New("token actor uid does not match the stored agent"))
			return
		}
		if a.IntentID != agent.IntentID {
			writeJSONError(w, http.StatusForbidden, errors.New("artifact belongs to another intent"))
			return
		}
		in, err := s.cfg.Store.GetIntent(r.Context(), agent.IntentID)
		if err != nil {
			writeJSONError(w, statusFor(err), err)
			return
		}
		next(w, r, actorRequest{agent: agent, intent: in, identity: id})
	}
}

// ---------------------------------------------------------------- internal API

func (s *Service) internalWorkspace(w http.ResponseWriter, _ *http.Request, ar actorRequest) {
	artifacts, err := s.cfg.Store.ArtifactsByIntent(context.Background(), ar.intent.ID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	for _, a := range artifacts {
		if a.Kind != "workspace" || a.AgentID != ar.agent.ID {
			continue
		}
		f, err := openArtifact(a)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, err)
			return
		}
		defer f.Close()
		w.Header().Set("Content-Type", "application/x-git-bundle")
		w.Header().Set("X-Minion-SHA256", a.SHA256)
		w.Header().Set("Content-Length", strconv.FormatInt(a.Size, 10))
		_, _ = io.Copy(w, f)
		return
	}
	writeJSONError(w, http.StatusNotFound, errors.New("no workspace bundle for this agent"))
}

func (s *Service) internalRoleBundle(w http.ResponseWriter, _ *http.Request, ar actorRequest) {
	if s.cfg.Registry == nil {
		writeJSONError(w, http.StatusFailedDependency, errors.New("no registry configured"))
		return
	}
	bundle, sha, err := s.cfg.Registry.RoleBundle(ar.agent.Role)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("X-Minion-SHA256", sha)
	w.Header().Set("Content-Length", strconv.Itoa(len(bundle)))
	_, _ = w.Write(bundle)
}

func (s *Service) internalEvents(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var p struct {
		Events []domain.Event `json:"events"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	events := make([]domain.Event, 0, len(p.Events))
	for _, e := range p.Events {
		// Identity comes from the token and the stored agent, never the body.
		e.IntentID = ar.intent.ID
		e.AgentID = ar.agent.ID
		e.SourceQuality = domain.SourceSystem
		events = append(events, e)
	}
	acked, err := s.cfg.Store.AppendEvents(r.Context(), events)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"acked": acked})
}

// internalRecovery requeues every prompt the controller had marked sent. A
// cold-booted actor asks for it, because the reverts and restarts it survived
// are the only evidence of turns that never finished.
func (s *Service) internalRecovery(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	ids, err := s.cfg.Store.RequeueInFlightPrompts(r.Context(), ar.agent.ID)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	if len(ids) > 0 {
		if err := s.event(r.Context(), ar.intent.ID, ar.agent.ID, "prompts_requeued", domain.SourceSystem, map[string]any{
			"request_ids": ids,
		}); err != nil {
			writeJSONError(w, statusFor(err), err)
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"requeued": ids})
}

func (s *Service) internalHeartbeat(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var hb struct {
		SessionID     string  `json:"session_id"`
		CostUSD       float64 `json:"cost_usd"`
		Activity      string  `json:"activity"`
		Settled       bool    `json:"settled"`
		InboxPending  int     `json:"inbox_pending"`
		ActiveTools   int     `json:"active_tools"`
		OutboxPending int     `json:"outbox_pending"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&hb); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	if hb.SessionID != "" && hb.SessionID != ar.agent.OMPSessionID {
		if err := s.cfg.Store.SetAgentActor(r.Context(), ar.agent.ID, ar.agent.ActorUID, hb.SessionID); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err)
			return
		}
		if err := s.event(r.Context(), ar.intent.ID, ar.agent.ID, "omp_session_bound", domain.SourceSystem, map[string]any{
			"session_id": hb.SessionID,
		}); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err)
			return
		}
	}
	if hb.CostUSD > 0 {
		if err := s.cfg.Store.SetAgentCost(r.Context(), ar.agent.ID, hb.CostUSD); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err)
			return
		}
	}
	if hb.Activity != "" && hb.Activity != ar.agent.Activity {
		if !isStickyActivity(ar.agent.Activity) || isStickyActivity(hb.Activity) {
			if err := s.cfg.Store.SetAgentActivity(r.Context(), ar.agent.ID, hb.Activity); err != nil {
				writeJSONError(w, http.StatusInternalServerError, err)
				return
			}
			if err := s.event(r.Context(), ar.intent.ID, ar.agent.ID, "agent_activity", domain.SourceSystem, map[string]any{
				"activity": hb.Activity,
			}); err != nil {
				writeJSONError(w, http.StatusInternalServerError, err)
				return
			}
		}
	}
	if err := s.cfg.Store.TouchHeartbeat(r.Context(), ar.agent.ID, 0); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	if cost, err := s.cfg.Store.TreeCost(r.Context(), ar.intent.ID); err == nil {
		_ = s.cfg.Store.SetIntentCost(r.Context(), ar.intent.ID, cost)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Service) internalArtifactUpload(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	kind := r.URL.Query().Get("kind")
	name := r.URL.Query().Get("name")
	wantSHA := r.URL.Query().Get("sha256")
	if kind == "" || name == "" || wantSHA == "" {
		writeJSONError(w, http.StatusBadRequest, errors.New("kind, name and sha256 are required"))
		return
	}
	limit := int64(16 << 20)
	if kind == "bundle" || kind == "workspace" || kind == "result" || kind == "evolution" {
		limit = 256 << 20
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		writeJSONError(w, http.StatusRequestEntityTooLarge, err)
		return
	}
	sum := sha256.Sum256(body)
	if hex.EncodeToString(sum[:]) != strings.ToLower(wantSHA) {
		writeJSONError(w, http.StatusBadRequest, errors.New("body does not match the declared sha256"))
		return
	}
	a, err := s.PutArtifact(r.Context(), ar.intent, ar.agent.ID, kind, name, "application/octet-stream", body)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": a.ID, "sha256": a.SHA256, "size": a.Size})
}

func (s *Service) internalSpawn(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var p SpawnPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	if p.ToolCallID == "" {
		p.ToolCallID = r.Header.Get("X-Minion-Tool-Call")
	}
	if p.ToolCallID == "" {
		writeJSONError(w, http.StatusBadRequest, errors.New("missing X-Minion-Tool-Call header"))
		return
	}
	out, err := s.Spawn(r.Context(), ar.agent.ID, p)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(out)
}

func (s *Service) internalMessage(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var p struct {
		AgentID string `json:"agent_id"`
		Message string `json:"message"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	target, err := s.cfg.Store.GetAgent(r.Context(), p.AgentID)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	if target.IntentID != ar.intent.ID {
		writeJSONError(w, http.StatusForbidden, errors.New("agent belongs to another intent"))
		return
	}
	direct := (target.ParentAgentID != nil && *target.ParentAgentID == ar.agent.ID) ||
		(ar.agent.ParentAgentID != nil && *ar.agent.ParentAgentID == target.ID)
	if !direct {
		writeJSONError(w, http.StatusForbidden, errors.New("messages are limited to a direct parent or child"))
		return
	}
	id, err := s.Steer(r.Context(), target.ID, "Message from "+ar.agent.ID+":\n\n"+p.Message)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queued": true, "request_id": id})
}

func (s *Service) internalResult(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var p PublishResultPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.PublishResult(r.Context(), ar.agent.ID, p)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(out)
}

func (s *Service) internalReview(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var p SubmitReviewPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.SubmitReview(r.Context(), ar.agent.ID, p)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(out)
}

func (s *Service) internalIntervention(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var p struct {
		Question string `json:"question"`
		Context  string `json:"context"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.AskHuman(r.Context(), ar.agent.ID, p.Question, p.Context)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(out)
}

func (s *Service) internalComplete(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var p struct {
		Summary string `json:"summary"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.CompleteIntent(r.Context(), ar.agent.ID, p.Summary)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) internalEvolution(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	var p EvolutionPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.PublishEvolution(r.Context(), ar.agent.ID, p)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(out)
}

func (s *Service) internalChildren(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	children, err := s.cfg.Store.Children(r.Context(), ar.agent.ID)
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	type childView struct {
		ID       string `json:"id"`
		Role     string `json:"role"`
		Phase    string `json:"phase"`
		Activity string `json:"activity"`
		HeadSHA  string `json:"head_sha"`
		PRURL    string `json:"pr_url"`
		Verdict  string `json:"review_verdict"`
	}
	out := make([]childView, 0, len(children))
	for _, c := range children {
		v := childView{ID: c.ID, Role: c.Role, Phase: c.Phase, Activity: c.Activity, HeadSHA: c.HeadSHA, PRURL: c.PRURL}
		if c.HeadSHA != "" {
			if rev, err := s.cfg.Store.ReviewFor(r.Context(), c.ID, c.HeadSHA); err == nil {
				v.Verdict = rev.Verdict
			}
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, map[string]any{"children": out})
}

// internalActions answers which host tool calls the controller already
// recorded, so recovery never repeats them.
func (s *Service) internalActions(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	ids := strings.Split(r.URL.Query().Get("ids"), ",")
	out := map[string]map[string]any{}
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if s.recordedSpawn(r.Context(), ar.agent.ID, id) {
			out[id] = map[string]any{"done": true, "result": "spawn already recorded"}
			continue
		}
		out[id] = map[string]any{"done": false}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) recordedSpawn(ctx context.Context, parentID, toolCallID string) bool {
	ok, err := s.cfg.Store.SpawnRecorded(ctx, parentID, toolCallID)
	if err != nil {
		s.logf("spawn lookup: %v", err)
		return false
	}
	return ok
}

func (s *Service) internalArtifact(w http.ResponseWriter, r *http.Request, ar actorRequest) {
	a, err := s.cfg.Store.GetArtifact(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSONError(w, statusFor(err), err)
		return
	}
	f, err := openArtifact(a)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", a.ContentType)
	_, _ = io.Copy(w, io.LimitReader(f, 64<<10))
}

// openArtifact opens a stored artifact for reading.
func openArtifact(a domain.Artifact) (*os.File, error) {
	return os.Open(a.Path)
}
