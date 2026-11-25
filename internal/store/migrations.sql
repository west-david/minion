-- Minion durable state. Every write that changes a read-model value commits in
-- the same transaction as the event that explains it.

CREATE TABLE IF NOT EXISTS intents (
    id          TEXT PRIMARY KEY,
    objective   TEXT NOT NULL,
    repo        TEXT NOT NULL,
    base_branch TEXT NOT NULL,
    acceptance  BLOB NOT NULL,
    distill     INTEGER NOT NULL DEFAULT 0,
    ticket      TEXT NOT NULL DEFAULT '',
    limits      BLOB NOT NULL,
    phase       TEXT NOT NULL,
    cost_usd    REAL NOT NULL DEFAULT 0,
    reason      TEXT NOT NULL DEFAULT '',
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agents (
    id                 TEXT PRIMARY KEY,
    intent_id          TEXT NOT NULL REFERENCES intents(id),
    parent_agent_id    TEXT REFERENCES agents(id),
    review_of          TEXT REFERENCES agents(id),
    depth              INTEGER NOT NULL,
    role               TEXT NOT NULL,
    template           TEXT NOT NULL,
    phase              TEXT NOT NULL,
    activity           TEXT NOT NULL,
    actor_uid          TEXT NOT NULL DEFAULT '',
    omp_session_id     TEXT NOT NULL DEFAULT '',
    branch             TEXT NOT NULL DEFAULT '',
    pr_url             TEXT NOT NULL DEFAULT '',
    head_sha           TEXT NOT NULL DEFAULT '',
    base_sha           TEXT NOT NULL DEFAULT '',
    cost_usd           REAL NOT NULL DEFAULT 0,
    ci_repairs         INTEGER NOT NULL DEFAULT 0,
    review_round       INTEGER NOT NULL DEFAULT 0,
    objective          TEXT NOT NULL DEFAULT '',
    last_heartbeat_at  TEXT,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS agents_by_intent ON agents(intent_id);

-- One row per logical event. (intent_id, event_uid) is unique so an actor's
-- event retry never duplicates a history record.
CREATE TABLE IF NOT EXISTS events (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    event_uid      TEXT NOT NULL,
    intent_id      TEXT NOT NULL REFERENCES intents(id),
    agent_id       TEXT NOT NULL DEFAULT '',
    type           TEXT NOT NULL,
    source_quality TEXT NOT NULL,
    payload        BLOB NOT NULL,
    created_at     TEXT NOT NULL,
    UNIQUE (intent_id, event_uid)
);

CREATE INDEX IF NOT EXISTS events_by_intent ON events(intent_id, id);

CREATE TABLE IF NOT EXISTS artifacts (
    id           TEXT PRIMARY KEY,
    intent_id    TEXT NOT NULL REFERENCES intents(id),
    agent_id     TEXT NOT NULL DEFAULT '',
    kind         TEXT NOT NULL,
    name         TEXT NOT NULL,
    path         TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    content_type TEXT NOT NULL,
    size         INTEGER NOT NULL,
    created_at   TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS artifacts_by_intent ON artifacts(intent_id);

-- Prompt delivery is at-least-once over the wire, exactly-once here. done_at
-- is the actor's completion evidence: a sent row whose request never finished
-- is requeued after a revert, so a lost turn is repeated rather than dropped.
CREATE TABLE IF NOT EXISTS prompts (
    agent_id   TEXT NOT NULL REFERENCES agents(id),
    request_id TEXT NOT NULL,
    message    TEXT NOT NULL,
    status     TEXT NOT NULL,
    created_at TEXT NOT NULL,
    sent_at    TEXT,
    done_at    TEXT,
    PRIMARY KEY (agent_id, request_id)
);

-- The snapshot last delivered to a parent. A wake whose snapshot is unchanged
-- costs no model call, because delivery is keyed on the fingerprint below.
CREATE TABLE IF NOT EXISTS parent_updates (
    agent_id    TEXT PRIMARY KEY REFERENCES agents(id),
    fingerprint TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS actor_outbox_acks (
    agent_id  TEXT NOT NULL REFERENCES agents(id),
    event_uid TEXT NOT NULL,
    acked_at  TEXT NOT NULL,
    PRIMARY KEY (agent_id, event_uid)
);

CREATE TABLE IF NOT EXISTS interventions (
    id          TEXT PRIMARY KEY,
    intent_id   TEXT NOT NULL REFERENCES intents(id),
    agent_id    TEXT NOT NULL DEFAULT '',
    question    TEXT NOT NULL,
    context     TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL,
    answer      TEXT NOT NULL DEFAULT '',
    created_at  TEXT NOT NULL,
    resolved_at TEXT
);

CREATE INDEX IF NOT EXISTS interventions_by_intent ON interventions(intent_id, status);

-- Spawn admission is keyed by the agent tool call that asked for it. A host
-- tool retry with the same id returns the child that already exists.
CREATE TABLE IF NOT EXISTS spawn_requests (
    intent_id       TEXT NOT NULL REFERENCES intents(id),
    parent_agent_id TEXT NOT NULL REFERENCES agents(id),
    tool_call_id    TEXT NOT NULL,
    child_agent_id  TEXT NOT NULL REFERENCES agents(id),
    created_at      TEXT NOT NULL,
    PRIMARY KEY (intent_id, parent_agent_id, tool_call_id)
);

CREATE TABLE IF NOT EXISTS results (
    id         TEXT PRIMARY KEY,
    intent_id  TEXT NOT NULL REFERENCES intents(id),
    agent_id   TEXT NOT NULL REFERENCES agents(id),
    summary    TEXT NOT NULL,
    title      TEXT NOT NULL,
    head_sha   TEXT NOT NULL,
    evidence   TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS results_by_intent ON results(intent_id);

CREATE TABLE IF NOT EXISTS reviews (
    coder_agent_id  TEXT NOT NULL REFERENCES agents(id),
    head_sha        TEXT NOT NULL,
    review_agent_id TEXT NOT NULL REFERENCES agents(id),
    verdict         TEXT NOT NULL,
    summary         TEXT NOT NULL,
    findings        TEXT NOT NULL DEFAULT '[]',
    evidence        TEXT NOT NULL DEFAULT '{}',
    created_at      TEXT NOT NULL,
    PRIMARY KEY (coder_agent_id, head_sha)
);

CREATE TABLE IF NOT EXISTS checks (
    repo       TEXT NOT NULL,
    head_sha   TEXT NOT NULL,
    name       TEXT NOT NULL,
    status     TEXT NOT NULL,
    conclusion TEXT NOT NULL DEFAULT '',
    details    TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (repo, head_sha, name)
);

CREATE TABLE IF NOT EXISTS proposals (
    id          TEXT PRIMARY KEY,
    intent_id   TEXT NOT NULL REFERENCES intents(id),
    agent_id    TEXT NOT NULL REFERENCES agents(id),
    kind        TEXT NOT NULL,
    name        TEXT NOT NULL,
    branch      TEXT NOT NULL,
    pr_url      TEXT NOT NULL,
    head_sha    TEXT NOT NULL,
    status      TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    promoted_at TEXT
);

CREATE INDEX IF NOT EXISTS proposals_by_intent ON proposals(intent_id);
