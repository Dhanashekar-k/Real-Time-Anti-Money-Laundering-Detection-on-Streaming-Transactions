-- Study overlay (M10 B3): applied AFTER postgres_schema.sql, ONLY to the triage-study database
-- (aml_m10_study). It is not part of the case-store contract and the main database never has it.
--
-- Shape of the study database: every reviewer R1..R5 is a tenant. Each reviewer gets their OWN copy
-- of their 20 cases plus 2 practice cases (so a case can be decided by several reviewers, and
-- row-level security alone keeps a reviewer to their own 22). `study_assignments` says, per copy,
-- which mode the server shows it in and in which order.
-- Ground truth lives in `study_truth`, which `aml_api` cannot read: it has no grant, and nothing
-- else in this file gives it one.
BEGIN;

-- A tenant holds copies of the same alerts, so a transaction id is unique per tenant, not globally.
ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_pkey;
ALTER TABLE alerts ADD PRIMARY KEY (bank_id, tx_id);

CREATE TABLE IF NOT EXISTS study_assignments (
    bank_id         TEXT   NOT NULL,                       -- the reviewer's tenant: R1..R5
    case_id         BIGINT PRIMARY KEY REFERENCES cases(case_id),
    source_case_id  BIGINT NOT NULL,                       -- the M06 case this is a copy of
    mode            TEXT   NOT NULL CHECK (mode IN ('baseline', 'assisted')),
    position        INT    NOT NULL CHECK (position >= 1),
    practice        BOOLEAN NOT NULL DEFAULT false,
    UNIQUE (bank_id, position),
    UNIQUE (bank_id, source_case_id)
);

-- Ground truth for the export: service role only.
CREATE TABLE IF NOT EXISTS study_truth (
    source_case_id  BIGINT PRIMARY KEY,
    is_laundering   BOOLEAN NOT NULL,
    pattern_type    TEXT,                                  -- NULL for a false positive
    origin_bank     TEXT    NOT NULL,                      -- A or B in the M06 database
    pool            TEXT    NOT NULL CHECK (pool IN ('study', 'practice'))
);

-- Three Likert answers after the last case, once per reviewer.
CREATE TABLE IF NOT EXISTS study_likert (
    bank_id           TEXT PRIMARY KEY,
    reviewer          TEXT NOT NULL,
    trusted_summary   INT  NOT NULL CHECK (trusted_summary BETWEEN 1 AND 5),
    graph_helped      INT  NOT NULL CHECK (graph_helped BETWEEN 1 AND 5),
    would_use         INT  NOT NULL CHECK (would_use BETWEEN 1 AND 5),
    at                TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE study_assignments ENABLE ROW LEVEL SECURITY;
ALTER TABLE study_assignments FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_assignments ON study_assignments;
CREATE POLICY tenant_assignments ON study_assignments FOR SELECT TO aml_api
    USING (bank_id = current_setting('app.bank_id', true));

ALTER TABLE study_likert ENABLE ROW LEVEL SECURITY;
ALTER TABLE study_likert FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_likert_read ON study_likert;
CREATE POLICY tenant_likert_read ON study_likert FOR SELECT TO aml_api
    USING (bank_id = current_setting('app.bank_id', true));
DROP POLICY IF EXISTS tenant_likert_write ON study_likert;
CREATE POLICY tenant_likert_write ON study_likert FOR INSERT TO aml_api
    WITH CHECK (bank_id = current_setting('app.bank_id', true)
                AND reviewer = current_setting('app.user_id', true));

GRANT SELECT ON study_assignments TO aml_api;
GRANT SELECT, INSERT ON study_likert TO aml_api;
REVOKE ALL ON study_truth FROM PUBLIC, aml_api;
GRANT SELECT, INSERT, UPDATE, DELETE ON study_assignments, study_truth, study_likert TO aml_service;

COMMIT;
