-- Tenant-isolation and maker-checker test for contracts/postgres_schema.sql (v2).
-- Run against an EMPTY throwaway database after applying the schema:
--   psql -v ON_ERROR_STOP=1 -d aml_test -f contracts/postgres_schema.sql
--   psql -v ON_ERROR_STOP=1 -d aml_test -f contracts/rls_isolation_test.sql
-- Exits non-zero on the first failed expectation. M05's isolation test wraps this file.

INSERT INTO cases (bank_id, subject_key, case_day, max_score)
VALUES ('A', 'a1', '2022-09-01', 0.90), ('A', 'a2', '2022-09-01', 0.80), ('B', 'b1', '2022-09-01', 0.95);
INSERT INTO case_drafts (case_id, attempt, model, prompt_version, validator_status)
SELECT case_id, 1, 'claude-haiku-5-5', 'v1', 'pass' FROM cases;
INSERT INTO qa_samples (bank_id, tx_id, source, score, threshold, sampling_rate, event_ts_ms,
                        sender_key, receiver_key, amount_paid_usd_cents, feature_values,
                        top_contribs, model_version)
SELECT bank, tx, 'below_threshold', 0.2, 0.3, 0.02, 0, 's', 'r', 1, '{}', '[]', '3'
  FROM (VALUES ('A', 1), ('A', 2), ('B', 3)) AS v(bank, tx);

-- Remember the case ids as session settings, so the checks below don't need to switch roles
SELECT set_config('test.a_case', (SELECT case_id FROM cases WHERE subject_key = 'a1')::text, false),
       set_config('test.a2_case', (SELECT case_id FROM cases WHERE subject_key = 'a2')::text, false),
       set_config('test.b_case', (SELECT case_id FROM cases WHERE subject_key = 'b1')::text, false),
       set_config('test.a_draft', (SELECT d.draft_id FROM case_drafts d JOIN cases c USING (case_id)
                                    WHERE c.subject_key = 'a1')::text, false),
       set_config('test.a2_draft', (SELECT d.draft_id FROM case_drafts d JOIN cases c USING (case_id)
                                     WHERE c.subject_key = 'a2')::text, false);

SET ROLE aml_api;

DO $$
DECLARE n int; a_case bigint; b_case bigint; a2_case bigint; a_draft bigint; a2_draft bigint;
BEGIN
    -- 1. No tenant set: fail closed
    SELECT count(*) INTO n FROM cases;
    IF n <> 0 THEN RAISE EXCEPTION 'T1 no app.bank_id should see 0 cases, saw %', n; END IF;

    -- 2. Analyst at bank A
    PERFORM set_config('app.bank_id', 'A', true), set_config('app.role', 'analyst', true),
            set_config('app.user_id', 'ann', true);
    SELECT count(*) INTO n FROM cases;
    IF n <> 2 THEN RAISE EXCEPTION 'T2 bank A should see 2 cases, saw %', n; END IF;
    SELECT count(*) INTO n FROM case_drafts d JOIN cases c USING (case_id) WHERE c.bank_id = 'B';
    IF n <> 0 THEN RAISE EXCEPTION 'T3 bank A sees % bank B drafts', n; END IF;
    a_case := current_setting('test.a_case')::bigint;
    b_case := current_setting('test.b_case')::bigint;

    BEGIN
        INSERT INTO decisions (case_id, reviewer, decision, reason_code) VALUES (b_case, 'ann', 'dismiss', 'legitimate_activity');
        RAISE EXCEPTION 'T4 bank A analyst wrote a decision on a bank B case';
    EXCEPTION WHEN insufficient_privilege THEN NULL;  -- RLS violation is SQLSTATE 42501
    END;
    BEGIN
        INSERT INTO decisions (case_id, reviewer, decision, reason_code) VALUES (a_case, 'mallory', 'dismiss', 'legitimate_activity');
        RAISE EXCEPTION 'T5 a decision was recorded under another user''s name';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    INSERT INTO decisions (case_id, reviewer, decision, reason_code) VALUES (a_case, 'ann', 'dismiss', 'legitimate_activity');

    -- 3. Maker-checker on a threshold change
    INSERT INTO approvals (bank_id, kind, payload, proposed_by)
    VALUES ('A', 'threshold_change', '{"threshold": 0.70}', 'ann');
    PERFORM set_config('app.user_id', 'al', true);       -- a different analyst tries to approve
    UPDATE approvals SET status = 'approved', decided_by = 'al', decided_at = now();
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 0 THEN RAISE EXCEPTION 'T6 an analyst approved a change'; END IF;

    PERFORM set_config('app.role', 'supervisor', true),  -- the proposer, now as supervisor
            set_config('app.user_id', 'ann', true);
    BEGIN
        UPDATE approvals SET status = 'approved', decided_by = 'ann', decided_at = now();
        RAISE EXCEPTION 'T7 the proposer approved their own change';
    EXCEPTION WHEN check_violation THEN NULL;
    END;

    PERFORM set_config('app.user_id', 'sam', true);
    UPDATE approvals SET status = 'approved', decided_by = 'sam', decided_at = now();
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 1 THEN RAISE EXCEPTION 'T8 a different supervisor could not approve'; END IF;

    -- 4. Supervisor at bank B sees nothing of bank A
    PERFORM set_config('app.bank_id', 'B', true), set_config('app.user_id', 'bob', true);
    SELECT count(*) INTO n FROM approvals;
    IF n <> 0 THEN RAISE EXCEPTION 'T9 bank B sees % bank A approvals', n; END IF;
    SELECT count(*) INTO n FROM decisions;
    IF n <> 0 THEN RAISE EXCEPTION 'T10 bank B sees % bank A decisions', n; END IF;

    -- 5. The outbox is not reachable from the API role
    BEGIN
        PERFORM 1 FROM case_jobs LIMIT 1;
        RAISE EXCEPTION 'T11 aml_api can read case_jobs';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;


    -- 6. Contract 2.3 (M07). Back to an analyst at bank A.
    PERFORM set_config('app.bank_id', 'A', true), set_config('app.role', 'analyst', true),
            set_config('app.user_id', 'ann', true);
    a2_case := current_setting('test.a2_case')::bigint;
    a_draft := current_setting('test.a_draft')::bigint;
    a2_draft := current_setting('test.a2_draft')::bigint;

    BEGIN
        INSERT INTO audit_log (bank_id, actor, action) VALUES ('A', 'reviewer:ann', 'threshold_proposed');
    EXCEPTION WHEN insufficient_privilege THEN
        RAISE EXCEPTION 'T12 an audit row with no case was refused for the user''s own bank';
    END;
    SELECT count(*) INTO n FROM audit_log WHERE case_id IS NULL;
    IF n <> 1 THEN RAISE EXCEPTION 'T12 bank A should see its 1 case-less audit row, saw %', n; END IF;

    BEGIN
        INSERT INTO audit_log (bank_id, actor, action) VALUES ('B', 'reviewer:ann', 'x');
        RAISE EXCEPTION 'T13 an audit row was written for another bank';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        INSERT INTO audit_log (actor, action) VALUES ('reviewer:ann', 'x');
        RAISE EXCEPTION 'T13 an audit row with neither case nor bank was written';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        INSERT INTO audit_log (case_id, bank_id, actor, action) VALUES (a_case, 'B', 'reviewer:ann', 'x');
        RAISE EXCEPTION 'T13 an audit row of a bank A case was filed under bank B';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        INSERT INTO audit_log (case_id, bank_id, actor, action) VALUES (b_case, 'A', 'reviewer:ann', 'x');
        RAISE EXCEPTION 'T13 an audit row was written on another bank''s case';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;

    BEGIN
        INSERT INTO audit_log (case_id, actor, action) VALUES (a_case, 'reviewer:mallory', 'x');
        RAISE EXCEPTION 'T14 an audit row was written under another user''s name';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        INSERT INTO audit_log (case_id, actor, action) VALUES (a_case, 'system:alerts', 'x');
        RAISE EXCEPTION 'T14 the API wrote an audit row as a system service';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;

    BEGIN
        INSERT INTO decisions (case_id, reviewer, decision, reason_code, draft_id)
        VALUES (a2_case, 'ann', 'dismiss', 'legitimate_activity', a_draft);
        RAISE EXCEPTION 'T15 a decision cites another case''s draft';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO decisions (case_id, reviewer, decision, reason_code)
        VALUES (a2_case, 'ann', 'dismiss', 'layering_pattern');
        RAISE EXCEPTION 'T16 a dismissal carries an escalation reason code';
    EXCEPTION WHEN check_violation THEN NULL;
    END;

    BEGIN
        INSERT INTO draft_feedback (case_id, draft_id, reviewer, verdict)
        VALUES (a2_case, a_draft, 'ann', 'accepted');
        RAISE EXCEPTION 'T17 feedback cites another case''s draft';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO draft_feedback (case_id, draft_id, reviewer, verdict, in_eval_set)
        VALUES (a2_case, a2_draft, 'ann', 'accepted', true);
        RAISE EXCEPTION 'T18 the API marked feedback as part of the eval set';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        INSERT INTO draft_feedback (case_id, draft_id, reviewer, verdict, reason_codes)
        VALUES (a2_case, a2_draft, 'ann', 'rejected', ARRAY['unclear', 'made_up']);
        RAISE EXCEPTION 'T19 an unknown feedback reason code was stored';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO draft_feedback (case_id, draft_id, reviewer, verdict, reason_codes)
        VALUES (a2_case, a2_draft, 'ann', 'rejected', ARRAY['unclear']);
    EXCEPTION WHEN insufficient_privilege THEN
        RAISE EXCEPTION 'T19 a valid feedback row was refused';
    END;

    BEGIN
        INSERT INTO study_events (case_id, reviewer, ui_mode, event)
        VALUES (a_case, 'mallory', 'assisted', 'view_start');
        RAISE EXCEPTION 'T20 a study event was recorded under another user''s name';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;

    -- 7. QA review: own name, once, own bank
    BEGIN
        UPDATE qa_samples SET reviewer = 'mallory', verdict = 'suspicious', reviewed_at = now()
         WHERE tx_id = 1;
        RAISE EXCEPTION 'T21 a QA verdict was recorded under another user''s name';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    PERFORM set_config('app.user_id', 'sim:ann', true);
    BEGIN
        UPDATE qa_samples SET reviewer = 'sim:ann', verdict = 'suspicious', reviewed_at = now()
         WHERE tx_id = 1;
        RAISE EXCEPTION 'T21 the API wrote a verdict under the simulated reviewer''s prefix';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    PERFORM set_config('app.user_id', 'ann', true);
    UPDATE qa_samples SET reviewer = 'ann', verdict = 'suspicious', reviewed_at = now()
     WHERE tx_id = 1;
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 1 THEN RAISE EXCEPTION 'T22 a reviewer could not record a QA verdict'; END IF;
    UPDATE qa_samples SET reviewer = 'ann', verdict = 'not_suspicious', reviewed_at = now()
     WHERE tx_id = 1;
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 0 THEN RAISE EXCEPTION 'T23 a QA verdict was overwritten'; END IF;
    UPDATE qa_samples SET reviewer = 'ann', verdict = 'suspicious', reviewed_at = now()
     WHERE tx_id = 3;
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 0 THEN RAISE EXCEPTION 'T24 bank A reviewed a bank B QA sample'; END IF;
    SELECT count(*) INTO n FROM qa_samples;
    IF n <> 2 THEN RAISE EXCEPTION 'T24 bank A should see 2 QA samples, saw %', n; END IF;

    -- 8. Maker-checker: the same person in another spelling; a decision filled in by the proposer
    INSERT INTO approvals (bank_id, kind, payload, proposed_by)
    VALUES ('A', 'threshold_change', '{"threshold": 0.60}', 'ann');
    PERFORM set_config('app.role', 'supervisor', true), set_config('app.user_id', ' Ann ', true);
    BEGIN
        UPDATE approvals SET status = 'approved', decided_by = ' Ann ', decided_at = now()
         WHERE status = 'proposed';
        RAISE EXCEPTION 'T25 the proposer approved their own change under another spelling';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    PERFORM set_config('app.role', 'analyst', true), set_config('app.user_id', 'ann', true);
    BEGIN
        INSERT INTO approvals (bank_id, kind, payload, proposed_by, decided_by)
        VALUES ('A', 'threshold_change', '{"threshold": 0.50}', 'ann', 'sam');
        RAISE EXCEPTION 'T26 a proposal arrived with its decider already filled in';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;

    -- 9. The times that decide what a decision covers, and when things happened, are the server's
    BEGIN
        INSERT INTO decisions (case_id, reviewer, decision, reason_code, decided_at)
        VALUES (a2_case, 'ann', 'dismiss', 'other_benign', now() + interval '1 day');
        RAISE EXCEPTION 'T30 the API chose the time of a decision';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        INSERT INTO study_events (case_id, reviewer, ui_mode, event, at)
        VALUES (a_case, 'ann', 'assisted', 'view_start', now() + interval '1 day');
        RAISE EXCEPTION 'T31 the API chose the time of a study event';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        INSERT INTO audit_log (case_id, actor, action, at)
        VALUES (a_case, 'reviewer:ann', 'x', now() - interval '1 day');
        RAISE EXCEPTION 'T32 the API chose the time of an audit row';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        INSERT INTO study_events (case_id, reviewer, ui_mode, event)
        VALUES (a_case, 'ann', 'assisted', 'view_start');
        INSERT INTO decisions (case_id, reviewer, decision, reason_code, view_started_at)
        VALUES (a2_case, 'ann', 'dismiss', 'other_benign', now());
    EXCEPTION WHEN insufficient_privilege THEN
        RAISE EXCEPTION 'T30 an ordinary decision or study event was refused';
    END;
END
$$;

RESET ROLE;

-- 9. Rules that bind the services too (they bypass RLS, not constraints)
DO $$
DECLARE id bigint;
BEGIN
    BEGIN
        UPDATE approvals SET status = 'applied', decided_by = NULL WHERE status = 'proposed';
        RAISE EXCEPTION 'T27 a change was marked applied with nobody having decided it';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    SELECT approval_id INTO id FROM approvals WHERE status = 'approved' LIMIT 1;
    BEGIN
        INSERT INTO bank_thresholds (bank_id, threshold_version, model_version, threshold, approval_id)
        VALUES ('B', 'tv-cross', '3', 0.7, id);
        RAISE EXCEPTION 'T29 bank A''s approval produced a threshold for bank B';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    INSERT INTO bank_thresholds (bank_id, threshold_version, model_version, threshold, approval_id)
    VALUES ('A', 'tv-first', '3', 0.7, id);
    BEGIN
        INSERT INTO bank_thresholds (bank_id, threshold_version, model_version, threshold, approval_id)
        VALUES ('A', 'tv-second', '3', 0.6, id);
        RAISE EXCEPTION 'T28 one approval produced two threshold rows';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;

    RAISE NOTICE 'rls_isolation_test: all 32 checks passed';
END
$$;
