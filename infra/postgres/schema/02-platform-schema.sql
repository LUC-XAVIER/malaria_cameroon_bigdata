-- T04: schémas et tables de la plateforme.
-- Ce script s’exécute après 01-create-databases.sh sur la base PLATFORM_DB.
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.runs (
    run_id       text PRIMARY KEY,
    dag_run_id   text,
    git_commit   text,
    status       text NOT NULL DEFAULT 'running'
                 CHECK (status IN ('running', 'success', 'failed')),
    sources      text[] NOT NULL DEFAULT '{}',
    started_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz,
    error_message text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ops_runs_finished_after_start
        CHECK (finished_at IS NULL OR finished_at >= started_at),
    CONSTRAINT ops_runs_status_finish
        CHECK ((status = 'running' AND finished_at IS NULL)
            OR (status <> 'running' AND finished_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS ops_runs_latest_success_idx
    ON ops.runs (finished_at DESC)
    WHERE status = 'success';

CREATE TABLE IF NOT EXISTS ops.quality_checks (
    check_id       bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id         text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    stage          text NOT NULL CHECK (stage IN ('bronze', 'silver', 'analytics')),
    source_id      text,
    table_name     text,
    rule_name      text NOT NULL,
    rows_checked   bigint NOT NULL DEFAULT 0 CHECK (rows_checked >= 0),
    rows_failed    bigint NOT NULL DEFAULT 0 CHECK (rows_failed >= 0),
    passed         boolean NOT NULL,
    details        jsonb NOT NULL DEFAULT '{}'::jsonb,
    checked_at     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT quality_failed_not_over_checked CHECK (rows_failed <= rows_checked)
);
CREATE INDEX IF NOT EXISTS quality_checks_run_idx
    ON ops.quality_checks (run_id, checked_at);

CREATE TABLE IF NOT EXISTS silver.panel_country_year (
    run_id                    text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    iso3                      char(3) NOT NULL CHECK (iso3 ~ '^[A-Z]{3}$'),
    country_name              text NOT NULL,
    who_region                text,
    year                      smallint NOT NULL CHECK (year BETWEEN 1900 AND 2200),
    cases_estimated           numeric(18,4) CHECK (cases_estimated IS NULL OR cases_estimated >= 0),
    cases_reported            bigint CHECK (cases_reported IS NULL OR cases_reported >= 0),
    incidence_per_1000_at_risk numeric(12,4) CHECK (incidence_per_1000_at_risk IS NULL OR incidence_per_1000_at_risk >= 0),
    population                bigint CHECK (population IS NULL OR population >= 0),
    rain_mm_mean              numeric(12,4) CHECK (rain_mm_mean IS NULL OR rain_mm_mean >= 0),
    temp_c_mean               numeric(8,4),
    gdp_per_capita            numeric(18,4) CHECK (gdp_per_capita IS NULL OR gdp_per_capita >= 0),
    rural_share_pct           numeric(7,4) CHECK (rural_share_pct IS NULL OR rural_share_pct BETWEEN 0 AND 100),
    health_spend_pct_gdp       numeric(7,4) CHECK (health_spend_pct_gdp IS NULL OR health_spend_pct_gdp BETWEEN 0 AND 100),
    itn_coverage_pct          numeric(7,4) CHECK (itn_coverage_pct IS NULL OR itn_coverage_pct BETWEEN 0 AND 100),
    loaded_at                 timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, iso3, year)
);
CREATE INDEX IF NOT EXISTS panel_country_year_lookup_idx
    ON silver.panel_country_year (iso3, year);

CREATE TABLE IF NOT EXISTS analytics.d1_trends (
    run_id                    text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    iso3                      char(3) NOT NULL CHECK (iso3 ~ '^[A-Z]{3}$'),
    year                      smallint NOT NULL,
    cases_estimated           numeric(18,4) CHECK (cases_estimated IS NULL OR cases_estimated >= 0),
    incidence_per_1000_at_risk numeric(12,4) CHECK (incidence_per_1000_at_risk IS NULL OR incidence_per_1000_at_risk >= 0),
    rank_by_incidence         integer CHECK (rank_by_incidence IS NULL OR rank_by_incidence > 0),
    PRIMARY KEY (run_id, iso3, year)
);

CREATE TABLE IF NOT EXISTS analytics.d2_notification (
    run_id              text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    iso3                char(3) NOT NULL CHECK (iso3 ~ '^[A-Z]{3}$'),
    year                smallint NOT NULL,
    cases_estimated     numeric(18,4) CHECK (cases_estimated IS NULL OR cases_estimated >= 0),
    cases_reported      bigint CHECK (cases_reported IS NULL OR cases_reported >= 0),
    -- Do not cap reporting at 100: reported cases can exceed an estimate.
    reporting_rate_pct  numeric(10,4) CHECK (reporting_rate_pct IS NULL OR reporting_rate_pct >= 0),
    -- Gap may be negative when reported cases exceed estimated cases.
    notification_gap_pct numeric(10,4),
    rank_by_gap         integer CHECK (rank_by_gap IS NULL OR rank_by_gap > 0),
    PRIMARY KEY (run_id, iso3, year)
);

CREATE TABLE IF NOT EXISTS analytics.g_coefficients (
    run_id      text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    model       text NOT NULL CHECK (model IN ('G1', 'G2')),
    variable    text NOT NULL,
    coefficient numeric(20,8) NOT NULL,
    p_value     numeric(12,10) CHECK (p_value IS NULL OR p_value BETWEEN 0 AND 1),
    -- Some estimators can yield negative R²; preserve the computed value.
    r2          numeric(12,10),
    PRIMARY KEY (run_id, model, variable)
);

CREATE TABLE IF NOT EXISTS analytics.p1_predictions (
    run_id      text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    iso3        char(3) NOT NULL CHECK (iso3 ~ '^[A-Z]{3}$'),
    year_target smallint NOT NULL,
    predicted   numeric(18,6) NOT NULL CHECK (predicted >= 0),
    baseline    numeric(18,6) NOT NULL CHECK (baseline >= 0),
    observed    numeric(18,6) CHECK (observed IS NULL OR observed >= 0),
    PRIMARY KEY (run_id, iso3, year_target)
);

CREATE TABLE IF NOT EXISTS analytics.p2_scores (
    run_id                text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    iso3                  char(3) NOT NULL CHECK (iso3 ~ '^[A-Z]{3}$'),
    year_target           smallint NOT NULL,
    risk_score            numeric(8,7) NOT NULL CHECK (risk_score BETWEEN 0 AND 1),
    high_transmission_pred boolean NOT NULL,
    decision_threshold    numeric(8,7) NOT NULL CHECK (decision_threshold BETWEEN 0 AND 1),
    PRIMARY KEY (run_id, iso3, year_target)
);

CREATE TABLE IF NOT EXISTS analytics.r1_priority (
    run_id          text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    iso3            char(3) NOT NULL CHECK (iso3 ~ '^[A-Z]{3}$'),
    scenario        text NOT NULL CHECK (scenario IN ('low', 'medium', 'high')),
    priority_rank   integer NOT NULL CHECK (priority_rank > 0),
    risk_score      numeric(8,7) CHECK (risk_score IS NULL OR risk_score BETWEEN 0 AND 1),
    selected        boolean NOT NULL,
    expected_benefit numeric(18,4) CHECK (expected_benefit IS NULL OR expected_benefit >= 0),
    PRIMARY KEY (run_id, iso3, scenario)
);

CREATE TABLE IF NOT EXISTS analytics.r2_threshold_cost (
    run_id                text NOT NULL REFERENCES ops.runs(run_id) ON DELETE CASCADE,
    threshold             numeric(8,7) NOT NULL CHECK (threshold BETWEEN 0 AND 1),
    scenario              text NOT NULL CHECK (scenario IN ('low', 'medium', 'high')),
    false_positive_cost   numeric(18,4) NOT NULL CHECK (false_positive_cost >= 0),
    false_negative_cost   numeric(18,4) NOT NULL CHECK (false_negative_cost >= 0),
    total_cost            numeric(18,4) NOT NULL CHECK (total_cost >= 0),
    PRIMARY KEY (run_id, threshold, scenario)
);

-- Publier uniquement les données du run terminé le plus récemment avec succès.
CREATE OR REPLACE VIEW silver.panel_current AS
SELECT p.*
FROM silver.panel_country_year AS p
JOIN (
    SELECT run_id
    FROM ops.runs
    WHERE status = 'success'
    ORDER BY finished_at DESC, started_at DESC, run_id DESC
    LIMIT 1
) AS latest USING (run_id);

CREATE OR REPLACE VIEW analytics.d1_trends_current AS
SELECT t.* FROM analytics.d1_trends AS t
JOIN (SELECT run_id FROM ops.runs WHERE status = 'success'
      ORDER BY finished_at DESC, started_at DESC, run_id DESC LIMIT 1) AS latest USING (run_id);
CREATE OR REPLACE VIEW analytics.d2_notification_current AS
SELECT t.* FROM analytics.d2_notification AS t
JOIN (SELECT run_id FROM ops.runs WHERE status = 'success'
      ORDER BY finished_at DESC, started_at DESC, run_id DESC LIMIT 1) AS latest USING (run_id);
CREATE OR REPLACE VIEW analytics.g_coefficients_current AS
SELECT t.* FROM analytics.g_coefficients AS t
JOIN (SELECT run_id FROM ops.runs WHERE status = 'success'
      ORDER BY finished_at DESC, started_at DESC, run_id DESC LIMIT 1) AS latest USING (run_id);
CREATE OR REPLACE VIEW analytics.p1_predictions_current AS
SELECT t.* FROM analytics.p1_predictions AS t
JOIN (SELECT run_id FROM ops.runs WHERE status = 'success'
      ORDER BY finished_at DESC, started_at DESC, run_id DESC LIMIT 1) AS latest USING (run_id);
CREATE OR REPLACE VIEW analytics.p2_scores_current AS
SELECT t.* FROM analytics.p2_scores AS t
JOIN (SELECT run_id FROM ops.runs WHERE status = 'success'
      ORDER BY finished_at DESC, started_at DESC, run_id DESC LIMIT 1) AS latest USING (run_id);
CREATE OR REPLACE VIEW analytics.r1_priority_current AS
SELECT t.* FROM analytics.r1_priority AS t
JOIN (SELECT run_id FROM ops.runs WHERE status = 'success'
      ORDER BY finished_at DESC, started_at DESC, run_id DESC LIMIT 1) AS latest USING (run_id);
CREATE OR REPLACE VIEW analytics.r2_threshold_cost_current AS
SELECT t.* FROM analytics.r2_threshold_cost AS t
JOIN (SELECT run_id FROM ops.runs WHERE status = 'success'
      ORDER BY finished_at DESC, started_at DESC, run_id DESC LIMIT 1) AS latest USING (run_id);

