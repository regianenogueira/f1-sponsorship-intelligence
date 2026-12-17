\c f1

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

-- ===================== BRONZE =====================
CREATE TABLE bronze.raw_payloads (
    source              text        NOT NULL,   -- jolpica | worldbank
    endpoint            text        NOT NULL,   -- races | constructors | results | SP.POP.TOTL ...
    season              int         NOT NULL,
    round               int         NOT NULL DEFAULT 0,  -- 0 = payload da temporada inteira
    source_url          text        NOT NULL,
    payload             jsonb       NOT NULL,
    payload_hash        text        NOT NULL,   -- sha256 do payload
    dag_run_id          text,
    ingestion_timestamp timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, endpoint, season, round)
);

CREATE TABLE bronze.raw_sponsors (
    season              int  NOT NULL,
    constructor_id      text NOT NULL,
    sponsor_name        text NOT NULL,
    sector              text NOT NULL,
    tier                text,
    source_url          text,
    collected_at        date,
    evidence_level      text,   -- page_extract | knowledge_unverified (proveniência)
    dag_run_id          text,
    ingestion_timestamp timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (season, constructor_id, sponsor_name)
);

-- ===================== SILVER =====================
CREATE TABLE silver.ref_country_iso3 (
    country_name text PRIMARY KEY,
    iso3         char(3) NOT NULL,
    region       text
);
CREATE TABLE silver.ref_regional_audience (
    region         text PRIMARY KEY,
    audience_share numeric NOT NULL,   -- 0..1
    source         text,
    ref_year       int
);

CREATE TABLE silver.dim_teams (
    constructor_id text PRIMARY KEY,
    name           text NOT NULL,
    nationality    text
);
CREATE TABLE silver.dim_circuits (
    circuit_id   text PRIMARY KEY,
    name         text NOT NULL,
    locality     text,
    country      text,
    country_iso3 char(3)
);
CREATE TABLE silver.dim_races (
    season    int  NOT NULL,
    round     int  NOT NULL,
    circuit_id text NOT NULL REFERENCES silver.dim_circuits(circuit_id),
    race_name text,
    race_date date,
    PRIMARY KEY (season, round)
);
CREATE TABLE silver.dim_markets (
    country_iso3 char(3) PRIMARY KEY,
    country_name text,
    population   numeric,
    gdp_usd      numeric,
    wb_year      int
);
CREATE TABLE silver.dim_sponsors (
    sponsor_name text PRIMARY KEY,
    sector       text NOT NULL
);
CREATE TABLE silver.bridge_team_sponsors (
    season         int  NOT NULL,
    constructor_id text NOT NULL REFERENCES silver.dim_teams(constructor_id),
    sponsor_name   text NOT NULL REFERENCES silver.dim_sponsors(sponsor_name),
    tier           text,
    source_url     text,
    collected_at   date,
    evidence_level text,
    PRIMARY KEY (season, constructor_id, sponsor_name)
);
CREATE TABLE silver.fact_race_results (
    season         int  NOT NULL,
    round          int  NOT NULL,
    driver_id      text NOT NULL,
    constructor_id text NOT NULL REFERENCES silver.dim_teams(constructor_id),
    grid           int,
    position       int,
    points         numeric NOT NULL DEFAULT 0,
    status         text,
    is_dnf         boolean NOT NULL,
    PRIMARY KEY (season, round, driver_id),
    FOREIGN KEY (season, round) REFERENCES silver.dim_races(season, round)
);

-- ===================== GOLD =====================
CREATE TABLE gold.team_visibility (
    season int NOT NULL, constructor_id text NOT NULL,
    points numeric, podiums int, top10_rate numeric, recent_points numeric,
    visibility_score numeric,
    PRIMARY KEY (season, constructor_id)
);
CREATE TABLE gold.team_market_points (
    season int NOT NULL, constructor_id text NOT NULL, country_iso3 char(3) NOT NULL,
    points numeric, races int,
    PRIMARY KEY (season, constructor_id, country_iso3)
);
CREATE TABLE gold.mart_market_exposure (
    season int NOT NULL, country_iso3 char(3) NOT NULL,
    country_name text, region text, races int,
    population numeric, gdp_usd numeric, audience_share numeric, market_weight numeric,
    PRIMARY KEY (season, country_iso3)
);
CREATE TABLE gold.team_sector_whitespace (
    season int NOT NULL, constructor_id text NOT NULL, sector text NOT NULL,
    n_competitors int, whitespace_score numeric,
    PRIMARY KEY (season, constructor_id, sector)
);
CREATE TABLE gold.team_maturity (
    season int NOT NULL, constructor_id text NOT NULL,
    n_sponsors int, n_sectors int, maturity_score numeric,
    PRIMARY KEY (season, constructor_id)
);
CREATE TABLE gold.mart_sponsorship_score (
    season int NOT NULL, constructor_id text NOT NULL, sector text NOT NULL,
    visibility numeric, geo numeric, whitespace numeric, maturity numeric, score numeric,
    PRIMARY KEY (season, constructor_id, sector)
);

-- ===================== OPS (observabilidade) =====================
CREATE TABLE ops.pipeline_alerts (
    id          bigserial PRIMARY KEY,
    created_at  timestamptz NOT NULL DEFAULT now(),
    level       text,       -- FAILURE | RETRY
    dag_id      text, task_id text, run_id text, try_number int,
    message     text
);
CREATE TABLE ops.quality_results (
    id         bigserial PRIMARY KEY,
    checked_at timestamptz NOT NULL DEFAULT now(),
    run_id     text, check_name text, value numeric, passed boolean
);
