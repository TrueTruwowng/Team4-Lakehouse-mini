-- Bronze v6 upsert-only; bootstrap holds the pipeline lock. Old layouts require an explicit reset.
-- Preserves existing batches, run history and accepted references.
BEGIN;
DO $$ BEGIN
  IF EXISTS (SELECT FROM information_schema.columns WHERE table_schema='public'
      AND table_name='ingestion_run_tables' AND column_name='is_deleted') OR
     EXISTS (SELECT FROM information_schema.columns WHERE table_schema='public'
      AND table_name='ingestion_run_tables' AND column_name='deleted_count') THEN
    RAISE EXCEPTION 'Bronze v6 requires an explicit reset of the old control database; history is not migrated in place';
  END IF;
END $$;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE TABLE IF NOT EXISTS ingestion_batches (
    batch_id UUID PRIMARY KEY,
    source_instance_id TEXT NOT NULL CHECK (source_instance_id ~ '^[0-9a-f]{32}$'),
    source_pdb TEXT NOT NULL,
    source_schema TEXT NOT NULL CHECK (source_schema = 'OLIST'),
    source_scn NUMERIC(20,0) NOT NULL CHECK (source_scn > 0),
    contract_version TEXT NOT NULL,
    expected_tables TEXT[] NOT NULL CHECK (expected_tables = ARRAY[
      'product_category_name_translation','customers','sellers','products',
      'orders','order_items','order_payments','order_reviews']::TEXT[]),
    status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','INVALID','ABANDONED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    error JSONB
);
-- Nullable columns retain legacy rows without backfilling terminal batches.
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS source_profile TEXT NOT NULL DEFAULT 'olist';
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS schema_snapshot JSONB;
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS schema_hash TEXT;
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS mode TEXT NOT NULL DEFAULT 'FULL';
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS baseline_batch_id UUID REFERENCES ingestion_batches(batch_id);
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS scn_from NUMERIC(20,0);
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS input_batch_id UUID REFERENCES ingestion_batches(batch_id);
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS input_snapshots JSONB;
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS layout_migration BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE ingestion_batches ADD COLUMN IF NOT EXISTS lookback_scn NUMERIC(20,0);
DO $$ DECLARE c RECORD; BEGIN
  FOR c IN SELECT conname FROM pg_constraint WHERE conrelid='ingestion_batches'::regclass
      AND contype='c' AND pg_get_constraintdef(oid) LIKE '%status%'
  LOOP EXECUTE format('ALTER TABLE ingestion_batches DROP CONSTRAINT %I',c.conname); END LOOP;
  ALTER TABLE ingestion_batches ADD CONSTRAINT ingestion_batches_status_check CHECK (
    status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','INVALID','ABANDONED'));
  ALTER TABLE ingestion_batches DROP CONSTRAINT IF EXISTS batch_incremental_identity;
  ALTER TABLE ingestion_batches ADD CONSTRAINT batch_incremental_identity CHECK (
    (mode='FULL' AND baseline_batch_id IS NULL AND scn_from IS NULL AND contract_version<>'olist-v3-incremental') OR
    (mode='INCREMENTAL' AND baseline_batch_id IS NOT NULL AND scn_from>0 AND scn_from IS NOT NULL
      AND source_scn>scn_from AND contract_version IN ('olist-v3-incremental','olist-v4-current','olist-v6-upsert-only')));
  ALTER TABLE ingestion_batches DROP CONSTRAINT IF EXISTS batch_lookback_scn;
  ALTER TABLE ingestion_batches ADD CONSTRAINT batch_lookback_scn CHECK (
    lookback_scn IS NULL OR (mode='INCREMENTAL' AND lookback_scn > 0 AND lookback_scn < scn_from));
  IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='ingestion_batches'::regclass AND conname='batch_profile_allowed') THEN
    ALTER TABLE ingestion_batches ADD CONSTRAINT batch_profile_allowed CHECK (
      source_profile IN ('olist','evolution_lab') OR source_profile ~ '^test_[0-9a-f]{10}$');
  END IF;
  IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='ingestion_batches'::regclass AND conname='batch_schema_pair') THEN
    ALTER TABLE ingestion_batches ADD CONSTRAINT batch_schema_pair CHECK (
      (schema_snapshot IS NULL) = (schema_hash IS NULL));
    ALTER TABLE ingestion_batches ADD CONSTRAINT batch_schema_hash_format CHECK (
      schema_hash IS NULL OR schema_hash ~ '^[0-9a-f]{64}$');
    ALTER TABLE ingestion_batches ADD CONSTRAINT batch_schema_profile CHECK (
      schema_snapshot IS NULL OR (jsonb_typeof(schema_snapshot)='object'
        AND schema_snapshot->>'policy'='nullable-columns-v1'
        AND schema_snapshot->>'profile'=source_profile
        AND CASE WHEN jsonb_typeof(schema_snapshot->'tables')='array'
            THEN jsonb_array_length(schema_snapshot->'tables')=8 ELSE FALSE END));
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id UUID PRIMARY KEY,
    batch_id UUID NOT NULL REFERENCES ingestion_batches(batch_id),
    status TEXT NOT NULL CHECK (status IN ('RUNNING','SUCCEEDED','FAILED','INTERRUPTED')),
    owner JSONB NOT NULL,
    spark_application_id TEXT NOT NULL,
    recovery_required BOOLEAN NOT NULL DEFAULT TRUE,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    error JSONB,
    recovery_evidence JSONB,
    UNIQUE (batch_id, run_id)
);
CREATE TABLE IF NOT EXISTS ingestion_run_tables (
    run_id UUID NOT NULL,
    batch_id UUID NOT NULL,
    table_name TEXT NOT NULL,
    target_table TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','WRITTEN','VALIDATED','FAILED','UNKNOWN')),
    result_kind TEXT CHECK (result_kind IN ('DATA','EMPTY')),
    source_count BIGINT CHECK (source_count >= 0),
    captured_count BIGINT CHECK (captured_count >= 0),
    target_count BIGINT CHECK (target_count >= 0),
    snapshot_id BIGINT,
    checks JSONB NOT NULL DEFAULT '{}'::JSONB,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    error JSONB,
    PRIMARY KEY (run_id,table_name),
    UNIQUE (batch_id,run_id,table_name),
    FOREIGN KEY (batch_id,run_id) REFERENCES ingestion_runs(batch_id,run_id),
    CHECK (table_name = ANY(ARRAY['product_category_name_translation','customers','sellers',
      'products','orders','order_items','order_payments','order_reviews']::TEXT[])),
    CHECK (target_table = 'iceberg.bronze_olist.' || table_name),
    CHECK (status NOT IN ('WRITTEN','VALIDATED') OR
      (result_kind IS NOT NULL AND source_count IS NOT NULL AND
       captured_count IS NOT NULL AND target_count IS NOT NULL AND
       ((result_kind = 'DATA' AND snapshot_id IS NOT NULL AND target_count > 0) OR
        (result_kind = 'EMPTY' AND source_count = 0 AND captured_count = 0 AND target_count = 0)))),
    CHECK (status <> 'VALIDATED' OR
      (source_count = captured_count AND captured_count = target_count AND
       checks @> '{"payload_equal":true,"pk_valid":true,"metadata_valid":true}'::JSONB))
);
CREATE TABLE IF NOT EXISTS ingestion_batch_tables (
    batch_id UUID NOT NULL REFERENCES ingestion_batches(batch_id),
    table_name TEXT NOT NULL,
    run_id UUID NOT NULL,
    target_table TEXT NOT NULL,
    result_kind TEXT NOT NULL CHECK (result_kind IN ('DATA','EMPTY')),
    snapshot_id BIGINT,
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (batch_id,table_name),
    FOREIGN KEY (batch_id,run_id,table_name)
      REFERENCES ingestion_run_tables(batch_id,run_id,table_name),
    CHECK (result_kind = 'EMPTY' OR snapshot_id IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS ingestion_watermarks (
    source_profile TEXT PRIMARY KEY,
    source_instance_id TEXT NOT NULL,
    source_pdb TEXT NOT NULL,
    source_schema TEXT NOT NULL,
    baseline_batch_id UUID NOT NULL REFERENCES ingestion_batches(batch_id),
    current_scn NUMERIC(20,0) NOT NULL CHECK (current_scn>0),
    last_batch_id UUID NOT NULL REFERENCES ingestion_batches(batch_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON ingestion_watermarks FROM PUBLIC;


ALTER TABLE ingestion_run_tables ADD COLUMN IF NOT EXISTS before_snapshot_id BIGINT;
DO $$ DECLARE c RECORD; BEGIN
  FOR c IN SELECT conname FROM pg_constraint WHERE conrelid='ingestion_run_tables'::regclass
      AND contype='c' AND pg_get_constraintdef(oid) LIKE '%status%'
      AND (pg_get_constraintdef(oid) LIKE '%source_count%' OR pg_get_constraintdef(oid) LIKE '%result_kind%')
  LOOP EXECUTE format('ALTER TABLE ingestion_run_tables DROP CONSTRAINT %I',c.conname); END LOOP;
  ALTER TABLE ingestion_run_tables ADD CONSTRAINT run_written_state CHECK (
    status NOT IN ('WRITTEN','VALIDATED') OR
    (result_kind IS NOT NULL AND source_count IS NOT NULL AND captured_count IS NOT NULL
      AND target_count IS NOT NULL AND
      ((result_kind='DATA' AND snapshot_id IS NOT NULL AND target_count>0) OR
       (result_kind='EMPTY'))));
  ALTER TABLE ingestion_run_tables ADD CONSTRAINT run_validated_state CHECK (
    status<>'VALIDATED' OR (source_count=captured_count AND checks @>
      '{"payload_equal":true,"pk_valid":true,"metadata_valid":true}'::JSONB));
END $$;

CREATE OR REPLACE FUNCTION guard_incremental_batch() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE b public.ingestion_batches; w public.ingestion_watermarks; name TEXT; value JSONB; refs JSONB;
BEGIN
  IF NEW.contract_version IN ('olist-v4-current','olist-v6-upsert-only') THEN
    IF NEW.input_snapshots IS NULL OR jsonb_typeof(NEW.input_snapshots)<>'object' THEN
      RAISE EXCEPTION 'Current-state batch needs frozen input snapshots';
    END IF;
    IF (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(NEW.input_snapshots) k)
       IS DISTINCT FROM (SELECT array_agg(k ORDER BY k) FROM unnest(NEW.expected_tables) k) THEN
      RAISE EXCEPTION 'Input snapshot set must contain exactly eight tables';
    END IF;
    FOREACH name IN ARRAY NEW.expected_tables LOOP
      value=NEW.input_snapshots->name;
      IF value<>'null'::JSONB THEN
        IF jsonb_typeof(value)<>'string' THEN RAISE EXCEPTION 'Snapshot IDs must be strings'; END IF;
        IF (NEW.input_snapshots->>name) !~ '^[1-9][0-9]{0,18}$' THEN
          RAISE EXCEPTION 'Invalid input snapshot ID';
        END IF;
        IF (NEW.input_snapshots->>name)::NUMERIC>9223372036854775807 THEN
          RAISE EXCEPTION 'Input snapshot exceeds BIGINT';
        END IF;
      END IF;
    END LOOP;
    IF NEW.mode='FULL' AND NEW.input_batch_id IS NOT NULL THEN
      RAISE EXCEPTION 'Full extraction does not depend on a prior source batch';
    END IF;
    IF NEW.layout_migration AND NEW.mode<>'FULL' THEN
      RAISE EXCEPTION 'Layout migration is Full only';
    END IF;
  END IF;
  IF NEW.mode='INCREMENTAL' THEN
    SELECT * INTO STRICT b FROM public.ingestion_batches WHERE batch_id=NEW.baseline_batch_id;
    IF b.mode<>'FULL' OR b.status<>'SUCCEEDED' OR b.schema_snapshot IS NULL OR b.schema_hash IS NULL OR
       (b.source_instance_id,b.source_pdb,b.source_schema,b.source_profile) IS DISTINCT FROM
       (NEW.source_instance_id,NEW.source_pdb,NEW.source_schema,NEW.source_profile) THEN
      RAISE EXCEPTION 'Incremental baseline must be a published Full from the same source';
    END IF;
    SELECT * INTO STRICT w FROM public.ingestion_watermarks WHERE source_profile=NEW.source_profile FOR UPDATE;
    IF (w.source_instance_id,w.source_pdb,w.source_schema,w.baseline_batch_id,w.current_scn) IS DISTINCT FROM
       (NEW.source_instance_id,NEW.source_pdb,NEW.source_schema,NEW.baseline_batch_id,NEW.scn_from) THEN
      RAISE EXCEPTION 'Incremental interval does not start at the active watermark';
    END IF;
    IF NEW.contract_version IN ('olist-v4-current','olist-v6-upsert-only') THEN
      IF b.contract_version<>NEW.contract_version OR NEW.input_batch_id IS DISTINCT FROM w.last_batch_id THEN
        RAISE EXCEPTION 'Current-state incremental needs a current-state baseline and last published batch';
      END IF;
      SELECT jsonb_object_agg(table_name,snapshot_id::text) INTO refs
        FROM public.ingestion_batch_tables WHERE batch_id=w.last_batch_id;
      IF refs IS DISTINCT FROM NEW.input_snapshots THEN
        RAISE EXCEPTION 'Input snapshots differ from published S0 references';
      END IF;
      IF EXISTS (SELECT FROM public.ingestion_batches WHERE source_profile=NEW.source_profile
          AND contract_version IN ('olist-v4-current','olist-v6-upsert-only') AND mode='FULL' AND status='SUCCEEDED'
          AND source_scn>w.current_scn) THEN
        RAISE EXCEPTION 'A newer Full must be selected as baseline first';
      END IF;
    END IF;
    IF EXISTS (SELECT FROM public.ingestion_batches WHERE mode='INCREMENTAL'
        AND baseline_batch_id=NEW.baseline_batch_id AND scn_from=NEW.scn_from
        AND status IN ('PENDING','RUNNING','FAILED','INVALID')) THEN
      RAISE EXCEPTION 'Retry the existing interval or explicitly choose a new Full baseline';
    END IF;
  END IF;
  RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION guard_incremental_batch() FROM PUBLIC;
DROP TRIGGER IF EXISTS incremental_batch ON ingestion_batches;
CREATE TRIGGER incremental_batch BEFORE INSERT ON ingestion_batches
FOR EACH ROW EXECUTE FUNCTION guard_incremental_batch();

CREATE OR REPLACE FUNCTION init_ingestion_watermark(p_baseline UUID,p_replace BOOLEAN DEFAULT FALSE) RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE b public.ingestion_batches; w public.ingestion_watermarks;
BEGIN
  IF NOT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory' AND granted
      AND classid::bigint=(74042809112026::bigint >> 32)
      AND objid::bigint=(74042809112026::bigint & 4294967295::bigint) AND objsubid=1) THEN
    RAISE EXCEPTION 'Pipeline advisory lock is required';
  END IF;
  IF EXISTS (SELECT FROM public.ingestion_runs WHERE status='RUNNING' OR recovery_required) THEN
    RAISE EXCEPTION 'Recover unresolved writers first';
  END IF;
  SELECT * INTO STRICT b FROM public.ingestion_batches WHERE batch_id=p_baseline;
  IF b.mode<>'FULL' OR b.status<>'SUCCEEDED' OR b.contract_version<>'olist-v6-upsert-only'
      OR b.schema_snapshot IS NULL OR b.schema_hash IS NULL OR
      (SELECT count(*) FROM public.ingestion_batch_tables WHERE batch_id=b.batch_id)<>8 THEN
    RAISE EXCEPTION 'A complete upsert-only v6 Full is required; legacy results remain archived';
  END IF;
  SELECT * INTO w FROM public.ingestion_watermarks WHERE source_profile=b.source_profile FOR UPDATE;
  IF FOUND AND w.baseline_batch_id=b.batch_id THEN RETURN to_jsonb(w); END IF;
  IF EXISTS (SELECT FROM public.ingestion_batches WHERE source_profile=b.source_profile
      AND contract_version IN ('olist-v4-current','olist-v6-upsert-only') AND status='SUCCEEDED' AND source_scn>b.source_scn) THEN
    RAISE EXCEPTION 'Requested Full has already been superseded';
  END IF;
  IF w.source_profile IS NOT NULL THEN
    IF p_replace IS NOT TRUE THEN RAISE EXCEPTION 'Explicit --replace-baseline is required'; END IF;
    IF (w.source_instance_id,w.source_pdb,w.source_schema) IS NOT DISTINCT FROM
       (b.source_instance_id,b.source_pdb,b.source_schema) AND b.source_scn<w.current_scn THEN
      RAISE EXCEPTION 'Cannot rewind the source SCN';
    END IF;
    UPDATE public.ingestion_watermarks SET source_instance_id=b.source_instance_id,
      source_pdb=b.source_pdb,source_schema=b.source_schema,baseline_batch_id=b.batch_id,
      current_scn=b.source_scn,last_batch_id=b.batch_id,updated_at=clock_timestamp()
      WHERE source_profile=b.source_profile RETURNING * INTO w;
  ELSE
    INSERT INTO public.ingestion_watermarks(source_profile,source_instance_id,source_pdb,source_schema,
      baseline_batch_id,current_scn,last_batch_id)
      VALUES(b.source_profile,b.source_instance_id,b.source_pdb,b.source_schema,b.batch_id,b.source_scn,b.batch_id)
      RETURNING * INTO w;
  END IF;
  RETURN to_jsonb(w);
END $$;
REVOKE ALL ON FUNCTION init_ingestion_watermark(UUID,BOOLEAN) FROM PUBLIC;
-- Replace only the old namespace CHECK; table allowlist and other guards stay.
DO $$ DECLARE c RECORD; BEGIN
  FOR c IN SELECT conname FROM pg_constraint WHERE conrelid='ingestion_run_tables'::regclass
           AND contype='c' AND pg_get_constraintdef(oid) LIKE '%target_table%'
  LOOP EXECUTE format('ALTER TABLE ingestion_run_tables DROP CONSTRAINT %I',c.conname); END LOOP;
  ALTER TABLE ingestion_run_tables ADD CONSTRAINT run_target_namespace CHECK (
    target_table ~ '^iceberg\.(bronze_olist|bronze_evolution_lab|bronze_evolution_test_[0-9a-f]{10})(_delta)?\.[a-z_]+$');
END $$;
CREATE OR REPLACE FUNCTION guard_run_target() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE b ingestion_batches; ns TEXT;
BEGIN
  SELECT * INTO STRICT b FROM ingestion_batches WHERE batch_id=NEW.batch_id;
  ns=CASE WHEN b.source_profile='olist' THEN 'bronze_olist'
          WHEN b.source_profile='evolution_lab' THEN 'bronze_evolution_lab'
          ELSE 'bronze_evolution_test_' || substring(b.source_profile from 6) END;
  IF b.mode='INCREMENTAL' AND b.contract_version NOT IN ('olist-v4-current','olist-v6-upsert-only') THEN ns=ns || '_delta'; END IF;
  IF NEW.target_table <> 'iceberg.' || ns || '.' || NEW.table_name THEN
    RAISE EXCEPTION 'Target does not match batch contract/profile';
  END IF;
  IF b.contract_version IN ('olist-v4-current','olist-v6-upsert-only') THEN
    IF NEW.before_snapshot_id IS DISTINCT FROM (b.input_snapshots->>NEW.table_name)::BIGINT THEN
      RAISE EXCEPTION 'Frozen input snapshot cannot change between runs';
    END IF;
    IF NEW.status='VALIDATED' AND
        (NEW.checks->>'expected_state_count')::BIGINT IS DISTINCT FROM NEW.target_count THEN
      RAISE EXCEPTION 'Output count differs from the reconciled expected state';
    END IF;
  END IF;
  IF NEW.status='VALIDATED' AND (b.mode='FULL' OR b.contract_version NOT IN ('olist-v4-current','olist-v6-upsert-only'))
     AND NEW.target_count IS DISTINCT FROM NEW.captured_count THEN
    RAISE EXCEPTION 'Full/legacy output count must equal extracted input';
  END IF;
  IF NEW.status IN ('WRITTEN','VALIDATED') AND
       ((NEW.result_kind='EMPTY') IS DISTINCT FROM (NEW.target_count=0)) THEN
    RAISE EXCEPTION 'EMPTY must describe a zero-row final state';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS run_target ON ingestion_run_tables;
CREATE TRIGGER run_target BEFORE INSERT OR UPDATE ON ingestion_run_tables
FOR EACH ROW EXECUTE FUNCTION guard_run_target();

CREATE INDEX IF NOT EXISTS ingestion_runs_batch_idx ON ingestion_runs(batch_id);
CREATE INDEX IF NOT EXISTS ingestion_runs_unresolved_idx ON ingestion_runs(started_at)
    WHERE status = 'RUNNING' OR recovery_required;

CREATE OR REPLACE FUNCTION guard_batch_identity() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF (NEW.batch_id,NEW.source_instance_id,NEW.source_pdb,NEW.source_schema,
      NEW.source_scn,NEW.contract_version,NEW.expected_tables,NEW.created_at,NEW.source_profile,
      NEW.mode,NEW.baseline_batch_id,NEW.scn_from,NEW.input_batch_id,NEW.input_snapshots,
      NEW.layout_migration,NEW.lookback_scn)
     IS DISTINCT FROM
     (OLD.batch_id,OLD.source_instance_id,OLD.source_pdb,OLD.source_schema,
      OLD.source_scn,OLD.contract_version,OLD.expected_tables,OLD.created_at,OLD.source_profile,
      OLD.mode,OLD.baseline_batch_id,OLD.scn_from,OLD.input_batch_id,OLD.input_snapshots,
      OLD.layout_migration,OLD.lookback_scn) THEN
    RAISE EXCEPTION 'Frozen batch identity cannot change';
  END IF;
  IF OLD.schema_snapshot IS NOT NULL AND
      (NEW.schema_snapshot,NEW.schema_hash) IS DISTINCT FROM (OLD.schema_snapshot,OLD.schema_hash) THEN
    RAISE EXCEPTION 'Frozen batch schema cannot change';
  END IF;
  IF OLD.schema_snapshot IS NULL AND NEW.schema_snapshot IS NOT NULL AND OLD.status<>'RUNNING' THEN
    RAISE EXCEPTION 'Only an active batch can freeze a schema';
  END IF;
  IF NEW.mode='INCREMENTAL' AND NEW.schema_snapshot IS NOT NULL AND NOT EXISTS (
      SELECT FROM ingestion_batches b WHERE b.batch_id=NEW.baseline_batch_id
      AND b.schema_snapshot=NEW.schema_snapshot AND b.schema_hash=NEW.schema_hash) THEN
    RAISE EXCEPTION 'Incremental schema must equal the frozen baseline schema';
  END IF;
  IF OLD.status IN ('SUCCEEDED','ABANDONED') AND NEW IS DISTINCT FROM OLD THEN
    RAISE EXCEPTION 'Terminal batch cannot change';
  END IF;
  IF OLD.status = 'INVALID' AND NEW.status <> 'ABANDONED' AND NEW IS DISTINCT FROM OLD THEN
    RAISE EXCEPTION 'Terminal batch cannot change';
  END IF;
  IF NEW.status = 'SUCCEEDED' AND OLD.status <> 'SUCCEEDED' THEN
    IF (SELECT array_agg(table_name ORDER BY table_name) FROM ingestion_batch_tables
        WHERE batch_id=NEW.batch_id) IS DISTINCT FROM
       (SELECT array_agg(x ORDER BY x) FROM unnest(NEW.expected_tables) x) THEN
      RAISE EXCEPTION 'Incomplete accepted table set';
    END IF;
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS batch_identity ON ingestion_batches;
CREATE TRIGGER batch_identity BEFORE UPDATE ON ingestion_batches
FOR EACH ROW EXECUTE FUNCTION guard_batch_identity();

CREATE OR REPLACE FUNCTION guard_accepted_output() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE r ingestion_run_tables;
BEGIN
  IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'Published output is immutable'; END IF;
  SELECT * INTO STRICT r FROM ingestion_run_tables WHERE
    (batch_id,run_id,table_name)=(NEW.batch_id,NEW.run_id,NEW.table_name);
  IF r.status <> 'VALIDATED' OR
     (r.target_table,r.result_kind,r.snapshot_id) IS DISTINCT FROM
     (NEW.target_table,NEW.result_kind,NEW.snapshot_id) THEN
    RAISE EXCEPTION 'Output does not match validated run table';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS accepted_output ON ingestion_batch_tables;
CREATE TRIGGER accepted_output BEFORE INSERT OR UPDATE OR DELETE ON ingestion_batch_tables
FOR EACH ROW EXECUTE FUNCTION guard_accepted_output();

CREATE OR REPLACE FUNCTION guard_published_run_table() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT FROM ingestion_batch_tables WHERE
      (batch_id,run_id,table_name)=(OLD.batch_id,OLD.run_id,OLD.table_name)) THEN
    RAISE EXCEPTION 'Referenced run result is immutable';
  END IF;
  IF TG_OP='DELETE' THEN RETURN OLD; END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS published_run_table ON ingestion_run_tables;
CREATE TRIGGER published_run_table BEFORE UPDATE OR DELETE ON ingestion_run_tables
FOR EACH ROW EXECUTE FUNCTION guard_published_run_table();

CREATE OR REPLACE FUNCTION publish_ingestion(p_batch UUID,p_run UUID) RETURNS BOOLEAN
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE b public.ingestion_batches; r public.ingestion_runs; names TEXT[]; w public.ingestion_watermarks;
BEGIN
  SELECT * INTO STRICT b FROM public.ingestion_batches WHERE batch_id=p_batch FOR UPDATE;
  SELECT * INTO STRICT r FROM public.ingestion_runs WHERE run_id=p_run AND batch_id=p_batch FOR UPDATE;
  IF b.status='SUCCEEDED' THEN
    RETURN EXISTS (SELECT FROM public.ingestion_batch_tables WHERE batch_id=p_batch AND run_id=p_run);
  END IF;
  IF b.status<>'RUNNING' OR r.status<>'RUNNING' OR b.contract_version<>'olist-v6-upsert-only' THEN
    RAISE EXCEPTION 'Only an active upsert-only v6 run can publish; legacy outputs stay read-only';
  END IF;
  IF b.schema_snapshot IS NULL OR b.schema_hash IS NULL OR b.input_snapshots IS NULL THEN
    RAISE EXCEPTION 'Frozen schema and input snapshots are required';
  END IF;
  SELECT array_agg(table_name ORDER BY table_name) INTO names FROM public.ingestion_run_tables
    WHERE batch_id=p_batch AND run_id=p_run AND status='VALIDATED';
  IF names IS DISTINCT FROM (SELECT array_agg(x ORDER BY x) FROM unnest(b.expected_tables) x) THEN
    RAISE EXCEPTION 'Exactly eight validated outputs are required';
  END IF;
  IF EXISTS (SELECT FROM public.ingestion_run_tables WHERE batch_id=p_batch AND run_id=p_run
      AND (source_count IS DISTINCT FROM captured_count OR
           (checks->>'expected_state_count')::BIGINT IS DISTINCT FROM target_count OR
           (checks->>'target_count')::BIGINT IS DISTINCT FROM target_count)) THEN
    RAISE EXCEPTION 'Input or state counts are not reconciled';
  END IF;
  IF b.mode='INCREMENTAL' THEN
    IF EXISTS (SELECT FROM public.ingestion_run_tables WHERE batch_id=p_batch AND run_id=p_run
        AND NOT (checks @> '{"delta_operations_valid":true,"state_keys_valid":true}'::JSONB)) THEN
      RAISE EXCEPTION 'Incremental requires delta and final-state checks';
    END IF;
    SELECT * INTO STRICT w FROM public.ingestion_watermarks WHERE source_profile=b.source_profile FOR UPDATE;
    IF (w.source_instance_id,w.source_pdb,w.source_schema,w.baseline_batch_id,w.current_scn,w.last_batch_id) IS DISTINCT FROM
       (b.source_instance_id,b.source_pdb,b.source_schema,b.baseline_batch_id,b.scn_from,b.input_batch_id) THEN
      RAISE EXCEPTION 'Watermark changed; refusing to skip or replay an interval';
    END IF;
  END IF;
  INSERT INTO public.ingestion_batch_tables(batch_id,table_name,run_id,target_table,result_kind,snapshot_id)
    SELECT batch_id,table_name,run_id,target_table,result_kind,snapshot_id
    FROM public.ingestion_run_tables WHERE batch_id=p_batch AND run_id=p_run;
  UPDATE public.ingestion_batches SET status='SUCCEEDED',finished_at=clock_timestamp(),
    updated_at=clock_timestamp(),error=NULL WHERE batch_id=p_batch;
  UPDATE public.ingestion_runs SET status='SUCCEEDED',recovery_required=FALSE,
    finished_at=clock_timestamp(),error=NULL WHERE run_id=p_run;
  IF b.mode='INCREMENTAL' THEN
    UPDATE public.ingestion_watermarks SET current_scn=b.source_scn,last_batch_id=b.batch_id,
      updated_at=clock_timestamp() WHERE source_profile=b.source_profile;
  END IF;
  RETURN TRUE;
END $$;
REVOKE ALL ON FUNCTION publish_ingestion(UUID,UUID) FROM PUBLIC;

CREATE OR REPLACE FUNCTION abandon_bronze_batch(p_batch UUID,p_reason JSONB DEFAULT '{}'::JSONB) RETURNS JSONB
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE b public.ingestion_batches;
BEGIN
  IF NOT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory' AND granted
      AND classid::bigint=(74042809112026::bigint >> 32)
      AND objid::bigint=(74042809112026::bigint & 4294967295::bigint) AND objsubid=1) THEN
    RAISE EXCEPTION 'Pipeline advisory lock is required';
  END IF;
  IF EXISTS (SELECT FROM public.ingestion_runs WHERE status='RUNNING' OR recovery_required) THEN
    RAISE EXCEPTION 'Recover unresolved Bronze writers before abandoning a batch';
  END IF;
  SELECT * INTO STRICT b FROM public.ingestion_batches WHERE batch_id=p_batch FOR UPDATE;
  IF b.status='ABANDONED' THEN
    RETURN to_jsonb(b);
  END IF;
  IF b.mode<>'INCREMENTAL' OR b.status NOT IN ('FAILED','INVALID') THEN
    RAISE EXCEPTION 'Only FAILED or INVALID incremental Bronze batches can be abandoned';
  END IF;
  IF EXISTS (SELECT FROM public.ingestion_batch_tables WHERE batch_id=p_batch) THEN
    RAISE EXCEPTION 'Cannot abandon a batch with accepted outputs';
  END IF;
  UPDATE public.ingestion_batches SET status='ABANDONED',
    finished_at=coalesce(finished_at,clock_timestamp()),
    updated_at=clock_timestamp(),
    error=coalesce(p_reason,'{"code":"ABANDONED"}'::JSONB)
    WHERE batch_id=p_batch RETURNING * INTO b;
  RETURN to_jsonb(b);
END $$;
REVOKE ALL ON FUNCTION abandon_bronze_batch(UUID,JSONB) FROM PUBLIC;
CREATE OR REPLACE VIEW accepted_ingestion_outputs AS
 SELECT b.batch_id,b.source_instance_id,b.source_pdb,b.source_schema,b.source_scn,
        b.contract_version,a.table_name,a.target_table,a.run_id,a.result_kind,a.snapshot_id,
        t.source_count,t.target_count,a.accepted_at,b.source_profile,b.schema_hash,
        b.mode,b.baseline_batch_id,b.scn_from,t.before_snapshot_id,b.input_batch_id,
        b.lookback_scn
 FROM ingestion_batches b JOIN ingestion_batch_tables a USING(batch_id)
 JOIN ingestion_run_tables t ON (t.batch_id,t.run_id,t.table_name)=(a.batch_id,a.run_id,a.table_name)
 WHERE b.status='SUCCEEDED';
COMMIT;
