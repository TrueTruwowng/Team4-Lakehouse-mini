\set ON_ERROR_STOP on
BEGIN;

SELECT pg_advisory_lock(74042809112026);

DO $$
DECLARE
    names text[] := ARRAY[
        'product_category_name_translation',
        'customers',
        'sellers',
        'products',
        'orders',
        'order_items',
        'order_payments',
        'order_reviews'
    ];
    name text;
    pos int := 0;
    refs jsonb := '{}';
    checks jsonb;
    b uuid := '00000000-0000-0000-0000-000000000001';
    r uuid := '00000000-0000-0000-0000-000000000002';
    ib uuid := '00000000-0000-0000-0000-000000000003';
    ir uuid := '00000000-0000-0000-0000-000000000004';
BEGIN
    SELECT jsonb_object_agg(n, null)
    INTO refs
    FROM unnest(names) n;

    INSERT INTO ingestion_batches (
        batch_id,
        source_instance_id,
        source_pdb,
        source_schema,
        source_scn,
        contract_version,
        expected_tables,
        status,
        input_snapshots,
        schema_snapshot,
        schema_hash
    )
    VALUES (
        b,
        repeat('0', 32),
        'FREEPDB1',
        'OLIST',
        100,
        'olist-v6-upsert-only',
        names,
        'RUNNING',
        refs,
        jsonb_build_object(
            'policy', 'nullable-columns-v1',
            'profile', 'olist',
            'tables', jsonb_build_array(1, 2, 3, 4, 5, 6, 7, 8)
        ),
        repeat('0', 64)
    );

    INSERT INTO ingestion_runs (run_id, batch_id, status, owner, spark_application_id)
    VALUES (r, b, 'RUNNING', '{}', 'isolated-sql-fixture');

    checks := '{"payload_equal":true,"required_valid":true,"pk_valid":true,"metadata_valid":true,"relations_valid":true,"expected_state_count":10,"target_count":10}';

    FOREACH name IN ARRAY names LOOP
        pos := pos + 1;
        INSERT INTO ingestion_run_tables (
            run_id,
            batch_id,
            table_name,
            target_table,
            status,
            result_kind,
            source_count,
            captured_count,
            target_count,
            snapshot_id,
            checks
        )
        VALUES (
            r,
            b,
            name,
            'iceberg.bronze_olist.' || name,
            'VALIDATED',
            'DATA',
            10,
            10,
            10,
            1000 + pos,
            checks
        );

        IF pos = 7 THEN
            BEGIN
                PERFORM publish_ingestion(b, r);
                RAISE EXCEPTION 'FIXTURE: incomplete publication was accepted';
            EXCEPTION
                WHEN OTHERS THEN
                    IF SQLERRM LIKE 'FIXTURE:%' THEN
                        RAISE;
                    END IF;
            END;
            IF EXISTS (SELECT FROM ingestion_batch_tables WHERE batch_id = b) THEN
                RAISE EXCEPTION 'Partial publication leaked';
            END IF;
        END IF;
    END LOOP;

    PERFORM publish_ingestion(b, r);
    PERFORM init_ingestion_watermark(b);

    SELECT jsonb_object_agg(table_name, snapshot_id::text)
    INTO refs
    FROM ingestion_batch_tables
    WHERE batch_id = b;

    INSERT INTO ingestion_batches (
        batch_id,
        source_instance_id,
        source_pdb,
        source_schema,
        source_scn,
        contract_version,
        expected_tables,
        status,
        input_snapshots,
        schema_snapshot,
        schema_hash,
        mode,
        baseline_batch_id,
        scn_from,
        input_batch_id
    )
    SELECT
        ib,
        source_instance_id,
        source_pdb,
        source_schema,
        200,
        contract_version,
        expected_tables,
        'RUNNING',
        refs,
        schema_snapshot,
        schema_hash,
        'INCREMENTAL',
        b,
        100,
        b
    FROM ingestion_batches
    WHERE batch_id = b;

    INSERT INTO ingestion_runs (run_id, batch_id, status, owner, spark_application_id)
    VALUES (ir, ib, 'RUNNING', '{}', 'isolated-sql-fixture');

    pos := 0;
    FOREACH name IN ARRAY names LOOP
        pos := pos + 1;
        checks := '{"payload_equal":true,"required_valid":true,"pk_valid":true,"metadata_valid":true,"relations_valid":true,"delta_operations_valid":true,"state_required_valid":true,"state_keys_valid":true}';
        checks := checks
            || jsonb_build_object(
                'target_count', CASE WHEN name = 'customers' THEN 11 ELSE 10 END,
                'expected_state_count', CASE WHEN name = 'customers' THEN 11 ELSE 10 END
            );
        INSERT INTO ingestion_run_tables (
            run_id,
            batch_id,
            table_name,
            target_table,
            status,
            result_kind,
            source_count,
            captured_count,
            target_count,
            snapshot_id,
            before_snapshot_id,
            checks
        )
        VALUES (
            ir,
            ib,
            name,
            'iceberg.bronze_olist.' || name,
            'VALIDATED',
            'DATA',
            CASE WHEN name = 'customers' THEN 1 ELSE 0 END,
            CASE WHEN name = 'customers' THEN 1 ELSE 0 END,
            CASE WHEN name = 'customers' THEN 11 ELSE 10 END,
            CASE WHEN name = 'customers' THEN 9002 ELSE 1000 + pos END,
            1000 + pos,
            checks
        );
    END LOOP;

    PERFORM publish_ingestion(ib, ir);

    IF (SELECT current_scn FROM ingestion_watermarks WHERE source_profile = 'olist') <> 200 THEN
        RAISE EXCEPTION 'Watermark did not advance';
    END IF;
    IF (SELECT count(*) FROM accepted_ingestion_outputs WHERE batch_id = ib) <> 8 THEN
        RAISE EXCEPTION 'Not eight outputs';
    END IF;

    BEGIN
        UPDATE ingestion_run_tables SET checks = '{}' WHERE run_id = ir;
        RAISE EXCEPTION 'FIXTURE: published output mutated';
    EXCEPTION
        WHEN OTHERS THEN
            IF SQLERRM LIKE 'FIXTURE:%' THEN
                RAISE;
            END IF;
    END;
END $$;

ROLLBACK;

SELECT 'isolated_control_full_incremental_and_immutability_passed';
