"""Unit tests for chain_to, policy threshold boundaries, Bronze delta_counts/lookback, and multi-row schema audit."""
from copy import deepcopy
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools/dbt'))
sys.path.insert(0, str(ROOT / 'tools/spark/jobs'))

from state_store import empty_state, StateError
from run_dbt import (
    TABLES,
    BRONZE_CONTRACT,
    SILVER_RULE,
    BlockedError,
    RunnerError,
    chain_to,
    validate_output,
    gold_inputs,
    gold_stale,
    load_policy,
    main,
    recover_state,
)
from de_worker import compute_threshold, exceeds_threshold, policy_for_table
from bronze_ingest.contract import BY_NAME, IngestError, retry_action
from bronze_ingest.control import Control
from bronze_ingest.delta import _interval, _keys_sql, delta_counts, delta_counts_sql
from bronze_ingest.schema_audit import (
    BronzeSchemaError,
    is_schema_runtime_error,
    raise_combined_schema_errors,
    scan_oracle_string_schema_errors,
)


class DB:
    def __init__(self, rows):
        self.rows = rows
        self.sql = []

    def query(self, sql):
        self.sql.append(sql)
        return self.rows


class UnifiedLauncherTest(unittest.TestCase):
    def base_batch(self, bid='00000000-0000-0000-0000-000000000001'):
        return {
            'batch_id': bid,
            'mode': 'FULL',
            'source_scn': '100',
            'scn_from': None,
            'baseline_batch_id': None,
            'input_batch_id': None,
            'source_instance_id': '0' * 32,
            'source_pdb': 'FREEPDB1',
            'source_schema': 'OLIST',
            'schema_hash': 'h' * 64,
            'contract_version': BRONZE_CONTRACT,
            'status': 'SUCCEEDED',
            'outputs': {n: {'source_count': 0, 'captured_count': 0, 'target_count': 10} for n in TABLES},
        }

    def inc_batch(self, bid, scn_from, scn_to, prev_bid, baseline='00000000-0000-0000-0000-000000000001'):
        b = self.base_batch(bid)
        b.update(
            mode='INCREMENTAL',
            scn_from=scn_from,
            source_scn=scn_to,
            baseline_batch_id=baseline,
            input_batch_id=prev_bid,
        )
        return b

    def state(self):
        s = empty_state()
        s['silver']['checkpoint'] = {
            'run_id': 'silver-run',
            'snapshots': {n: '10' for n in TABLES},
            'inputs': {'rule_version': SILVER_RULE, 'batch': self.base_batch()},
            'checks': {'row_counts': {n: 10 for n in TABLES}},
        }
        return s

    def test_chain_to_builds_cumulative_chain_and_accepts_dim_changes(self):
        b0 = self.base_batch()
        b1 = self.inc_batch('00000000-0000-0000-0000-000000000002', '100', '200', b0['batch_id'])
        b2 = self.inc_batch('00000000-0000-0000-0000-000000000003', '200', '300', b1['batch_id'])
        # Even when products/sellers changed, chain_to succeeds (all 8 tables are incremental!)
        b2['outputs']['products']['source_count'] = 5
        with patch('run_dbt.load_batch', return_value=b2):
            res = chain_to(DB([b1, b2]), self.state())
        self.assertEqual(res['scn_floor'], '100')
        self.assertEqual(res['chain'], [b1['batch_id'], b2['batch_id']])
        self.assertEqual(res['batch']['batch_id'], b2['batch_id'])

    def test_chain_to_rejects_gaps_and_wrong_parent_or_new_full(self):
        b0 = self.base_batch()
        b1 = self.inc_batch('00000000-0000-0000-0000-000000000002', '100', '200', b0['batch_id'])
        # Gap in scn_from
        gap = self.inc_batch('00000000-0000-0000-0000-000000000003', '205', '300', b1['batch_id'])
        with self.assertRaises(BlockedError):
            chain_to(DB([b1, gap]), self.state())
        # Wrong input_batch_id
        wrong_parent = self.inc_batch('00000000-0000-0000-0000-000000000003', '200', '300', b0['batch_id'])
        with self.assertRaises(BlockedError):
            chain_to(DB([b1, wrong_parent]), self.state())
        # Full batch in chain requires explicit full
        full_new = self.base_batch('00000000-0000-0000-0000-000000000009')
        full_new['source_scn'] = '250'
        with self.assertRaises(BlockedError):
            chain_to(DB([full_new]), self.state())

    def test_chain_to_returns_none_when_no_new_batches(self):
        self.assertIsNone(chain_to(DB([]), self.state()))

    def test_quality_policy_threshold_floor_pct_and_cap_boundaries(self):
        pol = load_policy()
        self.assertEqual(pol['version'], 'olist-policy-v3')
        self.assertEqual(pol['replay'], {'enabled': True, 'max_retries': 3, 'ttl_hours': 72})
        dim_p = policy_for_table(pol, 'customers')
        fact_p = policy_for_table(pol, 'orders')
        self.assertEqual(dim_p['tier_bps'], 50)
        self.assertEqual(dim_p['floor_rows'], 20)
        self.assertEqual(fact_p['tier_bps'], 200)
        self.assertEqual(fact_p['floor_rows'], 100)
        self.assertEqual(dim_p['max_ratio_cap_bps'], 1000)
        self.assertEqual(dim_p['cap_min_input'], 100)

        # Micro-batch (< cap_min_input=100): sàn chống nhiễu hoạt động, không dừng oan batch test/lẻ nhỏ.
        self.assertEqual(compute_threshold(10, 50, 20, 1000, 100), 20)
        self.assertFalse(exceeds_threshold(10, 5, 200, 100, 1000, 100))
        self.assertEqual(compute_threshold(71, 50, 20, 1000, 100), 20)
        self.assertFalse(exceeds_threshold(71, 20, 50, 20, 1000, 100))
        self.assertTrue(exceeds_threshold(71, 21, 50, 20, 1000, 100))

        # Batch trung bình (>= 100): trần cứng 10% kích hoạt bất kể sàn!
        self.assertEqual(compute_threshold(200, 200, 100, 1000, 100), 20)
        self.assertFalse(exceeds_threshold(200, 20, 200, 100, 1000, 100))
        self.assertTrue(exceeds_threshold(200, 21, 200, 100, 1000, 100))
        self.assertEqual(compute_threshold(500, 200, 100, 1000, 100), 50)
        self.assertTrue(exceeds_threshold(500, 51, 200, 100, 1000, 100))

        # Batch sự cố 1.500 dòng (KB3-B3): sàn 100 < trần 150 -> ngưỡng là 100
        self.assertEqual(compute_threshold(1500, 200, 100, 1000, 100), 100)
        self.assertTrue(exceeds_threshold(1500, 101, 200, 100, 1000, 100))

        # Quy mô daily 100k–200k đơn/ngày: fact 2% = 2.000–4.000; dim customers 0,5% = 500–1.000
        self.assertEqual(compute_threshold(100000, 200, 100, 1000, 100), 2000)
        self.assertFalse(exceeds_threshold(100000, 2000, 200, 100, 1000, 100))
        self.assertTrue(exceeds_threshold(100000, 2001, 200, 100, 1000, 100))
        self.assertEqual(compute_threshold(200000, 200, 100, 1000, 100), 4000)
        self.assertEqual(compute_threshold(100000, 50, 20, 1000, 100), 500)
        self.assertEqual(compute_threshold(200000, 50, 20, 1000, 100), 1000)

        # Full Baseline: sellers (3.151 -> 20 thay vì 1000!), orders (108.277 -> 2.165 > 1.389 lỗi gốc -> PASS)
        self.assertEqual(compute_threshold(3151, 50, 20, 1000, 100), 20)
        self.assertEqual(compute_threshold(108277, 200, 100, 1000, 100), 2165)
        self.assertFalse(exceeds_threshold(108277, 1389, 200, 100, 1000, 100))

        # Rỗng đầu vào mà có dòng cách ly là lỗi đối soát
        self.assertTrue(exceeds_threshold(0, 1, 200, 100, 1000, 100))
        self.assertFalse(exceeds_threshold(0, 0, 200, 100, 1000, 100))

    def test_bronze_delta_counts_ignores_deleted_keys_and_supports_lookback(self):
        orders = BY_NAME['orders']
        self.assertEqual(_interval(100, 200), (100, 200, 100))
        self.assertEqual(_interval(100, 200, 50), (100, 200, 50))
        with self.assertRaises(IngestError):
            _interval(100, 200, 100)  # lookback must be strictly < lo
        sql = _keys_sql(orders, 100, 200, lookback=50)
        self.assertIn('VERSIONS BETWEEN SCN 50 AND 200', sql)
        cnt_sql = delta_counts_sql(orders, 100, 200, lookback=50)
        self.assertIn('LEFT JOIN OLIST.ORDERS AS OF SCN 200', cnt_sql)

        class FakeSource:
            def query(self, q):
                return [{'changed_keys': 12, 'live_keys': 9}]

        live, deleted_ignored = delta_counts(FakeSource(), orders, 100, 200, lookback=50)
        self.assertEqual(live, 9)
        self.assertEqual(deleted_ignored, 3)

    def test_bronze_multi_row_schema_audit_logs_all_bad_rows(self):
        orders = BY_NAME['orders']
        self.assertTrue(is_schema_runtime_error(RuntimeError('SparkDateTimeException: Cannot parse')))
        emitted = []

        def emit(event, **fields):
            emitted.append((event, fields))

        class FakeSource:
            def query(self, _sql):
                return [
                    {
                        'order_id': 'ord_bad_1',
                        'customer_id': 'cust_1',
                        'order_status': 'delivered',
                        'order_purchase_timestamp': '2026-02-30 10:00:00',  # invalid calendar date
                        'order_approved_at': None,
                        'order_delivered_carrier_date': None,
                        'order_delivered_customer_date': None,
                        'order_estimated_delivery_date': '2026-03-10 00:00:00',
                    },
                    {
                        'order_id': 'ord_bad_2',
                        'customer_id': 'cust_2',
                        'order_status': 'delivered',
                        'order_purchase_timestamp': 'not-a-date',  # invalid format
                        'order_approved_at': None,
                        'order_delivered_carrier_date': None,
                        'order_delivered_customer_date': None,
                        'order_estimated_delivery_date': '1400-01-01 00:00:00',  # pre-Gregorian
                    },
                    {
                        'order_id': 'ord_good',
                        'customer_id': 'cust_3',
                        'order_status': 'delivered',
                        'order_purchase_timestamp': '2026-12-09 10:00:00',
                        'order_approved_at': None,
                        'order_delivered_carrier_date': None,
                        'order_delivered_customer_date': None,
                        'order_estimated_delivery_date': '2026-12-20 00:00:00',
                    },
                ]

        with self.assertRaises(BronzeSchemaError) as ctx:
            scan_oracle_string_schema_errors(FakeSource(), orders, 200, 'b1', 'r1', emit)
        self.assertEqual(ctx.exception.total_errors, 2)
        row_events = [f for ev, f in emitted if ev == 'schema_error_row']
        self.assertEqual(len(row_events), 2)
        self.assertEqual({e['record_pk']['order_id'] for e in row_events}, {'ord_bad_1', 'ord_bad_2'})
        summaries = [f for ev, f in emitted if ev == 'schema_errors_summary']
        self.assertEqual(len(summaries), 1)
        self.assertEqual(summaries[0]['total_error_rows'], 2)

        # Combining schema errors across multiple tables in one Bronze run
        batch_emitted = []
        e1 = BronzeSchemaError('customers', 2, 2, [{'customer_id': 'c1'}])
        e2 = BronzeSchemaError('orders', 3, 3, [{'order_id': 'o1'}])
        with self.assertRaises(BronzeSchemaError) as mctx:
            raise_combined_schema_errors([e1, e2], 'b1', 'r1', lambda ev, **kw: batch_emitted.append((ev, kw)))
        self.assertEqual(mctx.exception.total_errors, 5)
        self.assertIn('customers (2)', str(mctx.exception))
        self.assertIn('orders (3)', str(mctx.exception))
        self.assertEqual(batch_emitted[0][0], 'schema_errors_batch_summary')
        self.assertEqual(batch_emitted[0][1]['total_tables'], 2)

    def test_status_is_readonly_and_ctrl_c_exits_130(self):
        import run_dbt

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(run_dbt, 'ROOT', Path(tmp)),
            patch('run_dbt.resolved_config', side_effect=AssertionError('must not resolve docker')),
            redirect_stdout(io.StringIO()) as out,
        ):
            self.assertEqual(main(['gold', 'status']), 0)
        res = json.loads(out.getvalue())
        self.assertEqual(res['status'], 'OK')
        self.assertFalse(res['stale'])

        with (
            patch('run_dbt.resolved_config', side_effect=KeyboardInterrupt),
            redirect_stdout(io.StringIO()) as out,
        ):
            self.assertEqual(main(['gold', 'begin', '--run-id', str(uuid.uuid4())]), 130)
        res2 = json.loads(out.getvalue())
        self.assertEqual(res2['status'], 'FAILED')
        self.assertEqual(res2['error']['kind'], 'UNCERTAIN_WRITER')

    def test_gold_inputs_and_stale(self):
        st = self.state()
        gi = gold_inputs(st)
        self.assertEqual(gi['silver_run_id'], 'silver-run')
        self.assertEqual(set(gi['silver_inputs']), set(TABLES))
        st['gold']['checkpoint'] = {'run_id': 'g1', 'inputs': {'silver_run_id': 'old'}, 'snapshots': {}}
        self.assertTrue(gold_stale(st))
        st['gold']['checkpoint']['inputs']['silver_run_id'] = 'silver-run'
        self.assertFalse(gold_stale(st))

    def test_validate_output_checks_counts_and_snapshot(self):
        row = {
            'target_table': 'iceberg.bronze_olist.orders',
            'source_count': 5,
            'captured_count': 5,
            'target_count': 100,
            'result_kind': 'DATA',
            'snapshot_id': '9223372036854775807',
        }
        self.assertEqual(validate_output('orders', row)['target_count'], 100)
        bad = deepcopy(row)
        bad['captured_count'] = 4
        with self.assertRaises(RunnerError):
            validate_output('orders', bad)

    def test_recovery_rejects_unverified_state(self):
        st = self.state()

        class Store:
            def load(self, verify=None):
                return deepcopy(st)

        with patch('run_dbt.run_worker', return_value={'checks': {'state_verified': False}}):
            with self.assertRaises(StateError):
                recover_state(Store(), {}, None)

    def test_bronze_abandon_batch_rolls_back_only_partial_tables_and_marks_abandoned(self):
        with self.assertRaises(IngestError) as rctx:
            retry_action('ABANDONED')
        self.assertEqual(rctx.exception.code, 'BATCH_ABANDONED')

        bid = '11111111-1111-1111-1111-111111111111'
        input_snaps = {t: str(1000 + i) for i, t in enumerate(TABLES)}
        live_snaps = {f'iceberg.bronze_olist.{t}': 1000 + i for i, t in enumerate(TABLES)}
        # Simulate partial write on 2 tables before failure on table 5
        live_snaps['iceberg.bronze_olist.customers'] = 9991
        live_snaps['iceberg.bronze_olist.sellers'] = 9992

        executed_sql = []

        class FakeCatalog:
            def tableExists(self, _target):
                return True

        class FakeSpark:
            catalog = FakeCatalog()

            def sql(self, stmt):
                executed_sql.append(stmt)
                # Update simulated snapshot when rollback_to_snapshot is called
                if 'rollback_to_snapshot' in stmt:
                    inner = stmt.split('(', 1)[1].rstrip(')')
                    tbl_part, snap_part = inner.split(',')
                    short = tbl_part.strip().strip("'")
                    live_snaps[f'iceberg.{short}'] = int(snap_part.strip())

        ctrl = object.__new__(Control)
        ctrl.spark = FakeSpark()
        ctrl.guard = lambda: None
        ctrl.require_clear = lambda: None
        ctrl.batch = lambda _id: {
            'batch_id': bid,
            'mode': 'INCREMENTAL',
            'status': 'FAILED',
            'source_profile': 'olist',
            'input_snapshots': input_snaps,
        }
        pg_calls = []

        def fake_query(sql, params=()):
            pg_calls.append((sql, params))
            return [{'payload': {'batch_id': bid, 'status': 'ABANDONED'}}]

        ctrl.query = fake_query

        # Without confirmation -> must fail
        with self.assertRaises(IngestError) as ctx:
            ctrl.abandon_batch(bid, confirmed=False)
        self.assertEqual(ctx.exception.code, 'CONFIRM_STOP_REQUIRED')

        # With confirmation -> rolls back ONLY customers & sellers, leaves 6 untouched, marks ABANDONED
        with patch('bronze_ingest.sink.current_snapshot', side_effect=lambda _sp, tgt: live_snaps[tgt]):
            res = ctrl.abandon_batch(bid, confirmed=True, reason='fixed oracle date')

        self.assertEqual(res['status'], 'ABANDONED')
        self.assertFalse(res['already_abandoned'])
        rolled = {r['table']: (r['from_snapshot'], r['to_snapshot']) for r in res['rolled_back_tables']}
        self.assertEqual(
            rolled,
            {
                'customers': (9991, int(input_snaps['customers'])),
                'sellers': (9992, int(input_snaps['sellers'])),
            },
        )
        self.assertEqual(len(executed_sql), 2)
        self.assertTrue(any('abandon_bronze_batch' in sql for sql, _ in pg_calls))

        # Already ABANDONED -> idempotent no-op
        ctrl.batch = lambda _id: {'batch_id': bid, 'mode': 'INCREMENTAL', 'status': 'ABANDONED'}
        res2 = ctrl.abandon_batch(bid, confirmed=True)
        self.assertTrue(res2['already_abandoned'])
        self.assertEqual(res2['rolled_back_tables'], [])


if __name__ == '__main__':
    unittest.main()
