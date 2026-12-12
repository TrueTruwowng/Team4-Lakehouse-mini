"""Step-by-step Silver & Gold WAP checks; no Docker or live Spark required."""
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'tools/dbt'))
from state_store import StateStore
from run_dbt import (
    TABLES,
    BRONZE_CONTRACT,
    SILVER_RULE,
    BlockedError,
    silver_begin,
    silver_write,
    silver_audit,
    silver_publish,
    silver_commit,
    abandon_layer,
)


def _fake_batch(batch_id, mode='FULL', scn='100', scn_from=None, baseline=None, input_batch=None):
    return {
        'batch_id': batch_id,
        'mode': mode,
        'source_scn': scn,
        'scn_from': scn_from,
        'baseline_batch_id': baseline,
        'input_batch_id': input_batch,
        'source_instance_id': '0' * 32,
        'source_pdb': 'FREEPDB1',
        'source_schema': 'OLIST',
        'schema_hash': 'a' * 64,
        'contract_version': BRONZE_CONTRACT,
        'status': 'SUCCEEDED',
        'outputs': {
            t: {
                'table_name': t,
                'target_table': f'iceberg.bronze_olist.{t}',
                'result_kind': 'DATA',
                'snapshot_id': '1000',
                'source_count': 10,
                'captured_count': 10,
                'target_count': 10,
            }
            for t in TABLES
        },
    }


class StepWapTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = StateStore(Path(self.temp.name) / 'runs', lambda: None)

    def _begin_args(self, run_id, mode='full', batch_id=None, replace=False):
        return SimpleNamespace(
            run_id=run_id,
            mode=mode,
            batch_id=batch_id,
            replace_checkpoint=replace,
            reinitialize_state=False,
            confirm_writer_stopped=False,
        )

    def test_same_run_id_resumes_frozen_inputs_and_other_run_is_blocked(self):
        u1 = str(uuid.uuid4())
        u2 = str(uuid.uuid4())
        b1 = _fake_batch(u1)

        def fake_worker(_cfg, req, _db):
            if req['action'] == 'inspect':
                return {'snapshots': {t: None for t in TABLES}}
            if req['action'] == 'prepare':
                return {'snapshots': {t: None for t in TABLES}, 'delta_counts': {t: 10 for t in TABLES}}
            raise AssertionError('unexpected action: ' + req['action'])

        with patch('run_dbt.load_batch', return_value=b1), patch('run_dbt.run_worker', side_effect=fake_worker):
            r1 = silver_begin(self.store, None, {}, self._begin_args(u1, 'full', u1))
            self.assertEqual(r1['status'], 'OK')
            # Re-running begin with same UUID returns frozen inputs without calling prepare again
            r1_again = silver_begin(self.store, None, {}, self._begin_args(u1, 'full', u1))
            self.assertEqual(r1_again['status'], 'OK')
            self.assertTrue(r1_again.get('resumed'))
            # Another UUID is BLOCKED
            with self.assertRaises(BlockedError):
                silver_begin(self.store, None, {}, self._begin_args(u2, 'full', u2))

    def test_full_step_lifecycle_and_d3_publish_barrier(self):
        u1 = str(uuid.uuid4())
        b1 = _fake_batch(u1)

        def fake_worker(_cfg, req, _db):
            act = req['action']
            if act == 'inspect':
                return {'snapshots': {t: None for t in TABLES}}
            if act == 'prepare':
                return {'snapshots': {t: None for t in TABLES}, 'delta_counts': {t: 10 for t in TABLES}}
            if act == 'write-table':
                return {'table': req['table'], 'candidate_snapshot': '200'}
            if act == 'audit-table':
                return {
                    'table': req['table'],
                    'candidate_snapshot': '200',
                    'checks': {
                        'row_count': 10,
                        'input_count': 10,
                        'accepted_count': 10,
                        'rejected_count': 0,
                        'new_rejected_count': 0,
                        'threshold_rows': 1,
                        'rejected_by_reason': {},
                        'warnings': {},
                        'tests': ['test.ok'],
                        'dbt_invocations': ['inv1'],
                    },
                }
            if act == 'publish-table':
                return {'table': req['table'], 'snapshot_id': '200', 'already_published': False, 'resolved_quarantine_rows': 0}
            raise AssertionError('unexpected ' + act)

        with patch('run_dbt.load_batch', return_value=b1), patch('run_dbt.run_worker', side_effect=fake_worker):
            silver_begin(self.store, None, {}, self._begin_args(u1, 'full', u1))
            # Child table cannot write before parent
            with self.assertRaises(BlockedError):
                silver_write(self.store, None, {}, SimpleNamespace(run_id=u1, table='orders'))
            # Write & audit first 7 tables; publish still blocked until all 8 audited (D3)
            for t in TABLES[:-1]:
                silver_write(self.store, None, {}, SimpleNamespace(run_id=u1, table=t))
                silver_audit(self.store, None, {}, SimpleNamespace(run_id=u1, table=t))
            with self.assertRaises(BlockedError):
                silver_publish(self.store, None, {}, SimpleNamespace(run_id=u1, table=TABLES[0]))
            # Finish 8th table
            silver_write(self.store, None, {}, SimpleNamespace(run_id=u1, table=TABLES[-1]))
            silver_audit(self.store, None, {}, SimpleNamespace(run_id=u1, table=TABLES[-1]))
            # Now publish all 8 and commit
            for t in TABLES:
                pub = silver_publish(self.store, None, {}, SimpleNamespace(run_id=u1, table=t))
                self.assertEqual(pub['status'], 'OK')
            com = silver_commit(self.store, None, {}, SimpleNamespace(run_id=u1))
            self.assertEqual(com['status'], 'OK')
            # Idempotent re-commit returns ALREADY_DONE
            self.assertEqual(
                silver_commit(self.store, None, {}, SimpleNamespace(run_id=u1))['status'],
                'ALREADY_DONE',
            )

    def test_abandon_allows_next_incremental_without_full(self):
        # Establish initial checkpoint at SCN 100
        u0 = str(uuid.uuid4())
        b0 = _fake_batch(u0, 'FULL', '100')
        rec0 = self.store.start(
            'silver',
            {'batch': b0, 'chain': [u0], 'scn_floor': '0', 'as_of': '2026-12-09T00:00:00+00:00', 'policy': {}, 'rule_version': SILVER_RULE},
            {t: None for t in TABLES},
            'FULL',
            run_id=u0,
            units=TABLES,
        )
        self.store.finish(
            rec0,
            proof={'snapshots': {t: '10' for t in TABLES}, 'checks': {'row_counts': {t: 10 for t in TABLES}}},
        )

        # Start incremental U1, abandon it
        u1 = str(uuid.uuid4())
        u2 = str(uuid.uuid4())
        b1 = _fake_batch(u1, 'INCREMENTAL', '200', scn_from='100', baseline=u0, input_batch=u0)
        b2 = _fake_batch(u2, 'INCREMENTAL', '300', scn_from='200', baseline=u0, input_batch=u1)

        def fake_worker(_cfg, req, _db):
            if req['action'] == 'inspect':
                return {'snapshots': {t: '10' for t in TABLES}}
            if req['action'] == 'prepare':
                return {'snapshots': {t: '10' for t in TABLES}, 'delta_counts': {t: 5 for t in TABLES}}
            if req['action'] == 'abandon-quarantine':
                return {'abandoned_run_id': req['run_id'], 'snapshots': {t: '10' for t in TABLES}}
            raise AssertionError(req['action'])

        class FakeDB:
            def __init__(self, batches):
                self.batches = batches

            def query(self, sql):
                return self.batches

        with (
            patch('run_dbt.run_worker', side_effect=fake_worker),
            patch('run_dbt.require_stopped'),
            patch('run_dbt.load_batch', side_effect=lambda _db, bid: b1 if bid == u1 else b2),
        ):
            r1 = silver_begin(self.store, FakeDB([b1]), {}, self._begin_args(u1, 'incremental'))
            self.assertEqual(r1['status'], 'OK')
            ab = abandon_layer(self.store, None, {}, 'silver', u1, confirm=True)
            self.assertEqual(ab['status'], 'OK')
            # Next incremental run U2 succeeds cumulatively [u1, u2] from scn_floor=100 — NO Full required!
            r2 = silver_begin(self.store, FakeDB([b1, b2]), {}, self._begin_args(u2, 'incremental'))
            self.assertEqual(r2['status'], 'OK')
            self.assertEqual(r2['scn_floor'], '100')
            self.assertEqual(r2['chain'], [u1, u2])

    def test_abandon_rejects_publish_phase_before_mutating_quarantine(self):
        from state_store import StateError

        u1 = str(uuid.uuid4())
        b1 = _fake_batch(u1, 'FULL', '100')
        worker_actions = []

        def fake_worker(_cfg, req, _db):
            worker_actions.append(req['action'])
            if req['action'] == 'inspect':
                return {'snapshots': {t: None for t in TABLES}}
            if req['action'] == 'prepare':
                return {'snapshots': {t: None for t in TABLES}, 'delta_counts': {t: 10 for t in TABLES}}
            if req['action'] == 'write-table':
                return {'table': req['table'], 'candidate_snapshot': '101', 'dbt_invocations': ['inv1']}
            if req['action'] == 'audit-table':
                return {
                    'table': req['table'],
                    'candidate_snapshot': '101',
                    'checks': {'row_count': 10, 'input_count': 10, 'accepted_count': 10, 'rejected_count': 0, 'new_rejected_count': 0, 'threshold_rows': 100, 'rejected_by_reason': {}, 'tests': ['t1'], 'dbt_invocations': ['inv2']},
                }
            if req['action'] == 'abandon-quarantine':
                raise AssertionError('abandon-quarantine must NOT be called when phase=PUBLISH')
            raise AssertionError(req['action'])

        with (
            patch('run_dbt.run_worker', side_effect=fake_worker),
            patch('run_dbt.require_stopped'),
            patch('run_dbt.load_batch', return_value=b1),
        ):
            silver_begin(self.store, None, {}, self._begin_args(u1, 'full', batch_id=u1))
            for t in TABLES:
                silver_write(self.store, None, {}, SimpleNamespace(run_id=u1, table=t))
                silver_audit(self.store, None, {}, SimpleNamespace(run_id=u1, table=t))
            # Enter PUBLISH phase before any main snapshot changes
            self.store.mark_publish_started('silver', u1)
            worker_actions.clear()
            with self.assertRaises(StateError):
                abandon_layer(self.store, None, {}, 'silver', u1, confirm=True)
            self.assertEqual(worker_actions, [])


if __name__ == '__main__':
    unittest.main()
