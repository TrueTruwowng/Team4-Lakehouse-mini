import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'tools/dbt'))
from state_store import StateStore, StateError, RecoveryRequired, SCHEMA_VERSION


TABLES = (
    'product_category_name_translation',
    'customers',
    'sellers',
    'products',
    'orders',
    'order_items',
    'order_payments',
    'order_reviews',
)


class StateStoreV2Test(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = StateStore(Path(self.temp.name) / 'runs', lambda: None)

    def start_silver(self, run_id=None):
        return self.store.start(
            'silver',
            {'batch': {'batch_id': 'b', 'source_scn': '100'}, 'rule_version': 'olist-silver-v5'},
            {t: None for t in TABLES},
            'FULL',
            run_id=run_id,
            units=TABLES,
        )

    def test_schema_version_is_2_and_persists_external_run_id(self):
        ext = str(uuid.uuid4())
        rec = self.start_silver(run_id=ext)
        self.assertEqual(rec['run_id'], ext)
        state = self.store.load()
        self.assertEqual(state['schema_version'], SCHEMA_VERSION)
        self.assertEqual(state['silver']['active_run']['run_id'], ext)

    def test_rewrite_invalidates_audit_of_table_and_descendants(self):
        rec = self.start_silver()
        rid = rec['run_id']
        for t in TABLES:
            self.store.mark_written('silver', rid, t, candidate_snapshot='10')
            self.store.mark_audited('silver', rid, t, checks={'row_count': 1})
        loaded = self.store.get_run(rid, layer='silver')
        self.assertEqual(loaded['wap']['phase'], 'AUDITED')
        self.assertTrue(all(v['audited'] for v in loaded['wap']['tables'].values()))

        # Re-writing customers must invalidate customers + orders + order_items + order_payments + order_reviews,
        # while keeping unrelated tables (sellers, products, product_category_name_translation) audited!
        self.store.mark_written('silver', rid, 'customers', candidate_snapshot='11')
        after = self.store.get_run(rid, layer='silver')
        self.assertEqual(after['wap']['phase'], 'WRITE')
        for invalidated in ('customers', 'orders', 'order_items', 'order_payments', 'order_reviews'):
            self.assertFalse(after['wap']['tables'][invalidated]['audited'])
        for untouched in ('product_category_name_translation', 'sellers', 'products'):
            self.assertTrue(after['wap']['tables'][untouched]['audited'])

    def test_publish_requires_all_tables_audited(self):
        rec = self.start_silver()
        rid = rec['run_id']
        self.store.mark_written('silver', rid, 'customers', candidate_snapshot='10')
        self.store.mark_audited('silver', rid, 'customers', checks={})
        with self.assertRaises(StateError):
            self.store.mark_publish_started('silver', rid)

    def test_abandon_works_for_silver_and_gold_before_publish_only(self):
        # Silver abandon before publish
        srec = self.start_silver()
        self.store.record_failure('silver', srec['run_id'], {'kind': 'THRESHOLD', 'message': 'too many'})
        ab = self.store.abandon('silver', srec['run_id'])
        self.assertEqual(ab['status'], 'ABANDONED')
        self.assertIsNone(self.store.peek()['silver']['active_run'])

        # Gold abandon before publish
        grec = self.store.start(
            'gold',
            {'silver_run_id': str(uuid.uuid4()), 'source_scn': '100'},
            {},
            'FULL',
            units=('dims', 'facts', 'marts'),
        )
        self.store.record_failure('gold', grec['run_id'], {'kind': 'AUDIT', 'message': 'mart mismatch'})
        gab = self.store.abandon('gold', grec['run_id'])
        self.assertEqual(gab['status'], 'ABANDONED')
        self.assertIsNone(self.store.peek()['gold']['active_run'])

    def test_abandon_rejected_once_publish_started(self):
        rec = self.start_silver()
        rid = rec['run_id']
        for t in TABLES:
            self.store.mark_written('silver', rid, t, candidate_snapshot='10')
            self.store.mark_audited('silver', rid, t, checks={})
        self.store.mark_publish_started('silver', rid)
        with self.assertRaises(StateError):
            self.store.abandon('silver', rid)

    def test_missing_or_corrupt_state_requires_recovery(self):
        rec = self.start_silver()
        self.store.finish(
            rec,
            proof={'snapshots': {t: '10' for t in TABLES}, 'checks': {'row_counts': {t: 1 for t in TABLES}}},
        )
        self.store.path.unlink()
        with self.assertRaises(RecoveryRequired):
            self.store.load()
        recovered = self.store.load(verify=lambda s: True)
        self.assertEqual(recovered['silver']['checkpoint']['run_id'], rec['run_id'])


if __name__ == '__main__':
    unittest.main()
