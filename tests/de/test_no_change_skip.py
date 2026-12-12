"""Silver/Gold bỏ qua khi không có gì mới: Silver dời mốc đầu vào giữ snapshot, Gold so snapshot Silver thay vì run_id."""
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'tools/dbt'))
from state_store import StateStore  # noqa: E402
import run_dbt  # noqa: E402

TABLES = run_dbt.TABLES
RULE = run_dbt.SILVER_RULE


def batch(batch_id, scn):
    return {'batch_id': batch_id, 'source_scn': str(scn)}


class SilverNoChangeCommitTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = StateStore(Path(self.temp.name) / 'runs', lambda: None)
        # Checkpoint ban đầu: run FULL đã commit với snapshot s1..s8.
        self.first = str(uuid.uuid4())
        rec = self.store.start(
            'silver',
            {'batch': batch('b1', 100), 'chain': ['b1'], 'scn_floor': '0', 'rule_version': RULE},
            {t: None for t in TABLES},
            'FULL',
            run_id=self.first,
            units=TABLES,
        )
        self.snaps = {t: str(i + 1) for i, t in enumerate(TABLES)}
        self.store.finish(rec, proof={'snapshots': self.snaps, 'checks': {'row_counts': {t: 10 for t in TABLES}}})

    def test_no_change_commit_moves_inputs_but_keeps_run_id_and_snapshots(self):
        rid = str(uuid.uuid4())
        self.store.start(
            'silver',
            {'batch': batch('b2', 200), 'chain': ['b2'], 'scn_floor': '100', 'rule_version': RULE},
            self.snaps,
            'INCREMENTAL',
            run_id=rid,
            units=TABLES,
            no_changes=True,
        )
        doc = run_dbt.silver_commit(self.store, None, None, SimpleNamespace(run_id=rid))
        self.assertEqual(doc['status'], 'NO_CHANGES')
        self.assertEqual(doc['checkpoint_batch_id'], 'b2')
        self.assertTrue(all(c['net'] == 0 for c in doc['changes']))
        mark = self.store.load()['silver']['checkpoint']
        self.assertEqual(mark['run_id'], self.first)
        self.assertEqual(mark['snapshots'], self.snaps)
        self.assertEqual(mark['inputs']['batch']['batch_id'], 'b2')
        self.assertIsNone(self.store.load()['silver']['active_run'])

    def test_no_change_commit_without_new_batch_keeps_checkpoint_inputs(self):
        rid = str(uuid.uuid4())
        self.store.start(
            'silver',
            {'batch': batch('b1', 100), 'chain': [], 'scn_floor': '100', 'rule_version': RULE},
            self.snaps,
            'INCREMENTAL',
            run_id=rid,
            units=TABLES,
            no_changes=True,
        )
        run_dbt.silver_commit(self.store, None, None, SimpleNamespace(run_id=rid))
        mark = self.store.load()['silver']['checkpoint']
        self.assertEqual(mark['inputs']['chain'], ['b1'])


class GoldUpToDateTest(unittest.TestCase):
    def inputs(self, silver_run, snaps, rule=None):
        return {
            'silver_run_id': silver_run,
            'rule_version': rule or run_dbt.GOLD_RULE,
            'silver_inputs': {t: {'snapshot_id': s} for t, s in snaps.items()},
        }

    def test_same_silver_snapshots_with_new_silver_run_id_is_up_to_date(self):
        snaps = {t: str(i) for i, t in enumerate(TABLES)}
        mark = {'inputs': self.inputs('run-a', snaps)}
        self.assertTrue(run_dbt.gold_up_to_date(mark, self.inputs('run-b', dict(snaps))))

    def test_changed_snapshot_or_rule_requires_rebuild(self):
        snaps = {t: str(i) for i, t in enumerate(TABLES)}
        mark = {'inputs': self.inputs('run-a', snaps)}
        changed = dict(snaps, orders='999')
        self.assertFalse(run_dbt.gold_up_to_date(mark, self.inputs('run-b', changed)))
        self.assertFalse(run_dbt.gold_up_to_date(mark, self.inputs('run-a', snaps, rule='other')))
        self.assertFalse(run_dbt.gold_up_to_date(None, self.inputs('run-a', snaps)))

    def test_gold_stale_compares_snapshots(self):
        snaps = {t: str(i) for i, t in enumerate(TABLES)}
        state = {
            'gold': {'checkpoint': {'inputs': self.inputs('run-a', snaps)}},
            'silver': {'checkpoint': {'run_id': 'run-b', 'snapshots': snaps}},
        }
        self.assertFalse(run_dbt.gold_stale(state))
        state['silver']['checkpoint']['snapshots'] = dict(snaps, orders='999')
        self.assertTrue(run_dbt.gold_stale(state))


class RowChangesTest(unittest.TestCase):
    def test_incremental_splits_inserted_and_updated(self):
        out = run_dbt.row_changes(
            {'orders': 100},
            {'orders': 105},
            {'orders': {'input_count': 12, 'accepted_count': 10, 'rejected_count': 2}},
        )
        self.assertEqual(
            out,
            [{'table': 'orders', 'before': 100, 'after': 105, 'net': 5,
              'input': 12, 'accepted': 10, 'rejected': 2, 'inserted': 5, 'updated': 5}],
        )

    def test_full_or_missing_before_has_no_split(self):
        self.assertNotIn('inserted', run_dbt.row_changes({}, {'orders': 5})[0])
        full = run_dbt.row_changes({'orders': 9}, {'orders': 5}, {'orders': {'accepted_count': 5}}, incremental=False)[0]
        self.assertEqual(full['net'], -4)
        self.assertNotIn('updated', full)


if __name__ == '__main__':
    unittest.main()


class WapBranchNameTest(unittest.TestCase):
    """Silver và Gold dùng chung run_id nhưng phải khác tên nhánh WAP (tránh 'Cannot override ref' khi Gold đọc Silver)."""

    def test_branch_names_carry_layer_and_run_id(self):
        from state_store import StateError, wap_branch

        rid = str(uuid.uuid4())
        hexid = rid.replace('-', '')
        self.assertEqual(wap_branch('silver', rid), 'wap_silver_' + hexid)
        self.assertEqual(wap_branch('gold', rid.upper()), 'wap_gold_' + hexid)
        with self.assertRaises(StateError):
            wap_branch('bronze', rid)
