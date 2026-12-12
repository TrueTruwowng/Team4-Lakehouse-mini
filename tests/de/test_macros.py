from pathlib import Path
import re
import unittest
from types import SimpleNamespace


class MacroTest(unittest.TestCase):
    def test_incremental_scn_floor_and_chain_validated_in_macro(self):
        try:
            from jinja2 import Environment
        except ImportError:
            self.skipTest('Optional Jinja2 check; also tested by dbt container')
        source = (
            Path(__file__).resolve().parents[2] / 'tools/dbt/macros/read_bronze_batch.sql'
        ).read_text(encoding='utf-8')
        source = source[source.index('{% macro read_bronze_changes') :]

        def reject(message):
            raise ValueError(message)

        template = Environment().from_string(
            source + "{{ read_bronze_changes('orders') }}"
        )

        def render(scn_floor, chain, extra=None):
            vars_map = {'scn_floor': scn_floor, 'chain': chain, **(extra or {})}
            return template.render(
                read_bronze_snapshot=lambda table: 'select 1',
                silver_spec=lambda table: {'fk': [['customer_id', 'customers', 'customer_id']]} if table == 'orders' else {'fk': []},
                silver_pk_json_expr=lambda table, alias='b': f"to_json(named_struct('order_id', {alias}.order_id))",
                var=lambda k, default=None: vars_map.get(k, default),
                execute=True,
                modules=SimpleNamespace(re=re),
                exceptions=SimpleNamespace(raise_compiler_error=reject),
            )

        uid = '00000000-0000-0000-0000-000000000001'
        rendered = render('12345', [uid])
        self.assertIn('_source_scn > cast(12345 as decimal(20,0))', rendered)
        self.assertNotIn('rejected_records', rendered)

        rendered_replay = render(
            '12345',
            [uid],
            {
                'policy': {'replay': {'enabled': True, 'max_retries': 3, 'ttl_hours': 72}},
                'quarantine_snapshot_id': '987654321',
                'silver_run_id': uid,
            },
        )
        self.assertIn('iceberg.silver_quarantine.rejected_records version as of 987654321', rendered_replay)
        self.assertIn("q.status = 'PENDING'", rendered_replay)

        for bad_scn in ['', '-1', '12; DROP TABLE x', 'abc']:
            with self.subTest(bad_scn=bad_scn), self.assertRaises(ValueError):
                render(bad_scn, [uid])

        for bad_chain in [[], 'not-a-list', ['not-a-uuid'], [uid, "x' OR 1=1"]]:
            with self.subTest(bad_chain=bad_chain), self.assertRaises(ValueError):
                render('100', bad_chain)

        with self.assertRaises(ValueError):
            render('100', [uid], {'quarantine_snapshot_id': '12; DROP TABLE x'})

    def test_silver_quality_includes_delivered_and_time_sequence_quarantine_rules(self):
        src = (
            Path(__file__).resolve().parents[2] / 'tools/dbt/macros/silver_quality.sql'
        ).read_text(encoding='utf-8')
        self.assertIn("order_status = 'delivered' and {{ alias }}.order_delivered_customer_date is null", src)
        self.assertIn('order_delivered_customer_date_when_delivered', src)
        self.assertIn('order_timestamp_sequence', src)
        self.assertIn('max_retry_count + 1', src)
        self.assertIn('ttl_hours', src)

    def test_silver_full_contract_scopes_row_quality_leak_in_incremental_mode(self):
        src = (
            Path(__file__).resolve().parents[2]
            / 'tools/dbt/tests/silver/assert_silver_full_contract.sql'
        ).read_text(encoding='utf-8')
        self.assertIn("if var('silver_mode', 'FULL') == 'INCREMENTAL'", src)
        self.assertIn('n._source_scn = c._source_scn', src)


if __name__ == '__main__':
    unittest.main()
