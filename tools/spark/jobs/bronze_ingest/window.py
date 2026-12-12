"""Read-only backfill window probe: map timestamp to SCN and inspect Oracle undo history."""
import re

from .contract import TABLES, IngestError
from .delta import delta_counts

HISTORY_CODES = {'ORA-01555', 'ORA-08180', 'ORA-08181', 'ORA-01466', 'ORA-08103', 'ORA-30052'}
_AT = re.compile(r'[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}')
_OFFSET = re.compile(r'[+-][0-9]{2}:[0-9]{2}')


def history_gone(exc):
    return bool(set(re.findall(r'ORA-[0-9]{5}', str(exc))) & HISTORY_CODES)


def plan_window(source, control, identity, profile, at_vn, vn_offset='+07:00'):
    """Return window plan dict without mutating Oracle, Iceberg, or control ledger.

    When Oracle undo history has expired, returns {'expired': True, 'why': ...} instead of raising.
    """
    if not _AT.fullmatch(str(at_vn)) or not _OFFSET.fullmatch(str(vn_offset)):
        raise IngestError(
            'INVALID_PARAMS',
            'Mốc thời gian phải dạng YYYY-MM-DD HH:MM:SS và độ lệch dạng +07:00.',
        )
    try:
        scn_at = int(
            source.query(
                "SELECT TIMESTAMP_TO_SCN(CAST(FROM_TZ(TO_TIMESTAMP(?, 'YYYY-MM-DD HH24:MI:SS'), ?) "
                "AT TIME ZONE DBTIMEZONE AS TIMESTAMP)) AS scn FROM dual",
                (at_vn, vn_offset),
            )[0]['scn']
        )
    except Exception as exc:
        if history_gone(exc):
            return {'expired': True, 'why': 'không đổi được mốc thời gian sang SCN'}
        raise
    scn_now = source.scn()
    watermark = int(control.watermark(identity, profile)['current_scn'])
    lookback = scn_at if scn_at < watermark else None
    per_table = {}
    for table in TABLES:
        row = {}
        try:
            if lookback is not None:
                source.query(
                    f'SELECT 1 AS ok FROM OLIST.{table.source_table} AS OF SCN {lookback} WHERE ROWNUM = 1'
                )
                row['probe'] = 'OK'
            if scn_now > watermark:
                live, deleted = delta_counts(source, table, watermark, scn_now, lookback)
                row['changed_keys'] = live + deleted
                row['live_keys'] = live
                row['deleted_keys_ignored'] = deleted
            else:
                row['changed_keys'] = 0
                row['live_keys'] = 0
                row['deleted_keys_ignored'] = 0
        except Exception as exc:
            if history_gone(exc):
                first_line = str(exc).strip().splitlines()[0][:100]
                return {'expired': True, 'why': f'bảng {table.name}: {first_line}'}
            raise
        per_table[table.name] = row
    return {
        'expired': False,
        'scn_at': scn_at,
        'current_scn': scn_now,
        'watermark_scn': watermark,
        'lookback_scn': lookback,
        'per_table': per_table,
    }
