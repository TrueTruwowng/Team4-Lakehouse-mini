"""Small JSON run journal (schema v2). Mutations require the caller's advisory lock.

A durable history record carries the next state before state.json is replaced.
Supports step-by-step WAP progress for both Silver (per-table) and Gold (per-tier),
external run_id (UUID5 from Airflow), and pre-publish abandon for both layers.
"""
from copy import deepcopy
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import uuid

SCHEMA_VERSION = 2
LAYERS = ('silver', 'gold')

SILVER_CHILDREN = {
    'product_category_name_translation': ('products', 'order_items'),
    'customers': ('orders', 'order_items', 'order_payments', 'order_reviews'),
    'sellers': ('order_items',),
    'products': ('order_items',),
    'orders': ('order_items', 'order_payments', 'order_reviews'),
    'order_items': (),
    'order_payments': (),
    'order_reviews': (),
}

GOLD_TIER_CHILDREN = {
    'dims': ('facts', 'marts'),
    'facts': ('marts',),
    'marts': (),
}


class StateError(RuntimeError):
    pass


class RecoveryRequired(StateError):
    pass


def now():
    return datetime.now(timezone.utc).isoformat()


def empty_state():
    return {
        'schema_version': SCHEMA_VERSION,
        'revision': 0,
        **{
            layer: {'checkpoint': None, 'active_run': None, 'recent_runs': []}
            for layer in LAYERS
        },
    }


def _same_owner(path):
    if not hasattr(os, 'geteuid'):
        return False
    return path.stat().st_uid == os.geteuid()


def shared_directory(path):
    """Shared UID or shared group required; setgid keeps new files in that group."""
    path = Path(path)
    if not path.exists():
        if not path.parent.exists():
            shared_directory(path.parent)
        path.mkdir(mode=0o2775, exist_ok=True)
    if _same_owner(path):
        try:
            path.chmod(0o2775)
        except OSError:
            pass
    if not os.access(path, os.W_OK | os.X_OK):
        raise StateError('Thư mục cần cùng UID hoặc shared GID với quyền ghi: ' + str(path))
    return path


def compact_checks(checks):
    result = deepcopy(checks)
    tests = result.pop('tests', None)
    if tests is not None:
        result['tests_total'] = len(tests)
        result['tests_passed'] = len(tests)
    return result


def atomic_json(path, value):
    path = Path(path)
    shared_directory(path.parent)
    payload = (
        json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, indent=2)
        + '\n'
    )
    fd, temporary = tempfile.mkstemp(prefix='.' + path.name + '.', dir=path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            if hasattr(os, 'chmod'):
                try:
                    os.chmod(temporary, 0o664)
                except OSError:
                    pass
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        if hasattr(os, 'O_DIRECTORY'):
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


# Silver và Gold dùng chung một run_id (UUID của DAG run) nên nhánh WAP phải mang tên tầng: nếu trùng tên, các bảng Silver
# có nhánh của Silver và khi phiên Gold đặt spark.wap.branch rồi đọc Silver bằng `VERSION AS OF <snapshot>`, Iceberg báo
# "Cannot override ref". Tên nhánh: wap_silver_<run_id hex> / wap_gold_<run_id hex> (nhìn tên biết run và tầng).
WAP_LAYERS = ('silver', 'gold')


def wap_branch(layer, run_id):
    if layer not in WAP_LAYERS:
        raise StateError('Layer ngoài phạm vi WAP: ' + str(layer))
    return 'wap_' + layer + '_' + uuid.UUID(str(run_id)).hex


def validate_state(doc):
    if not isinstance(doc, dict) or doc.get('schema_version') != SCHEMA_VERSION:
        raise StateError('JSON không đúng phiên bản state (cần schema_version=2).')
    if type(doc.get('revision')) is not int or doc['revision'] < 0:
        raise StateError('JSON thiếu revision hợp lệ.')
    for layer in LAYERS:
        section = doc.get(layer)
        if not isinstance(section, dict) or set(section) != {
            'checkpoint',
            'active_run',
            'recent_runs',
        }:
            raise StateError('JSON thiếu trạng thái ' + layer)
        if not isinstance(section['recent_runs'], list):
            raise StateError('recent_runs phải là danh sách.')
        for key in ['checkpoint', 'active_run']:
            if section[key] is not None and not isinstance(section[key], dict):
                raise StateError(key + ' phải là object hoặc null.')
    return doc


class StateStore:
    def __init__(self, directory, guard=None):
        self.directory = Path(directory)
        self.path = self.directory / 'state.json'
        self.backup = self.directory / 'state.json.bak'
        self.history = self.directory / 'history'
        self.guard = guard

    def _guard(self):
        if self.guard is None:
            raise StateError('Ghi state cần khóa chung PostgreSQL.')
        self.guard()

    def prepare(self):
        """Called under the writer lock; migrate only files owned by this UID."""
        self._guard()
        shared_directory(self.directory.parent)
        shared_directory(self.directory)
        shared_directory(self.history)
        for path in [self.path, self.backup, *self.history.glob('*.json')]:
            if path.exists() and _same_owner(path):
                try:
                    path.chmod(0o664)
                except OSError:
                    pass

    def peek(self):
        """Read one atomic state snapshot without lock, history scans or recovery."""
        if not self.path.exists():
            if self.backup.exists() or (
                self.history.exists() and any(self.history.glob('*.json'))
            ):
                raise RecoveryRequired(
                    'State thiếu; dùng recover-state, không tự suy ra từ main.'
                )
            return empty_state()
        return deepcopy(validate_state(self._read(self.path)))

    def _read(self, path):
        try:
            return json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError) as exc:
            raise StateError('Không đọc được JSON: ' + path.name) from exc

    def records(self):
        result = []
        if self.history.exists():
            for path in sorted(self.history.glob('*.json')):
                record = self._read(path)
                if not isinstance(record, dict) or record.get('layer') not in LAYERS:
                    raise RecoveryRequired('History không hợp lệ: ' + path.name)
                try:
                    if str(uuid.UUID(record['run_id'])) != record['run_id']:
                        raise ValueError()
                    validate_state(record['state_after'])
                    if record['revision'] != record['state_after']['revision']:
                        raise ValueError()
                except (KeyError, ValueError, TypeError, StateError) as exc:
                    raise RecoveryRequired('History không hợp lệ: ' + path.name) from exc
                result.append(record)
        return result

    def load(self, verify=None):
        records = self.records()
        latest = max(records, key=lambda r: r['revision'], default=None)
        problem = False
        try:
            state = validate_state(self._read(self.path))
        except StateError:
            if not self.path.exists() and not self.backup.exists() and not records:
                return empty_state()
            problem = True
            try:
                state = validate_state(self._read(self.backup))
            except StateError:
                state = None
        if state is not None and latest is not None and latest['revision'] < state['revision']:
            raise RecoveryRequired('State đi trước history; không suy đoán checkpoint.')
        if latest is not None and (
            state is None
            or latest['revision'] != state['revision']
            or latest['state_after'] != state
        ):
            problem = True
            state = latest['state_after']
        if state is None or (latest is None and state['revision'] != 0):
            raise RecoveryRequired(
                'Thiếu history để xác minh checkpoint; yêu cầu Full có chủ đích.'
            )
        if problem:
            if verify is None or verify(deepcopy(state)) is not True:
                raise RecoveryRequired(
                    'JSON cần phục hồi: kiểm history/snapshot hoặc Full có chủ đích; '
                    'không tự nhận main hiện tại.'
                )
            self._guard()
            atomic_json(self.path, state)
        return deepcopy(state)

    def reinitialize(self, confirm_stopped=False):
        """Explicit operator action: archive evidence, rebuild Silver/Gold with Full."""
        self._guard()
        if not confirm_stopped:
            raise StateError('Xác minh mọi writer đã dừng trước khi khởi tạo lại state.')
        if self.directory.is_symlink():
            raise StateError('Không di chuyển thư mục state là symlink.')
        archive = None
        if self.directory.exists():
            archive = self.directory.with_name(
                self.directory.name + '.archived-' + uuid.uuid4().hex
            )
            self.directory.rename(archive)
        shared_directory(self.directory)
        return str(archive) if archive else None

    def find_run(self, layer, run_id):
        uuid.UUID(run_id)
        matches = [r for r in self.records() if r['layer'] == layer and r['run_id'] == run_id]
        if len(matches) > 1:
            raise StateError('Tìm thấy nhiều bản ghi trùng (layer, run_id) trong history.')
        return deepcopy(matches[0]) if matches else None

    def get_run(self, run_id, layer=None):
        uuid.UUID(run_id)
        matches = [
            r for r in self.records()
            if r['run_id'] == run_id and (layer is None or r['layer'] == layer)
        ]
        if len(matches) != 1:
            raise StateError('Không tìm thấy duy nhất một run trong history.')
        return deepcopy(matches[0])

    def _commit(self, state, record):
        self._guard()
        state = deepcopy(state)
        state['revision'] += 1
        record = deepcopy(record)
        record['revision'] = state['revision']
        record['state_after'] = state
        validate_state(state)
        path = self.history / record['history_file']
        atomic_json(path, record)
        if self.path.exists():
            previous = validate_state(self._read(self.path))
            atomic_json(self.backup, previous)
        atomic_json(self.path, state)
        return record

    def start(
        self,
        layer,
        inputs,
        previous_snapshots,
        mode,
        run_id=None,
        units=None,
        no_changes=False,
        unit_no_changes=None,
        retry_of=None,
    ):
        if layer not in LAYERS or mode not in ('FULL', 'INCREMENTAL'):
            raise StateError('Layer/mode ngoài phạm vi.')
        self._guard()
        state = self.load()
        rid = str(uuid.UUID(run_id)) if run_id is not None else str(uuid.uuid4())
        # Same run_id already recorded for this layer?
        existing = self.find_run(layer, rid)
        if existing is not None:
            raise StateError('Run ID đã tồn tại trong history cho tầng ' + layer + '.')
        if any(state[l]['active_run'] is not None for l in LAYERS):
            raise StateError('Còn lượt chưa giải quyết; xử lý lượt cũ trước lượt mới.')
        unit_flags = unit_no_changes or {}
        units_map = {}
        for unit in (units or ()):
            units_map[unit] = {
                'written': False,
                'audited': False,
                'published': False,
                'no_changes': bool(no_changes or unit_flags.get(unit, False)),
                'candidate_snapshot': None,
                'candidate_snapshots': {},
                'checks': None,
            }
        wap_key = 'tables' if layer == 'silver' else 'tiers'
        record = {
            'run_id': rid,
            'layer': layer,
            'mode': mode,
            'status': 'RUNNING',
            'no_changes': bool(no_changes),
            'started_at': now(),
            'finished_at': None,
            'inputs': deepcopy(inputs),
            'previous_snapshots': deepcopy(previous_snapshots),
            'snapshots': {},
            'checks': {},
            'error': None,
            'retry_of': retry_of,
            'wap': {
                'version': 2,
                'branch': wap_branch(layer, rid),
                'phase': 'WRITE',
                wap_key: units_map,
            },
            'history_file': (
                datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
                + '_'
                + layer
                + '_'
                + rid[:8]
                + '.json'
            ),
        }
        state[layer]['active_run'] = {'run_id': rid, 'status': 'RUNNING', 'phase': 'WRITE'}
        return self._commit(state, record)

    def _active_record(self, state, layer, run_id):
        active = state[layer]['active_run']
        if active is None or active['run_id'] != run_id:
            raise StateError('Run không sở hữu active_run hiện tại của tầng ' + layer + '.')
        return self.get_run(run_id, layer=layer)

    def _unit_bucket(self, record):
        key = 'tables' if record['layer'] == 'silver' else 'tiers'
        return record['wap'][key]

    def mark_written(
        self,
        layer,
        run_id,
        unit,
        candidate_snapshot=None,
        candidate_snapshots=None,
        no_changes=False,
    ):
        """Record write completion for a table/tier and invalidate audit of itself & children."""
        self._guard()
        state = self.load()
        record = self._active_record(state, layer, run_id)
        if record['wap']['phase'] == 'PUBLISH':
            raise StateError('Run đã vào pha PUBLISH; không được ghi lại.')
        bucket = self._unit_bucket(record)
        if unit not in bucket:
            raise StateError('Không rõ bảng/hạng: ' + unit)
        entry = bucket[unit]
        entry['written'] = True
        entry['audited'] = False
        entry['checks'] = None
        entry['no_changes'] = bool(no_changes)
        if candidate_snapshot is not None:
            entry['candidate_snapshot'] = candidate_snapshot
        if candidate_snapshots is not None:
            entry['candidate_snapshots'] = deepcopy(candidate_snapshots)
        # Invalidate audit of downstream dependents so FK/mart audits always re-run.
        children_map = SILVER_CHILDREN if layer == 'silver' else GOLD_TIER_CHILDREN
        for child in children_map.get(unit, ()):
            if child in bucket:
                bucket[child]['audited'] = False
                bucket[child]['checks'] = None
        record['status'] = 'RUNNING'
        record['error'] = None
        record['wap']['phase'] = 'WRITE'
        state[layer]['active_run'] = {'run_id': run_id, 'status': 'RUNNING', 'phase': 'WRITE'}
        return self._commit(state, record)

    def mark_audited(self, layer, run_id, unit, checks=None, no_changes=False):
        """Record audit completion for a table/tier; upgrade phase to AUDITED once all pass."""
        self._guard()
        state = self.load()
        record = self._active_record(state, layer, run_id)
        if record['wap']['phase'] == 'PUBLISH':
            raise StateError('Run đã vào pha PUBLISH.')
        bucket = self._unit_bucket(record)
        if unit not in bucket:
            raise StateError('Không rõ bảng/hạng: ' + unit)
        entry = bucket[unit]
        if not entry['written'] and not entry['no_changes'] and not no_changes:
            raise StateError('Phải hoàn thành write trước khi audit: ' + unit)
        entry['audited'] = True
        entry['checks'] = deepcopy(checks) if checks is not None else {}
        if no_changes:
            entry['no_changes'] = True
        all_audited = all(v['audited'] for v in bucket.values())
        phase = 'AUDITED' if all_audited else 'WRITE'
        record['wap']['phase'] = phase
        record['status'] = 'RUNNING'
        record['error'] = None
        state[layer]['active_run'] = {'run_id': run_id, 'status': 'RUNNING', 'phase': phase}
        return self._commit(state, record)

    def mark_publish_started(self, layer, run_id):
        """Lock run into PUBLISH phase once all tables/tiers are audited."""
        self._guard()
        state = self.load()
        record = self._active_record(state, layer, run_id)
        bucket = self._unit_bucket(record)
        if not record.get('no_changes') and not all(v['audited'] for v in bucket.values()):
            pending = [k for k, v in bucket.items() if not v['audited']]
            raise StateError('Chưa audit đủ trước khi publish: ' + ', '.join(pending))
        if record['wap']['phase'] == 'PUBLISH':
            return record
        record['wap']['phase'] = 'PUBLISH'
        record['status'] = 'RUNNING'
        record['error'] = None
        state[layer]['active_run'] = {'run_id': run_id, 'status': 'RUNNING', 'phase': 'PUBLISH'}
        return self._commit(state, record)

    def mark_published(self, layer, run_id, unit, no_changes=False):
        """Record publish completion for a single table/tier."""
        self._guard()
        state = self.load()
        record = self._active_record(state, layer, run_id)
        bucket = self._unit_bucket(record)
        if unit not in bucket:
            raise StateError('Không rõ bảng/hạng: ' + unit)
        if not record.get('no_changes') and not all(v['audited'] for v in bucket.values()):
            raise StateError('Chưa audit đủ tất cả bảng/hạng trước khi publish.')
        bucket[unit]['published'] = True
        if no_changes:
            bucket[unit]['no_changes'] = True
        record['wap']['phase'] = 'PUBLISH'
        record['status'] = 'RUNNING'
        record['error'] = None
        state[layer]['active_run'] = {'run_id': run_id, 'status': 'RUNNING', 'phase': 'PUBLISH'}
        return self._commit(state, record)

    def record_failure(self, layer, run_id, error):
        """Record a step error on the active run without losing WAP step progress."""
        self._guard()
        state = self.load()
        record = self._active_record(state, layer, run_id)
        record['status'] = 'FAILED'
        record['finished_at'] = now()
        record['error'] = deepcopy(error)
        state[layer]['active_run'] = {
            'run_id': run_id,
            'status': 'FAILED',
            'phase': record['wap']['phase'],
        }
        state[layer]['recent_runs'] = (
            [run_id] + [x for x in state[layer]['recent_runs'] if x != run_id]
        )[:20]
        return self._commit(state, record)

    def finish(self, record, proof=None, no_changes=False, checkpoint_inputs=None):
        """Finalize a run (called only by commit) and advance checkpoint if data changed.

        no_changes + checkpoint_inputs: dữ liệu không đổi nhưng đã tiêu thụ batch đầu vào mới
        (vd Bronze có batch nhưng không dòng nào đổi) -> chỉ dời `inputs` của checkpoint,
        giữ nguyên run_id/snapshots/checks để tầng sau nhận ra là không có gì mới.
        """
        self._guard()
        state = self.load()
        layer, rid = record['layer'], record['run_id']
        record = self._active_record(state, layer, rid)
        record['status'] = 'SUCCEEDED'
        record['finished_at'] = now()
        record['error'] = None
        record['wap']['phase'] = 'SUCCEEDED'
        if no_changes and checkpoint_inputs is not None and state[layer]['checkpoint']:
            state[layer]['checkpoint']['inputs'] = deepcopy(checkpoint_inputs)
        if not no_changes:
            if not isinstance(proof, dict) or 'snapshots' not in proof or 'checks' not in proof:
                raise StateError('Thiếu snapshot/checks đầu ra khi commit.')
            record.update(deepcopy(proof))
            state[layer]['checkpoint'] = {
                'run_id': rid,
                'mode': record['mode'],
                'inputs': record['inputs'],
                'snapshots': record['snapshots'],
                'checks': compact_checks(record['checks']),
                'finished_at': record['finished_at'],
            }
        state[layer]['active_run'] = None
        state[layer]['recent_runs'] = (
            [rid] + [x for x in state[layer]['recent_runs'] if x != rid]
        )[:20]
        return self._commit(state, record)

    def assert_can_abandon(self, layer, run_id):
        """Validate pre-publish abandon eligibility before mutating quarantine or state."""
        if layer not in LAYERS:
            raise StateError('Layer ngoài phạm vi.')
        state = self.load()
        record = self._active_record(state, layer, run_id)
        phase = record.get('wap', {}).get('phase')
        if phase not in ('WRITE', 'AUDITED'):
            raise StateError('Chỉ abandon được run chưa bắt đầu publish (phase=' + str(phase) + ').')
        return record

    def abandon(self, layer, run_id):
        """Close a failed/interrupted pre-publish Silver or Gold run; keep last checkpoint."""
        if layer not in LAYERS:
            raise StateError('Layer ngoài phạm vi.')
        self._guard()
        state = self.load()
        record = self._active_record(state, layer, run_id)
        phase = record.get('wap', {}).get('phase')
        if phase not in ('WRITE', 'AUDITED'):
            raise StateError('Chỉ abandon được run chưa bắt đầu publish (phase=' + str(phase) + ').')
        record['status'] = 'ABANDONED'
        record['finished_at'] = now()
        state[layer]['active_run'] = None
        state[layer]['recent_runs'] = (
            [run_id] + [r for r in state[layer]['recent_runs'] if r != run_id]
        )[:20]
        return self._commit(state, record)
