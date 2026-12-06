"""Round 59 (review 2026-12-06): F519 a book queued as a manual update / revert that the book step did NOT process in this run (Audible
canary failed, rate-limit / network abort, batch full) but that the library task wrote keeps its manual status: no history stamp, no
fingerprint refresh, and pending_manual.json makes it a manual update in the next run. Fake data, no network."""
import copy, os, sys, tempfile
from datetime import datetime, timezone, timedelta
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp(prefix='r59_'))
os.environ.setdefault('LIBRARY_IDS', 'lib1')
import abs_ratings as A  # noqa: E402
import pytest  # noqa: E402

LIB = 'lib1'
KEY = f'{LIB}_x'


def item(title='Book', updated=None, iid='x'):
    updated = updated or datetime.now(timezone.utc) - timedelta(hours=1)
    return {'id': iid, 'path': f'/data/a/Author/{iid}', 'updatedAt': int(updated.timestamp() * 1000), 'media': {
        'metadata': {'title': title, 'authorName': 'Author', 'asin': 'B000000001'}, 'tags': [], 'duration': 3600, 'coverPath': '/c.jpg'}}


class R:
    def __init__(self, js, code=200): self._js, self.status_code = js, code
    def json(self): return self._js


class S:
    def __init__(self, items, item_code=200): self.items, self.item_code, self.calls = items, item_code, []
    def get(self, url, **kw):
        self.calls.append(url)
        if url.endswith('/items') and '/libraries/' in url: return R({'results': copy.deepcopy(self.items), 'total': len(self.items)})
        if '/api/items/' in url: return R({}, self.item_code)
        return R({'results': []})
    def post(self, *a, **kw): return R({})
    def patch(self, *a, **kw): return R({})


@pytest.fixture
def env(monkeypatch):
    d = tempfile.mkdtemp(prefix='r59_')
    for n, f in (('SCRIPT_DIR', None), ('ITEM_PATHS_FILE', 'item_paths.json'), ('META_FP_FILE', 'fp.json'), ('REVIEW_FILE', 'review.json'),
                 ('PENDING_MANUAL_FILE', 'pending_manual.json'), ('HISTORY_FILE', 'history.json'), ('FAILED_FILE', 'failed.json'),
                 ('RECHECK_FILE', 'recheck.json'), ('NEW_PENDING_FILE', 'new_pending.json'), ('CHANGES_FILE', 'changes.jsonl')):
        if hasattr(A, n) or n == 'PENDING_MANUAL_FILE': monkeypatch.setattr(A, n, os.path.join(d, f) if f else d, raising=False)
    monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'REFRESH_DAYS', 100)
    monkeypatch.setattr(A, 'LIBRARY_IDS', [LIB])
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', False)
    monkeypatch.setattr(A, 'USE_AUDIBLE_API', False)
    monkeypatch.setattr(A, 'WORKERS', 1)
    for n in ('PENDING_MANUAL', 'MANUAL_QUEUED', 'BOOK_DONE'):
        monkeypatch.setattr(A, n, set(), raising=False)
    monkeypatch.setattr(A, 'OUR_WRITTEN', set())
    monkeypatch.setattr(A, 'SOURCE_DOWN', {})
    A._OWN_TS.pop(KEY, None)
    return d


def _queue(monkeypatch, items, history, fp_store=None):
    if fp_store is not None: A.rw_json(A.META_FP_FILE, fp_store)
    monkeypatch.setattr(A, 'abs_session', S(items))
    return A.build_queue(LIB, history, {})


def test_f519_old_code_lost_the_manual_update(env, monkeypatch):
    """Run 1 queued an edited book as manual update, Audible was down (book step skipped), the library task wrote the book (history
    stamped to 'now', fingerprint refreshed, journal time newer than the edit). Run 2 must still queue it as a manual update."""
    it = item(updated=datetime.now(timezone.utc) - timedelta(minutes=30))
    A.rw_json(A.PENDING_MANUAL_FILE, [KEY])
    A.PENDING_MANUAL.update(A.rw_json(A.PENDING_MANUAL_FILE) or [])
    A._OWN_TS[KEY] = datetime.now(timezone.utc).isoformat(timespec='seconds')  # the library task's journal time masks the edit
    hist = {KEY: datetime.now(timezone.utc).isoformat(timespec='seconds')}
    q = _queue(monkeypatch, [it], hist, {KEY: A.meta_fingerprint(it)})
    assert [x for x in q if x.get('_manual_trigger')], 'pending manual update not queued as manual update'
    assert KEY in A.MANUAL_QUEUED


def test_f519_audible_down_keeps_it_pending_and_unstamped(env, monkeypatch):
    old = item(title='Old', updated=datetime.now(timezone.utc) - timedelta(days=5))
    new = item(title='Edited by the user')
    hist = {KEY: (datetime.now(timezone.utc) - timedelta(days=2)).isoformat(timespec='seconds')}
    q = _queue(monkeypatch, [new], hist, {KEY: A.meta_fingerprint(old)})
    assert q and q[0].get('_manual_trigger')
    monkeypatch.setattr(A, 'SOURCE_DOWN', {'audible': 'canary failed'})
    A.process_queue(q, hist, {}, {})
    assert KEY not in A.BOOK_DONE
    assert KEY in A.manual_unprocessed()
    A.save_pending_manual()
    assert A.rw_json(A.PENDING_MANUAL_FILE) == [KEY]
    # the library task wrote the book: refresh_own_fingerprints must keep the OLD fingerprint (F187)
    A.OUR_WRITTEN.add(KEY)
    A.refresh_own_fingerprints()
    assert A.rw_json(A.META_FP_FILE)[KEY] == A.meta_fingerprint(old)


def test_f519_dry_run_writes_no_pending_file(env, monkeypatch):
    A.MANUAL_QUEUED.add(KEY)
    monkeypatch.setattr(A, 'DRY_RUN', True)
    A.save_pending_manual()
    assert not os.path.exists(A.PENDING_MANUAL_FILE)


def test_f519_processed_book_leaves_the_pending_file(env, monkeypatch):
    A.PENDING_MANUAL.add(KEY)
    it = dict(item(), _lib=LIB, _manual_trigger=True)
    monkeypatch.setattr(A, 'abs_session', S([it], item_code=404))  # the book step ran to its end (here: book gone in ABS)
    A.process_queue([it], {}, {}, {})
    assert KEY in A.BOOK_DONE and KEY not in A.manual_unprocessed()
    A.save_pending_manual()
    assert A.rw_json(A.PENDING_MANUAL_FILE) == []
    A.OUR_WRITTEN.add(KEY)
    A.refresh_own_fingerprints()
    assert KEY in A.rw_json(A.META_FP_FILE)  # processed: our write is stamped as before


def test_f519_rate_limit_abort_is_not_processed(env, monkeypatch):
    it = dict(item(), _lib=LIB, _manual_trigger=True)
    A.MANUAL_QUEUED.add(KEY)

    class RL(S):
        def get(self, url, **kw):
            if '/api/items/' in url: raise A.RateLimitException('hard', is_hard=True)
            return super().get(url, **kw)
    monkeypatch.setattr(A, 'abs_session', RL([it]))
    monkeypatch.setattr(A, 'stats', dict(A.stats, aborted_ratelimit=False))
    A.process_queue([it], {}, {}, {})
    assert A.stats['aborted_ratelimit'] and KEY not in A.BOOK_DONE and KEY in A.manual_unprocessed()


def test_f519_deleted_book_leaves_pending(env, monkeypatch):
    A.PENDING_MANUAL.update({KEY, f'{LIB}_gone', 'otherlib_y'})
    _queue(monkeypatch, [item()], {KEY: datetime.now(timezone.utc).isoformat(timespec='seconds')})
    assert A.PENDING_MANUAL == {KEY, 'otherlib_y'}


def test_f519_library_task_does_not_stamp_history(env, monkeypatch):
    """main() with SERIES_ONLY: the library task writes a pending manual book and a normal book - only the normal one gets the stamp."""
    import abs_series
    old_ts = (datetime.now(timezone.utc) - timedelta(days=3)).isoformat(timespec='seconds')
    A.rw_json(A.HISTORY_FILE, {KEY: old_ts, f'{LIB}_n': old_ts})
    A.rw_json(A.PENDING_MANUAL_FILE, [KEY])
    for n, v in (('SERIES_ONLY', True), ('SERIES_MERGE', True), ('LIBRARY_REPORT', False), ('MISSING_SERIES', False), ('ABS_BACKUP', False),
                 ('ONLY_ITEMS', []), ('ABS_URL', 'http://fake'), ('API_TOKEN', 'x'), ('REPORT_DIR', env)):
        monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(A, 'abs_session', S([item(), item(iid='n')]))
    monkeypatch.setattr(A, 'abs_update', lambda *a, **kw: True)
    monkeypatch.setattr(A, 'wait_for_abs_scan', lambda *a, **kw: None)
    monkeypatch.setattr(A, 'scan_gate', lambda *a, **kw: None)
    monkeypatch.setattr(A, 'embed_new_books', lambda: None)
    for n in ('write_env_file', 'log_run_summary', 'write_debug_bundle', 'save_reports', 'export_review'):
        monkeypatch.setattr(A, n, lambda *a, **kw: None)

    def fake_run(cfg):
        for k in (KEY, f'{LIB}_n'): cfg['abs_update'](k.split('_', 1)[1], k, 'T', {'genres': ['X']}, {})
        return {'merges': 0}
    monkeypatch.setattr(abs_series, 'run', fake_run)
    A.main()
    h = A.rw_json(A.HISTORY_FILE)
    assert h[f'{LIB}_n'] != old_ts  # our library write is stamped as before
    assert h[KEY] == old_ts, 'pending manual update got the library task history stamp'
    assert A.rw_json(A.PENDING_MANUAL_FILE) == [KEY]  # a series-only run leaves the pending file as it was
