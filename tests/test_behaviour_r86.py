"""Review round 86: F549 an UNDECIDED entry of the series task's review list (merge_review.json: 'other' wrong series, 'outliers' genre,
uncertain series merge, author spelling variant) blocks EMBED_NEW_BOOKS (not final; merge_decisions.json = decided) - in the script
(embed_why_not) and in the web UI quick mode; F550 no embed when the due series task failed or stopped early (listing failed).
Offline (fakes). Run: python -m pytest tests/test_behaviour_r86.py"""
import copy, json, os, sys, tempfile, time
from datetime import datetime, timezone, timedelta
cfg = tempfile.mkdtemp(prefix='r86_')
os.environ['CONFIG_DIR'] = cfg
os.environ.update(DATA_DIR=cfg, ABS_URL='http://127.0.0.1:1', API_TOKEN='x', DRY_RUN='false')
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
json.dump({'must_change_password': False}, open(os.path.join(cfg, 'settings.json'), 'w'))
import embed_new as EN  # noqa: E402
import abs_ratings as A  # noqa: E402
import abs_series  # noqa: E402
from webui import core  # noqa: E402

LIB, IID = 'lib', 'i1'
KEY = f'{LIB}_{IID}'
OTHER = {'id': f'other|{LIB}|{IID}|Age of Madness', 'kind': 'other', 'lib': LIB, 'key': KEY, 'item': IID, 'title': 'Book', 'series': 'Age of Madness'}
OUTLIER = {'id': f'outlier|{LIB}|{IID}|youngadult', 'kind': 'outlier', 'lib': LIB, 'key': KEY, 'item': IID, 'series': 'Saga', 'field': 'genres', 'value': 'Young Adult'}
SERIES = {'id': f'series|{LIB}|Great Saga->Saga', 'kind': 'series', 'lib': LIB, 'series': 'Great Saga', 'other': 'Saga', 'reason': 'uncertain: ...'}
AUTHOR = {'id': 'author||J. Smith->John Smith', 'kind': 'author', 'lib': '', 'series': 'J. Smith', 'other': 'John Smith'}


class R:
    def __init__(self, js, code=200): self._js, self.status_code = js, code
    def json(self): return self._js


def listing_item(series='Saga #3', authors='Jane Doe'):
    """the library listing's (minified) item: joined names"""
    return {'id': IID, 'addedAt': int((time.time() - 3600) * 1000), 'path': '/x',
            'media': {'size': 1000, 'duration': 3600.0, 'metadata': {'title': 'Book', 'asin': 'B000000001', 'seriesName': series, 'authorName': authors}}}


def expanded_item(series=('Saga',), authors=('Jane Doe',)):
    """the expanded item (/api/items/<id>?expanded=1) the script reads at the end of the run: lists"""
    return {'id': IID, 'addedAt': int((time.time() - 3600) * 1000), 'path': '/x',
            'media': {'size': 1000, 'duration': 3600.0, 'metadata': {'title': 'Book', 'asin': 'B000000001',
                                                                     'series': [{'name': n, 'sequence': '3'} for n in series],
                                                                     'authors': [{'name': n} for n in authors]}}}


def state(review=None, decisions=None):
    for f in ('embedded.json', 'cache/embed_tries.json', 'changes.jsonl', 'review_decisions.json', 'pending_items.json',
              'merge_review.json', 'merge_decisions.json', 'overrides.json', 'cache/chapter_files.json'):
        try: os.remove(os.path.join(cfg, f))
        except OSError: pass
    json.dump([], open(os.path.join(cfg, 'review_queue.json'), 'w'))
    if review is not None: json.dump(review, open(os.path.join(cfg, 'merge_review.json'), 'w'))
    if decisions is not None: json.dump(decisions, open(os.path.join(cfg, 'merge_decisions.json'), 'w'))


def poll(monkeypatch, it=None):
    """web UI quick mode: does it start the embed run for the checked new book?"""
    started = []
    monkeypatch.setattr(core.RUNNER, 'running', lambda: False)
    monkeypatch.setattr(core.RUNNER, 'start', lambda kind, **kw: (started.append((kind, kw.get('only_items'))), ('id', None))[1])
    monkeypatch.setattr(core.EN, 'listening1795', lambda *a, **k: set())  # F1851: nobody listens
    monkeypatch.setattr(core, 'full_items3612', lambda s, ids: {i: {'id': i} for i in ids}); monkeypatch.setattr(core.EN, 'place_why_not3612', lambda *a, **k: None)  # F3612
    monkeypatch.setattr(core, 'abs_get', lambda s, path, timeout=10: R({'tasks': [], 'queuedTaskData': {}} if path == '/api/tasks' else {'results': [it or listing_item()]}))
    monkeypatch.setattr(EN, 'LOCK_FILE', os.path.join(cfg, 'lock'))
    monkeypatch.setitem(core._quick, 'embed', {})
    json.dump({KEY: 'x'}, open(os.path.join(cfg, 'rating_history.json'), 'w'))  # checked already
    core._quick['t'] = 0
    core.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': LIB, 'DRY_RUN': False, 'EMBED_NEW_BOOKS': True, 'MATCH_CHAPTERS': False})
    return started


def script_why(monkeypatch, it=None):
    """abs_ratings side (end of a quick run): embed_why_not reads the same files"""
    monkeypatch.setattr(A, 'SCRIPT_DIR', cfg)
    monkeypatch.setattr(A, 'REVIEW_FILE', os.path.join(cfg, 'review_queue.json'))
    monkeypatch.setattr(A, 'CHANGES_FILE', os.path.join(cfg, 'changes.jsonl'))
    monkeypatch.setattr(A, 'OVERRIDES_FILE', os.path.join(cfg, 'overrides.json'))
    monkeypatch.setattr(A, 'OVERRIDES', {})
    return A.embed_why_not(KEY, it or expanded_item())


def rv(*entries):
    out = {'series': [], 'authors': [], 'other': [], 'outliers': [], 'languages': []}
    for x in entries: out[{'other': 'other', 'outlier': 'outliers', 'series': 'series', 'author': 'authors'}[x['kind']]].append(x)
    return out


# ---------------------------------------------------------------- F549
def test_no_entry_embeds(monkeypatch):
    state(rv())
    assert poll(monkeypatch) == [('full', [KEY])]
    assert script_why(monkeypatch) is None


def test_open_book_entry_blocks(monkeypatch):
    for entry, label in ((OTHER, 'other'),):
        state(rv(entry))
        assert poll(monkeypatch) == [], f'quick mode started the embed although the book has an open {label} entry'
        assert script_why(monkeypatch) == (f'open series-task review entry ({label})', False)
    state(rv(OUTLIER))  # F551 (round 87): a genre outlier no longer blocks
    assert poll(monkeypatch) == [('full', [KEY])]


def test_decided_book_entry_no_longer_blocks(monkeypatch):
    for entry in (OTHER, OUTLIER):
        state(rv(entry), {entry['id']: {'action': 'keep', 'ts': '2026-12-06T10:00:00'}})
        assert poll(monkeypatch) == [('full', [KEY])]
        assert script_why(monkeypatch) is None


def test_other_book_entry_does_not_block(monkeypatch):
    state(rv(dict(OTHER, key=f'{LIB}_zz', id=f'other|{LIB}|zz|Age of Madness')))
    assert poll(monkeypatch) == [('full', [KEY])]


def test_series_merge_of_the_books_series_blocks(monkeypatch):
    state(rv(SERIES))  # the book carries 'Saga' (the target): 'merge as Great Saga' would rename it
    assert poll(monkeypatch) == []
    assert script_why(monkeypatch) == ('open series-task review entry (series merge)', False)
    assert script_why(monkeypatch, expanded_item(series=('Great Saga',)))[0] == 'open series-task review entry (series merge)'
    state(rv(dict(SERIES, lib='otherlib', id='series|otherlib|Great Saga->Saga')))  # another library: no block
    assert poll(monkeypatch) == [('full', [KEY])]
    assert script_why(monkeypatch) is None


def test_series_name_part_does_not_match(monkeypatch):
    state(rv(dict(SERIES, series='Saga Two', other='Sag', id=f'series|{LIB}|Saga Two->Sag')))
    assert poll(monkeypatch, listing_item(series='Saga #3, Great Saga Two #1')) == [('full', [KEY])]
    assert EN.merge_blocks(rv(SERIES), KEY, listing_item(series='Other, Great Saga #1')) == ['series merge']


def test_author_variant_blocks_both_spellings(monkeypatch):
    state(rv(AUTHOR))
    assert poll(monkeypatch, listing_item(authors='J. Smith, Jane Doe')) == []
    assert script_why(monkeypatch, expanded_item(authors=('John Smith',))) == ('open series-task review entry (author spelling)', False)
    state(rv(AUTHOR), {AUTHOR['id']: {'action': 'merge', 'ts': '2026-12-06T10:00:00'}})
    assert poll(monkeypatch, listing_item(authors='J. Smith')) == [('full', [KEY])]


def test_merge_blocks_robust():
    assert EN.merge_blocks(None, KEY) == [] and EN.merge_blocks([], KEY) == []
    assert EN.merge_blocks({'series': 'junk', 'other': [None, 3], 'generated': '2026-12-06'}, KEY, None, 'junk') == []


# ---------------------------------------------------------------- F550
def test_series_task_flags_early_return(monkeypatch):
    ctx = {'session': None, 'abs_url': 'x', 'library_ids': [LIB], 'dry_run': False, 'merge': True, 'report': False}
    def fake_collect(c): c['_load_failed'] = LIB; return []
    monkeypatch.setattr(abs_series, 'collect_records', fake_collect)
    assert abs_series.run(ctx).get('skipped') is True


def _main_env(monkeypatch):
    d = tempfile.mkdtemp(prefix='r86m_')
    for n, f in (('SCRIPT_DIR', None), ('ITEM_PATHS_FILE', 'item_paths.json'), ('META_FP_FILE', 'fp.json'), ('REVIEW_FILE', 'review.json'),
                 ('PENDING_MANUAL_FILE', 'pending_manual.json'), ('HISTORY_FILE', 'history.json'), ('FAILED_FILE', 'failed.json'),
                 ('RECHECK_FILE', 'recheck.json'), ('NEW_PENDING_FILE', 'new_pending.json'), ('CHANGES_FILE', 'changes.jsonl')):
        if hasattr(A, n) or n == 'PENDING_MANUAL_FILE': monkeypatch.setattr(A, n, os.path.join(d, f) if f else d, raising=False)
    for n, v in (('DRY_RUN', False), ('REFRESH_DAYS', 100), ('LIBRARY_IDS', [LIB]), ('HARDCOVER_ENABLED', False), ('USE_AUDIBLE_API', False),
                 ('WORKERS', 1), ('OUR_WRITTEN', set()), ('SOURCE_DOWN', {}), ('SERIES_ONLY', True), ('SERIES_MERGE', True),
                 ('LIBRARY_REPORT', False), ('MISSING_SERIES', False), ('ABS_BACKUP', False), ('ONLY_ITEMS', []), ('ABS_URL', 'http://fake'),
                 ('API_TOKEN', 'x'), ('REPORT_DIR', d)):
        monkeypatch.setattr(A, n, v)
    for n in ('PENDING_MANUAL', 'MANUAL_QUEUED', 'BOOK_DONE'): monkeypatch.setattr(A, n, set(), raising=False)

    class S:
        def get(self, url, **kw):
            if url.endswith('/items') and '/libraries/' in url: return R({'results': [], 'total': 0})
            return R({'results': []})
        def post(self, *a, **kw): return R({})
        def patch(self, *a, **kw): return R({})
    monkeypatch.setattr(A, 'abs_session', S())
    for n in ('wait_for_abs_scan', 'scan_gate', 'write_env_file', 'log_run_summary', 'write_debug_bundle', 'save_reports', 'export_review'):
        monkeypatch.setattr(A, n, lambda *a, **kw: None, raising=False)
    calls = []
    monkeypatch.setattr(A, 'embed_new_books', lambda: calls.append(1))
    return calls


def _main_with(monkeypatch, outcome):
    calls = _main_env(monkeypatch)
    def fake_run(c):
        if outcome == 'raises': raise RuntimeError('boom')
        return {'merges': 0, 'skipped': True} if outcome == 'skipped' else {'merges': 0}
    monkeypatch.setattr(abs_series, 'run', fake_run)
    A.main()
    return bool(calls)


def test_embed_after_a_finished_series_task(monkeypatch):
    assert _main_with(monkeypatch, 'ok') is True


def test_no_embed_after_a_skipped_series_task(monkeypatch):
    assert _main_with(monkeypatch, 'skipped') is False, 'embed ran although the series task stopped early (listing failed)'


def test_no_embed_after_a_failed_series_task(monkeypatch):
    assert _main_with(monkeypatch, 'raises') is False, 'embed ran although the series task failed'


def test_embed_runs_when_series_task_not_due(monkeypatch):
    calls = _main_env(monkeypatch)
    monkeypatch.setattr(A, 'SERIES_MERGE', False)
    monkeypatch.setattr(abs_series, 'run', lambda c: (_ for _ in ()).throw(AssertionError('not due')))
    A.main()
    assert calls == [1]
