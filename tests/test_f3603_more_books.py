"""F3603 - F3605: a quick run takes the books that arrive while it works (main() itself, in waves); what it leaves to the full run."""
import json, os, signal, time
import pytest
from test_f900_new_books import A, E, NB, T0, item, w  # noqa: F401
import cover_text as CT, more_books as MB
from webui import core as C


class Resp:
    status_code, text = 200, ''
    def __init__(s, j): s.j = j
    def json(s): return s.j


@pytest.fixture
def q(w, monkeypatch):
    """q.run(first books, waves={book being worked on: [books that arrive then]}) -> the log of the run: one line per book, then the first step over the library with its list."""
    class X: shelf, log, stop, age, clock = {}, [], None, 300, [0.0]
    class S:
        def get(self, url, **kw):
            X.log.append('listing') if url.endswith('/A/items') else None
            return Resp({'results': [dict(i) for i in X.shelf.values()] if '/A/items' in url else [], 'total': 0})
    for k, v in {'abs_session': S(), 'ABS_URL': 'http://abs', 'API_TOKEN': 'x', 'GR_BACKGROUND': False, 'ABS_BACKUP': False, 'REWRITE_RATING_SYMBOLS': False, 'REMOVE_RATINGS': [], 'EBOOK_LIBRARY_IDS': [], 'SERIES_MERGE': False, 'LIBRARY_REPORT': False,
                 'FILL_COVERS': False, 'UPDATE_COVERS': False, 'MISSING_SERIES': True, 'USE_AUDIBLE_API': True, 'AUTHOR_META': False, 'EMBED_NEW_BOOKS': False, 'MANGA_LIBRARY_IDS': [], 'OUR_WRITTEN': set(), 'RESULTS': {}, 'SOURCE_DOWN': set(),
                 'RUN_ID': 'r1', 'QUICK_RUN': True, 'FOLLOW_UP_TASKS': True}.items(): monkeypatch.setattr(A, k, v)
    monkeypatch.setattr(A.YO, 'ENABLED', False)
    for f in ('setup_logging', 'log_run_header', 'log_run_summary', 'write_env_file', 'write_debug_bundle', 'source_canaries', 'backfill_release_dates', 'export_review', 'save_reports', 'save_source_caches', 'wait_for_abs_scan', 'load_series_names',
              'refresh_own_fingerprints'): monkeypatch.setattr(A, f, lambda *a, **k: None)
    for f in dir(A):
        v = getattr(A, f)
        if f.endswith('_FILE') and isinstance(v, str) and not v.startswith(str(w.tmp)): monkeypatch.setattr(A, f, str(w.tmp / os.path.basename(v)))
    monkeypatch.setattr(A, 'REPORT_DIR', str(w.tmp)); monkeypatch.setattr(A, 'group_confirm', lambda *a, **k: X.log.append(('library', list(A.ONLY_ITEMS))))
    monkeypatch.setattr(A, 'missing_in_series_task', lambda: X.log.append('missing'))
    def queue(batch, history, failed, recheck):
        for it in batch:
            k = f"{it['_lib']}_{it['id']}"; X.log.append(k); X.seen[k] = (A.NARR_SPELL and {a: dict(b) if isinstance(b, dict) else b for a, b in A.NARR_SPELL.items()}, dict(A.KEY_ASIN), {a: list(b) for a, b in A.SERIES_BOOKS.items()}, dict(A.SERIES_AUTHOR_N))
            X.clock[0] += X.secs
            for n in X.waves.get(it['id'], ()): X.shelf[n] = item(n, time.time() + X.clock[0] - X.age)
            if X.stop == it['id']: raise KeyboardInterrupt
            A.record_attempt(k, history, failed, recheck, complete=it['id'] not in X.strike)
    monkeypatch.setattr(A, 'process_queue', queue)
    class Clock:  # only for more_books: its minutes
        monotonic = staticmethod(lambda: X.clock[0]); time = staticmethod(lambda: time.time() + X.clock[0]); sleep = staticmethod(lambda s: (X.log.append(f'wait {s:.0f}'), X.clock.__setitem__(0, X.clock[0] + s)))
    def run(first, waves=None, stop=None, secs=1, strike=(), **flags):
        X.log, X.seen, X.waves, X.stop, X.secs, X.strike = [], {}, waves or {}, stop, secs, strike
        for i in first: X.shelf.setdefault(i, item(i, time.time()))
        monkeypatch.setattr(A, 'ONLY_ITEMS', [f'A_{i}' for i in first]); monkeypatch.setattr(A, 'LISTING_FAILED', set())
        for k, v in flags.items(): monkeypatch.setattr(A, k, v)
        A.main(); return [x for x in X.log if x != 'listing']
    real = A.run_libraries; monkeypatch.setattr(A, 'time', type('T', (), {'__getattr__': lambda s, n: (lambda: X.clock[0]) if n == 'monotonic' else getattr(time, n)})())
    monkeypatch.setattr(MB, 'time', Clock); X.run = run; X.tmp = w.tmp; X.real = real
    X.history = lambda: json.loads((w.tmp / 'rating_history.json').read_text()); return X


def books(log): return [x for x in log if isinstance(x, str) and x.startswith('A_')]


def test_three_waves_then_the_library_once(q):
    log = q.run(['1', '2'], {'1': ['3'], '3': ['4', '5'], '5': ['6']})
    assert books(log) == ['A_1', 'A_2', 'A_3', 'A_4', 'A_5', 'A_6'] and set(q.history()) == set(books(log))       # none twice, none lost
    lib = [x for x in log if isinstance(x, tuple)]
    assert lib == [('library', ['A_1', 'A_2', 'A_3', 'A_4', 'A_5', 'A_6'])] and log.index(lib[0]) == 6             # the steps after it see all of them, once
    assert json.loads((q.tmp / 'cache' / MB.NOTE).read_text()) == {'run': 'r1', 'keys': ['A_3', 'A_4', 'A_5', 'A_6']}


def test_the_last_wave_sees_what_a_run_of_its_own_sees(q):
    q.run(['1'], {'1': ['2'], '2': ['3']}); waves = q.seen['A_3']
    (q.tmp / 'rating_history.json').write_text(json.dumps({'A_1': 'x', 'A_2': 'x'})); [getattr(A, n).clear() for n in MB.LISTING]
    q.run(['3']); assert waves == q.seen['A_3'] and len(waves[1]) == 3                                            # names, ASINs and series of the listing counted once, not once per wave


def test_every_count_of_the_listing_is_emptied():
    """A new dict in note_listing_item has to be added to MB.LISTING."""
    import inspect, re
    src = inspect.getsource(A.note_listing_item); used = {n for n in re.findall(r'\b([A-Z][A-Z_]+\d*)\b', src) if isinstance(getattr(A, n, None), (dict, set, list))}
    filled = {n for n in used if re.search(rf'\b{n}(?:\[[^=\n]*\] *=|\.(?:setdefault|add|append|update)\()', src)}
    assert filled and filled <= set(MB.LISTING), filled - set(MB.LISTING)


def test_stopped_in_the_second_wave(q, monkeypatch):
    with pytest.raises(KeyboardInterrupt): q.run(['1'], {'1': ['2', '3', '4']}, stop='3')
    assert set(q.history()) == {'A_1', 'A_2'}
    started = []; monkeypatch.setattr(C, 'CONFIG_DIR', str(q.tmp)); monkeypatch.setattr(C, '_quick', {'t': 0, 'tried': {}, 'cover': {}, 'dry_new': set(), 'embed': {}, 'embed_wait': set(), 'again_seen': {}})
    monkeypatch.setattr(C, 'abs_get', lambda s, p, timeout=30: Resp({'results': list(q.shelf.values())})); monkeypatch.setattr(C.RUNNER, 'running', lambda: False)
    monkeypatch.setattr(C.RUNNER, 'start', lambda kind, **k: started.append(k.get('only_items')) or ('run', None)); C.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'A'})
    assert started == [['A_3', 'A_4']]                                                                            # exactly the two that were not done
    assert books(q.run(['3', '4'])) == ['A_3', 'A_4'] and set(q.history()) == {'A_1', 'A_2', 'A_3', 'A_4'}
    C._quick['t'] = 0; del started[:]; C.quick_poll({'QUICK_MODE_MINUTES': 5, 'LIBRARY_IDS': 'A'}); assert started == []


def test_nothing_new_is_the_run_of_before(q, monkeypatch):
    new = q.run(['1']); n = q.log.count('listing'); (q.tmp / 'rating_history.json').write_text('{}'); monkeypatch.setenv('QUICK_COLLECT_MINUTES', '0')
    assert new == q.run(['1']) and n == q.log.count('listing') + 1 and not (q.tmp / 'cache' / MB.NOTE).exists()     # one look more, nothing else


def test_fifteen_minutes(q):
    log = q.run(['1'], {'1': ['2'], '2': ['3'], '3': ['4']}, secs=400)
    assert books(log) == ['A_1', 'A_2', 'A_3'] and 'A_4' not in q.history() and ('library', ['A_1', 'A_2', 'A_3']) in log


def test_known_locked_and_struck_books_are_not_new(q):
    q.shelf['9'] = item('9'); q.shelf['8'] = item('8'); q.shelf['8']['media']['tags'] = ['lock_all']; q.shelf['7'] = item('7')
    (q.tmp / 'rating_history.json').write_text(json.dumps({'A_9': 'x'})); (q.tmp / 'failed_history.json').write_text(json.dumps({'A_7': 1}))
    assert books(q.run(['1'], {'1': ['2']}, strike=('1', '2'))) == ['A_1', 'A_2']                                   # a strike of this run is no new book either


@pytest.mark.parametrize('flags', [{'QUICK_RUN': False}, {'FOLLOW_UP_TASKS': False}, {'DRY_RUN': True}])
def test_only_in_a_quick_run(q, flags): assert books(q.run(['1'], {'1': ['2']}, **flags)) == ['A_1']
def test_not_in_a_full_run(q, monkeypatch):
    monkeypatch.setattr(A, 'build_queue', lambda lib, h, r: [dict(q.shelf['1'], _lib='A')]); q.shelf['1'] = item('1'); q.run([], {'1': ['2']}, FOLLOW_UP_TASKS=False, QUICK_RUN=False); assert books(q.log) == ['A_1'] and 'missing' in q.log
def test_not_while_a_cover_is_tried_again(q, monkeypatch): monkeypatch.setenv('QUICK_COVERS', 'true'); assert books(q.run(['1'], {'1': ['2']})) == ['A_1']
def test_the_audio_rule_is_no_hindrance(q, monkeypatch): monkeypatch.setenv('CHAPTER_CACHE_ONLY', 'true'); assert books(q.run(['1'], {'1': ['2']})) == ['A_1', 'A_2']  # F3612: every quick run has it


def test_a_wave_without_its_listing_is_left_to_the_next_run(q, monkeypatch):
    def names(lib):
        if 'A_2' in A.ONLY_ITEMS: raise OSError('down')
    monkeypatch.setattr(A, 'load_series_names', names); log = q.run(['1'], {'1': ['2']})
    assert books(log) == ['A_1'] and ('library', ['A_1']) in log and 'A_2' not in q.history()


def test_batch_size(q): assert books(q.run(['1'], {'1': ['2', '3', '4']}, MAX_BATCH_SIZE=3)) == ['A_1', 'A_2', 'A_3']


def test_f3604_report_only_in_the_full_run(q):
    assert 'missing' not in q.run(['1']) and len(A.SERIES_BOOKS) == 1                                              # the series are there for the e-book step
    (q.tmp / 'rating_history.json').write_text('{}'); assert 'missing' in q.run(['1'], QUICK_RUN=False)


def test_the_web_ui_counts_the_taken_books(tmp_path):
    (tmp_path / 'cache').mkdir(); put = lambda run, keys: (tmp_path / 'cache' / MB.NOTE).write_text(json.dumps({'run': run, 'keys': keys}))
    run = {'id': 'r', 'kind': 'full', 'trigger': 'quick', 'items': ['A_1'], 'n_items': 1, 'label': 'Quick mode: 1 new book(s)'}
    put('other', ['A_2']); assert MB.taken(str(tmp_path), dict(run)) == run
    put('r', ['A_2', 'A_3']); MB.taken(str(tmp_path), run); MB.taken(str(tmp_path), run); assert run['n_items'] == 3 and run['items'] == ['A_1', 'A_2', 'A_3'] and run['label'] == 'Quick mode: 3 new book(s)'
    put('r', ['A_2', 'A_3', 'A_4']); assert MB.taken(str(tmp_path), run)['n_items'] == 4 and run['label'] == 'Quick mode: 4 new book(s)'
    (tmp_path / 'cache' / MB.NOTE).write_text('{broken'); assert MB.taken(str(tmp_path), run)['n_items'] == 4 and MB.taken(str(tmp_path), None) is None


def test_f3605_covers_of_the_stock_wait_for_the_full_run(monkeypatch):
    it = lambda i, at=1: {'id': i, 'updatedAt': at, 'media': {'coverPath': '/metadata/c', 'metadata': {'title': i}}}; rows = [('E', it('old')), ('E', it('new')), ('E', it('picture', 2)), ('E', it('unread'))]; asked = []
    for k, v in {'A': A, 'E': E, 'save': lambda dry: None, 'refused_list': lambda: [], 'one': lambda *a: None, 'able': lambda *a: True}.items(): monkeypatch.setattr(CT, k, v)
    monkeypatch.setattr(CT, 'store', lambda: {'i': {'old': ['1|/metadata/c|0|x', 'm'], 'picture': ['1|/metadata/c|0|x', 'm'], 'unread': ['1|/metadata/c|0|x' + CT.UNREAD, 'm']}, 'x': {}}); monkeypatch.setattr(A, 'ONLY_ITEMS', ['A_1'])
    monkeypatch.setattr(E, 'shown_cover857', lambda m: True); monkeypatch.setattr(E, '_abs_cover763', lambda i: asked.append(i) or b'x')
    monkeypatch.setattr(A, 'QUICK_RUN', True); CT.look(rows, {}); assert sorted(asked) == ['new', 'picture', 'unread']
    del asked[:]; monkeypatch.setattr(A, 'QUICK_RUN', False); CT.look(rows, {}); assert sorted(asked) == ['new', 'old', 'picture', 'unread']


def vol(n, series='Ile-Rien'): return dict(item(n, time.time() - 300, title=f'Volume {n}', seriesName=f'{series} #{n}', asin=f'B00000000{n}'), relPath=f'Martha Wells/{series}/0{n} - Volume {n}')


@pytest.mark.parametrize('renamed', [False, True])
def test_a_series_that_comes_volume_by_volume(q, monkeypatch, renamed):
    """What the third volume is told by the two before it: as in three runs (found before the release: the answers kept once per run knew only the first wave)."""
    import first_proofs as FP, first_run as FR
    monkeypatch.setattr(E, 'A', A); out = {}
    def queue(wave):
        def go(batch, history, failed, recheck):
            for it in batch:
                n = it['id']; g, _ = E.audience_others1450('A_9', [('Ile-Rien', '9')], ['Martha Wells'])
                out[n] = (sorted(k for x in g for k in x), sorted(s.key for s in FR.folder_sets(A, 'A', {'id': '9', 'relPath': 'Martha Wells/Ile-Rien/09 - x'})), sorted(FP.library_brands2110('A')))
                if n == '1' and renamed: q.shelf['1']['media']['metadata']['seriesName'] = 'New Name #1'
                if wave and n in '12': q.shelf[str(int(n) + 1)] = vol(str(int(n) + 1))
                A.record_attempt(f'A_{n}', history, failed, recheck, complete=True)
        return go
    def clean(): E._AUD1450.clear(); FP._BRANDS2110.clear(); [getattr(A, x).clear() for x in MB.LISTING]
    clean(); monkeypatch.setattr(A, 'process_queue', queue(True)); q.shelf['1'] = vol('1'); q.run(['1']); waves = dict(out); assert len(waves) == 3 and len(waves['3'][1]) == 2
    (q.tmp / 'rating_history.json').write_text('{}'); q.shelf.clear(); out.clear(); monkeypatch.setattr(A, 'process_queue', queue(False))
    for n in '123': q.shelf[n] = vol(n); clean(); monkeypatch.setattr(A, 'RUN_ID', 'x' + n); q.run([n], QUICK_RUN=False)
    assert waves == out


def test_a_book_listed_a_moment_ago_has_a_minute(q):
    q.age = 20; log = q.run(['1'], {'1': ['2']}); assert [x for x in log if isinstance(x, str)] == ['A_1', 'wait 40', 'A_2'] or [x for x in log if isinstance(x, str)] == ['A_1', 'wait 39', 'A_2']
    q.shelf['5'] = item('5', time.time() + q.clock[0]); q.shelf['6'] = item('6', 0); q.shelf['6'].pop('addedAt')     # the one without a time is taken at once, the young one after its minute
    assert [x for x in q.run(['4']) if isinstance(x, str)][:2] == ['A_4', 'A_6'] and 'A_5' in q.history()


def test_the_wait_ends_with_the_fifteen_minutes(q):
    q.age = 0; log = q.run(['1'], {'1': ['2']}, secs=880); assert 'wait 20' in log and books(log) == ['A_1'] and ('library', ['A_1']) in log


def test_a_stop_in_a_later_wave_keeps_what_the_first_has_written(q):
    real = A.process_queue
    def queue(batch, *a):
        for it in batch: A.RESULTS[f"A_{it['id']}"] = {'run': 'r1'}; A.LAST_WRITTEN[f"A_{it['id']}"] = {'title': {'ours': 'x'}}
        return real(batch, *a)
    A.process_queue = queue
    with pytest.raises(KeyboardInterrupt): q.run(['1'], {'1': ['2']}, stop='2')
    read = lambda p: json.loads((q.tmp / os.path.basename(p)).read_text()); assert set(read(A.RESULTS_FILE)) == {'A_1'} == set(read(A.LAST_WRITTEN_FILE))
