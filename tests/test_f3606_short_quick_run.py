"""F3606 - F3608: the quick run waits only for scans that touch its books, reads the journal faster and leaves the e-books of the stock to the full run."""
import json, os, time
import pytest
import abs_ratings as A, ebook_meta as E
from test_f924_main_fields import AU, EB, lib  # noqa: F401
from test_f1105_new_ebook_complete import task  # noqa: F401
from test_f900_new_books import w  # noqa: F401
from test_f3603_more_books import q, books  # noqa: F401


class Ses:
    """the tasks of Audiobookshelf; every look takes the first answer of the list"""
    def __init__(s, *answers): s.a, s.n = list(answers), 0
    def get(s, url, **k): s.n += 1; t = s.a.pop(0) if len(s.a) > 1 else s.a[0]; return type('R', (), {'json': lambda _: {'tasks': t}})()


SCAN = lambda lib_=None, **k: {'id': 't', 'action': 'library-scan', 'isFinished': False, **({'data': {'libraryId': lib_}} if lib_ else {}), **k}


@pytest.fixture
def scans(monkeypatch):
    slept = []; monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'lists_forget951', lambda: None); monkeypatch.setattr(A, '_SCAN_GATE', {'t': 0.0})
    monkeypatch.setattr(A, 'time', type('T', (), {'sleep': staticmethod(lambda s: slept.append(s)), 'monotonic': staticmethod(lambda: 1000.0 + sum(slept)), 'time': staticmethod(time.time)})())
    def go(*answers): slept.clear(); s = Ses(*answers); monkeypatch.setattr(A, 'abs_session', s); return s, slept
    return go


@pytest.mark.parametrize('scan, libs, waits', [(SCAN('E'), ['A'], False), (SCAN('A'), ['A', 'B'], True), (SCAN('E'), None, True), (SCAN(), ['A'], True), (SCAN('A', data=None), ['A'], True),
                                               (SCAN('E', action='watcher-scan'), ['A'], True)])   # the watcher: one task for the files of all libraries, named after the first
def test_only_a_scan_of_a_library_the_step_writes_to_is_waited_for(scans, scan, libs, waits):
    s, slept = scans([scan], []); A.wait_for_abs_scan('x', libs=libs); assert bool(slept) is waits


def test_the_gate_of_one_library_says_nothing_about_the_others(scans):
    s, slept = scans([SCAN('E')]); A.scan_gate(['A']); A.scan_gate(['A']); assert s.n == 1 and not slept        # looked at once in 30 s
    s.a = [[SCAN('E')], []]; A.scan_gate(); assert len(slept) == 1                                                # a step for all libraries looks itself, and waits
    n = s.n; A.scan_gate(['A']); assert s.n == n                                                                 # who looked at all has looked at this one


def test_the_form_of_a_description_is_the_same():
    block = '─── Ratings & Infos ───<br>Audible (5):<br>🏆 🌕🌕🌕🌕🌕 4.8 / 5 - Rating<br>───────────────'
    for v in (None, '', 'A text.', 'Ratings of the king', f'{block}<br><br>A text.', f'A text.<br>{block}', 'Bewertungen', '─── Bewertungen & Infos ───<br>Audible (5):<br>🏆 4.8 / 5 - Rating<br>───────────────<br>Ein Text.'):
        assert A._undo_sig('description', v) == A.normalize_desc(A.RE_RATING_BLOCK.sub('', str(v or '')))
    assert A._undo_sig('description', f'{block}<br>A text.') == A._undo_sig('description', 'A text.') != A._undo_sig('description', 'B')


# ---- F3608
@pytest.fixture
def passes(monkeypatch, tmp_path):
    for k, v in {'QUICK_RUN': True, 'ONLY_ITEMS': ['A_1'], 'FOLLOW_UP_TASKS': True, 'DRY_RUN': False, 'SERIES_ONLY': False, 'SCRIPT_DIR': str(tmp_path)}.items(): monkeypatch.setattr(A, k, v)
    monkeypatch.setattr(E, 'program1291', lambda: 'now')
    def put(hours=5, fp='now'): (tmp_path / E.PASSES1291).write_text(json.dumps({'fp': fp, 't': time.time() - hours * 3600}))
    put(); return put


def test_short_only_while_the_full_run_does_its_part(passes, monkeypatch, tmp_path):
    assert A.short3608(); passes(27); assert not A.short3608(); passes(5, 'older program'); assert not A.short3608(); (tmp_path / E.PASSES1291).write_text('{}'); assert not A.short3608()
    os.remove(tmp_path / E.PASSES1291); assert not A.short3608(); passes()
    for k, v in {'QUICK_RUN': False, 'ONLY_ITEMS': [], 'FOLLOW_UP_TASKS': False, 'DRY_RUN': True, 'SERIES_ONLY': True}.items():
        with monkeypatch.context() as m: m.setattr(A, k, v); assert not A.short3608()
    monkeypatch.setenv('QUICK_SHORT', 'off'); assert not A.short3608()


@pytest.mark.parametrize('short', [True, False])
def test_what_main_gives_to_the_ebook_task(q, monkeypatch, short):  # noqa: F811
    got = []; monkeypatch.setattr(A, 'short3608', lambda: short)
    for k, v in {'EBOOK_LIBRARY_IDS': ['E'], 'SERIES_MERGE': True}.items(): monkeypatch.setattr(A, k, v)
    monkeypatch.setattr(A.YO, 'ENABLED', True); monkeypatch.setattr(E, 'origin_task851', lambda *a: got.append('years')); monkeypatch.setattr(E, 'moved_now3540', lambda *a: 0); monkeypatch.setattr(A, 'scan_memory3564', lambda: 0)
    import abs_series; monkeypatch.setattr(abs_series, 'run', lambda ctx: got.append('series e' if ctx.get('ebooks') else 'series a') or {})
    monkeypatch.setattr(E, 'run_task', lambda *a, **k: got.append((k.get('new_only'), k.get('audio'))) or {})
    q.run(['1'], {'1': ['2']})
    assert got == (['series a', (True, {'A_1', 'A_2'})] if short else ['series a', 'series e', (None, None), 'years'])   # with the book that came while the run worked


def test_without_a_new_ebook_the_closing_steps_run_for_the_new_audiobook_and_its_ebook(task, monkeypatch):  # noqa: F811
    a = task.add(AU, 'a', 'The Mad God', ['Tom Elliot'], folder='Tom Elliot/The Mad God {X}'); e = task.add(EB, 'e', 'The Mad God', ['Tom Elliot'], folder='Tom Elliot/The Mad God')
    task.add(AU, 'b', 'Another Book', ['Tom Elliot']); task.add(EB, 'f', 'Another Book', ['Tom Elliot']); task.known('e', 'f'); seen = []
    monkeypatch.setattr(E, 'series_spelling788', lambda *x: seen.append(set(A.ONLY1105)))
    go = lambda **k: E.run_task(A, [EB], task.sf, max_books=50, refresh_days=90, new_only=True, closing=lambda: seen.append('closing'), **k)
    go(audio={a}); assert seen == ['closing', {a, e}] and A.ONLY1105 is None
    b = f'{AU}_b'; task.its.pop('f', None); seen.clear(); go(audio={b}); assert seen == [{b}]                            # an audiobook without an e-book: nothing for that task
    seen.clear(); go(); assert seen == []                                                                                # a quick run for e-books: as before
    n = task.add(EB, 'n', 'A New One', ['Tom Elliot']); go(audio={a}); assert seen == ['closing', {a, e, n}]


def test_the_ebook_of_a_new_audiobook_is_due_when_a_full_run_would_take_it(task, monkeypatch):  # noqa: F811
    a = task.add(AU, 'a', 'The Mad God', ['Tom Elliot'], folder='Tom Elliot/The Mad God {X}')
    for i, t in (('e', 'The Mad God'), ('f', 'Another Book')): task.add(EB, i, t, ['Tom Elliot'], folder=f'Tom Elliot/{t}')
    task.known('e', 'f'); st = A.rw_json(task.sf, track=False); [(st[i].update(t=1), task.its[i].update(updatedAt=0)) for i in 'ef']; A.rw_json(task.sf, st); done = []; monkeypatch.setattr(E, 'twin_step', lambda lid, it, *x, **k: done.append(it['id']))
    E.run_task(A, [EB], task.sf, max_books=50, refresh_days=90, new_only=True, audio={a}); assert 'e' in done and 'f' not in done   # both are old enough, one is its e-book


# ---- what is no stock (main 2027-01-01): each of these books gets its steps in the short run, the stock beside it does not
@pytest.fixture
def short(task, monkeypatch):  # noqa: F811
    """task.short() -> the e-books whose own steps ran; the audiobook 'a' is new and has no e-book; 's' and 'x' are stock"""
    a = task.add(AU, 'a', 'A Listened One', ['Ann Other']); [task.add(EB, i, t, ['Tom Elliot'], folder=f'Tom Elliot/{t}') for i, t in (('s', 'Stock Book'), ('x', 'That Book'))]; task.known('s', 'x')
    done = []; monkeypatch.setattr(E, 'twin_step', lambda lid, it, *y, **k: done.append(it['id']))
    def go(**k): done.clear(); E.run_task(A, [EB], task.sf, max_books=50, refresh_days=90, new_only=True, audio={a}, **k); return sorted(done)
    task.short = go; task.state = lambda: json.load(open(task.sf)); return task


def test_a_new_ebook_without_an_audiobook(short):
    assert short.short() == []; n = short.add(EB, 'n', 'Only Read', ['Tom Elliot']); seen = []
    assert short.short(closing=lambda: seen.append(set(A.ONLY1105))) == ['n'] and seen == [{f'{AU}_a', n}] and short.short() == []


def test_a_moved_ebook(short, monkeypatch):
    """Its kept values are written back before anything else (snapshot803), and one that could not be settled there is looked at in this run: Audiobookshelf has written it since."""
    back = []; monkeypatch.setattr(E, 'snapshot803', lambda lid, its, state, dry, st, restore=True, part=False: back.append(sorted(i['id'] for i in its)) if restore else None)
    short.its['x']['updatedAt'] += 60000; seen = []; monkeypatch.setattr(E, 'series_spelling788', lambda *y: seen.append(set(A.ONLY1105)))
    assert short.short() == ['x'] and back == [['s', 'x']] and seen == [{f'{AU}_a', f'{EB}_x'}]   # and the steps behind the books write to it


def test_a_replaced_ebook(short, monkeypatch):
    import ebook_replaced
    monkeypatch.setattr(ebook_replaced.Replaced, 'begin', lambda self: [(EB, short.its['x'])]); monkeypatch.setattr(ebook_replaced.Replaced, 'end', lambda *y: None)
    assert short.short() == ['x']


def test_an_ebook_whose_first_run_was_stopped(short, monkeypatch):
    n = short.add(EB, 'n', 'Only Read', ['Tom Elliot'])
    with monkeypatch.context() as m:
        m.setattr(E, 'series_spelling788', lambda *y: (_ for _ in ()).throw(KeyboardInterrupt()))   # the book itself is done and noted, the steps behind it are not
        with pytest.raises(KeyboardInterrupt): short.short()
    assert short.state()['n']['t'] and short.state()['n']['nw']; seen = []
    assert short.short(closing=lambda: seen.append(set(A.ONLY1105))) == ['n'] and seen == [{f'{AU}_a', n}] and 'nw' not in short.state()['n'] and short.short() == []


def test_the_audiobooks_of_a_run_that_was_stopped(monkeypatch, tmp_path):
    for k, v in {'SCRIPT_DIR': str(tmp_path), 'LIBRARY_IDS': ['A'], 'DRY_RUN': False}.items(): monkeypatch.setattr(A, k, v)
    assert A.left3608(['A_1', 'E_9']) == {'A_1'} and A.left3608(['A_2']) == {'A_1', 'A_2'}   # the second run has its own and the one left
    assert A.left3608() == set() == A.left3608([])


@pytest.mark.parametrize('fails', [True, False])
def test_main_keeps_them_until_the_ebook_task_is_through(q, monkeypatch, fails):  # noqa: F811
    monkeypatch.setattr(A, 'short3608', lambda: True); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['E']); monkeypatch.setattr(E, 'moved_now3540', lambda *a: 0); monkeypatch.setattr(A, 'scan_memory3564', lambda: 0)
    monkeypatch.setattr(E, 'run_task', lambda *a, **k: 1 / 0 if fails else {}); q.run(['1'], {'1': ['2']}); assert A.left3608([]) == ({'A_1', 'A_2'} if fails else set())
