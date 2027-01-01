"""F3010 / F3011 / F3012: 'Scan this book' for e-books and dramas; F3013 / F3014 / F3015: what the rules of pkg300 did not reach."""
import json, os, sys, time
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, ebook_meta as E, graphic_audio as G, year_source as YS
from test_f924_main_fields import AU, EB, lib  # noqa: F401
from test_f1105_new_ebook_complete import task  # noqa: F401
from test_f1330_first_run_order import quick  # noqa: F401
from test_f1970_graphic_audio import GA, soul, w as drama, prod, item  # noqa: F401


# ---------------------------------------------------------------- F3010: one e-book
def test_f3010_only_the_chosen_one_with_the_steps_of_a_due_book(task, monkeypatch):
    for i, t, q in (('old', 'The Fourth Move, Grand Game 4', '4'), ('o2', 'The Fifth Move, Grand Game 5', '5')): task.add(EB, i, t, ['Tom Elliot'], [('Grand Game', q)])
    task.known('old', 'o2'); task.add(EB, 'new', 'The Mad God, Grand Game 2', ['Tom Elliot'], [('Grand Game', '2')]); before = A.rw_json(task.sf, track=False); seen, due = [], []
    monkeypatch.setattr(E, 'twin_step', lambda lid, it, *a, **k: due.append(it['id'])); monkeypatch.setattr(A, 'hc_backlog_used', lambda: True); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); task.out.clear()
    E.run_task(A, [EB], task.sf, max_books=1, refresh_days=90, closing=lambda: seen.append(set(A.ONLY1105)), only=['old'])
    assert due == ['old'] and len(seen) == 1 and {str(k).split('_')[-1] for k, *_ in task.out} == {'old'} and A.ONLY1105 is None, (due, seen, task.out)
    s = A.rw_json(task.sf, track=False); assert 'new' not in s and s['o2']['t'] == before['o2']['t'] and s['old']['t'] >= before['old']['t']


def test_f3010_a_wrong_file_and_a_book_that_is_gone_are_said(task, monkeypatch, caplog):
    task.add(EB, 'old', 'A Fine Day', ['Tom Elliot'], []); task.known('old'); caplog.set_level('INFO')
    monkeypatch.setattr(E, 'file_faults', lambda all_, ts: {f'{EB}_old': {'title': 'A Fine Day', 'reason': 'another book', 'since': ts}})
    E.run_task(A, [EB], task.sf, only=['old', 'gone']); assert 'holds another book' in caplog.text and 'not in Audiobookshelf any more' in caplog.text


# ---------------------------------------------------------------- F3010 / F3011: the run
@pytest.fixture
def main_(monkeypatch):
    x = type('X', (), {})(); x.calls = []
    for n, v in dict(LIBRARY_IDS=['a'], EBOOK_LIBRARY_IDS=['e'], GRAPHIC_AUDIO_LIBRARY_IDS=['g'], MANGA_LIBRARY_IDS=['m'], TASK_FAILED=set(), DRY_RUN=True, keep_own_writes=lambda f: f(), wait_for_abs_scan=lambda *a, **k: None, genres_late1332=lambda: None,
                     save_source_caches=lambda **k: None, new_authors2124=lambda k: x.calls.append(('authors', k))).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(A.YS, 'save', lambda: None)
    monkeypatch.setattr(E, 'run_task', lambda mod, libs, f, *a, **k: x.calls.append(('e', a[0], k['only'])) or {'keys1105': ['e_1']}); monkeypatch.setattr(G, 'run', lambda mod, e, only_new=False, only=None: x.calls.append(('g', only)))
    x.set = lambda *k: monkeypatch.setattr(A, 'ONLY_ITEMS', list(k)); return x


def test_f3010_each_to_its_own_step(main_):
    main_.set('a_1', 'e_1', 'g_2', 'm_3', 'e_1'); assert A.other_items3010() == (['e_1'], ['g_2'])
    A.single_other3010(); assert main_.calls == [('e', 1, ['1']), ('g', {'g_2'}), ('authors', ['e_1'])]
    main_.calls.clear(); main_.set('g_2'); A.single_other3010(); assert main_.calls == [('g', {'g_2'}), ('authors', [])]


@pytest.mark.parametrize('keys, said', [(('e_1', 'g_2'), ''), (('e_1', 'm_3', 'x_4'), '2 book(s)')])
def test_f3010_the_audiobooks_step_says_only_what_nobody_takes(main_, caplog, keys, said):
    main_.set(*keys); assert A.run_libraries({}, {}, {}) is None; assert (said in caplog.text) if said else 'left out' not in caplog.text


@pytest.mark.parametrize('keys, follow', [(['EB_7'], False), (['GA_8', 'EB_7'], False), (['EB_7', 'audio'], False), (['EB_7', 'audio'], True), (['audio'], False)])
def test_f3010_main_calls_it_once_and_nothing_of_the_audiobooks_for_an_e_book_alone(quick, monkeypatch, keys, follow):  # noqa: F811
    from test_behaviour_r86 import LIB
    ks = [f'{LIB}_1' if k == 'audio' else k for k in keys]; monkeypatch.setattr(A, 'ONLY_ITEMS', ks); monkeypatch.setattr(A, 'FOLLOW_UP_TASKS', follow); monkeypatch.setattr(A, 'GRAPHIC_AUDIO_LIBRARY_IDS', ['GA']); monkeypatch.setattr(A, 'QUICK_RUN', False)
    monkeypatch.setattr(A, 'single_other3010', lambda: quick.log.append('single')); monkeypatch.setattr(A, 'graphic_step1970', lambda *a, **k: None); monkeypatch.setattr(E, 'twins_now1092', lambda *a, **k: None); monkeypatch.setattr(E, 'audio_covers853', lambda *a, **k: None); A.main(); L = quick.log
    if 'audio' not in keys: assert L == ['single']; return
    assert L.count('single') == (len(keys) > 1) and L.count('books') == 1 and (len(keys) == 1 or L.index('books') < L.index('single')) and ('embed' not in L or len(keys) == 1 or L.index('single') < L.index('embed'))


def test_f3011_a_drama_that_is_not_due(drama):
    soul(drama); drama.its['b'] = item('b', 'Another Play', 100); k = f'{GA}_a'; drama.run(only={k}); st = drama.state()['books']; assert set(st) == {k}  # the new one waits for its own run
    drama.its['a']['media']['metadata']['title'] = "The Emperor's Soul"; drama.run(only={k}); s2 = drama.state()['books']; assert set(s2) == {k} and s2[k]['t'] >= st[k]['t']


# ---------------------------------------------------------------- F3013 / F3015: text and genre
def test_f3013_asked_before_the_new_way_existed(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E.TO, 'asks', lambda k: False); now = int(time.time() * 1000); it = {'id': '1', 'media': {'metadata': {'title': 'T', 'authorName': 'A B', 'language': 'English', 'description': ''}}}
    s = {'t': now, 'sv': E.SERIES_VERSION732, 'iv': E.ISBN_VERSION755, 'at': now - 3600000}; due = lambda **k: E.text_due829('e', it, {'1': {**s, **k}}, (), now)
    assert due() and not due(atv=E.TEXT_WAYS829) and due(atv=E.TEXT_WAYS829, at=now - 61 * 86400000)


TEXT = '<p>A fox and a tree steal a ship and run from everybody in the galaxy, and nobody knows why they did it, least of all the two.</p><p>Behind them come three fleets, a collector of old engines and a judge who wants his hat back. The tree has a plan. The fox has a better one, and it needs a very large bell.</p>'


@pytest.mark.parametrize('src, end, part, ok', [('Audible', '', None, True), ('Audible', '<p>Adapted from the novel and produced with a full cast.</p>', None, True), ("the owner's other libraries", '', None, False), ('Audible', '', 1, False)])
def test_f3015_text_and_genres_of_the_drama_of_this_very_book(monkeypatch, tmp_path, src, end, part, ok):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'GRAPHIC_AUDIO_LIBRARY_IDS', ['g']); E._DRAMA3015.update(st=None)
    A.rw_json(str(tmp_path / 'graphic_audio1970.json'), {'books': {'g_1': {'kind': 'ga', 'work': {'id': 'x', 'ids': ['x']}, 'hit': {'part': part}, 'src': {'genres': src, 'description': src}, 'w': {'genres': 'fantasy, science fiction', 'description': TEXT + end}}, 'g_2': {'kind': 'none', 'work': {'id': 'y'}}}})
    try:
        t = E.drama_text3015('x', 'English'); assert bool(t) == ok and 'Adapted' not in t and (not ok or 'steal a ship' in t)
        assert E.drama_genres3015('x') == ([] if src.startswith('the owner') else ['fantasy', 'science fiction']) and not E.drama_text3015('y', 'English') and not E.drama_genres3015('z')
    finally: E._DRAMA3015.update(st=None)


# ---------------------------------------------------------------- F3014 / F3016 / F3017: the year
def test_f3014_few_ratings_only():
    assert YS.few3014('') and YS.few3014(None) and YS.few3014('2 ratings') and not YS.few3014('a foreign-language edition') and not YS.few3014("edition / franchise label 'A Star Saga'")


def test_f3014_old_years_ask_nobody(monkeypatch):
    monkeypatch.setattr(E, 'A', A); asked = []; monkeypatch.setattr(A, 'hc_fill_year', lambda hc, *a: asked.append(1) or hc['year']); f = lambda y, *e, **k: E.hc_year767({'year': y, 'edition_years': list(e), **k}, {'title': 'T', 'language': 'English', 'genres': []})
    assert f(1983, 1983, 1983) is None and not asked and f(2004, 2004) is None and f(2010, 2010) == '2010' and len(asked) == 2 and f(2001, 2001, 2012, 2012) is None


@pytest.fixture
def year(monkeypatch):
    """x.go(changes) = own_first3016 for an e-book of 2011"""
    x = type('X', (), {})(); monkeypatch.setattr(E, 'A', A); x.hc = {'id': 5, 'y': 2001, 'ey': [2001]}; x.eds = [{'isbn_13': '9780000000002'}]; x.page = set(); x.dramas = []
    monkeypatch.setattr(A, 'hc_facts', lambda k: x.hc); monkeypatch.setattr(E, 'answer_get855', lambda k: {'editions': x.eds}); monkeypatch.setattr(E, 'page_years3016', lambda k: x.page); monkeypatch.setattr(E, 'drama_of3015', lambda i: x.dramas)
    x.go = lambda cur='2011', isbn='9780000000002', **e: (E.own_first3016('e_1', {'isbn': isbn}, cur, {'wd': [], 'ol': None, **e}) or (None,))[0]; return x


def test_f3016_the_edition_we_have(year):
    assert year.go() == 2001 and year.go(cur='2005') is None and year.go(isbn='9780000000019') is None and year.go(cur='') is None
    assert year.go(wd=[{'y': [2001]}]) is None and year.go(wd=None) is None and year.go(ol={'y': 2003}) is None
    year.page = {2005}; assert year.go() is None
    year.page = set(); year.hc = {'id': 5, 'y': 2001, 'ey': [2001, 2011]}; assert year.go() is None
    year.hc = {}; assert year.go() is None


def test_f3017_not_younger_than_its_drama(year):
    year.hc = {}; year.dramas = [{'years': {'audio': {'y': '2009', 'proof': 'the file'}}}]; assert year.go() is None  # the page does not say so
    year.page = {2009, 2011}; assert year.go() == 2009 and year.go(cur='2008') is None and year.go(cur='2009') is None
    year.page = {2007, 2009}; assert year.go() is None
    year.page = {2009}; year.dramas[0]['years']['audio']['proof'] = ''; assert year.go() is None


def test_f3011_the_other_volumes_wait_for_the_next_normal_run(drama):
    import test_f2830_rows_and_dramas as T
    T.three(drama, (T.AU,) * 3); drama.pages.update({k: v.replace('Genre: Fantasy', 'Genre: Comics') for k, v in list(drama.pages.items())})
    for p, g in zip(drama.prods, (('Fantasy',), ('Literature & Fiction', 'Literary Fiction'), ('Fantasy',))): p['category_ladders'] = T.lad(*g)
    drama.map.append(('v4.html', 'Hill Row 4: Book Dogwood')); drama.pages['v4.html'] = drama.pages['v1.html'].replace('Book Ash', 'Book Dogwood').replace('9781685085401', '9781685085409')
    drama.prods.append(prod('B4', 'Book Dogwood [Dramatized Adaptation]', 400, (T.AU,), narrators=('Bea Row',), series=[{'title': 'Hill Row', 'sequence': '4'}])); drama.prods[-1]['category_ladders'] = T.lad('Fantasy')
    drama.run(); drama.run(); drama.wrote.clear(); drama.its['v4'] = item('v4', 'Book Dogwood', 400, (T.AU,), path=f'{T.AU}/Hill Row/04 - Book Dogwood (Dramatized Adaptation)', series=[('Hill Row', '4')])
    drama.run(only={f'{GA}_v4'}); assert {i for i, _ in drama.wrote} == {'v4'}, drama.wrote
    drama.wrote.clear(); drama.run(); assert {i for i, _ in drama.wrote} - {'v4'}, 'the others follow in the normal run'


# ---------------------------------------------------------------- F3018: 'Ignore'
@pytest.mark.parametrize('only', [['old'], None])
def test_f3018_an_ignored_e_book_gets_no_write(task, monkeypatch, only):
    for i, t, q in (('old', 'The Fourth Move, Grand Game 4', '4'), ('o2', 'The Fifth Move, Grand Game 5', '5')): task.add(EB, i, t, ['Tom Elliot'], [('Grand Game', q)])
    if only: task.known('old', 'o2')
    monkeypatch.setattr(A, 'OVERRIDES', {f'{EB}_old': {'ignore': True}}); task.out.clear(); go = lambda: E.run_task(A, [EB], task.sf, max_books=9, refresh_days=90, closing=lambda: None, only=only)
    before = (A.rw_json(task.sf, track=False) or {}).get('old'); go(); ids = {str(k).split('_')[-1] for k, *_ in task.out}; assert 'old' not in ids and (only or 'o2' in ids), task.out
    assert ((A.rw_json(task.sf, track=False) or {}).get('old') or {}).get('t') == (before or {}).get('t')
    monkeypatch.setattr(A, 'OVERRIDES', {}); go(); assert 'old' in {str(k).split('_')[-1] for k, *_ in task.out}, 'taken off: due at once'


@pytest.mark.parametrize('source, key, goes', [('main_fields924', 'EB_1', False), ('ebook_twin725', 'EB_1', False), ('applied:r1', 'EB_1', True), ('review', 'EB_1', True), ('main_fields924', 'EB_2', True), ('main_fields924', 'AUD_1', True)])
def test_f3018_every_way_to_write_asks(monkeypatch, source, key, goes):
    calls = []; monkeypatch.setattr(A, 'LIBRARY_IDS', ['AUD']); monkeypatch.setattr(A, 'OVERRIDES', {'EB_1': {'ignore': True}, 'AUD_1': {'ignore': True}}); monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A, 'COVERS_SET', set())
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: calls.append(a)); monkeypatch.setattr(A, 'brake922', lambda *a: False); monkeypatch.setattr(E, 'A', A); m = {'title': 'A Fine Day', 'publisher': 'Old House', 'authors': [{'name': 'Ann Bell'}, {'name': 'Tom Elliot'}]}
    ways = [lambda: A.abs_update('1', key, 'A Fine Day', {'publisher': 'New House'}, m, source), lambda: A.abs_update('1', key, 'A Fine Day', {}, m, source, tags=['x'], old_tags=[]), lambda: A.abs_author_order('1', key, 'A Fine Day', ['Ann Bell', 'Tom Elliot'], ['Tom Elliot', 'Ann Bell'], source),
            lambda: A.abs_set_cover('1', key, 'A Fine Day', 'http://x/y.jpg', source), lambda: E.set_cover_bytes750('1', key, 'A Fine Day', b'x', source, False)]
    got = []
    for w in ways: calls.clear(); w(); got.append(bool(calls))
    assert got == [goes] * 5, got
    if key == 'EB_1': calls.clear(); assert E.cover_off1121('1', key, 'A Fine Day', b'x') is None and A.cover_to_metadata('1', key, 'A Fine Day', '/data/x/cover.jpg') is False and not calls


def test_f3018_no_other_place_writes_to_one_book():
    """A new way to write must ask left_out3018, too: the known places, counted. Raise a number only after having looked."""
    import re
    src = lambda f: open(os.path.join(os.path.dirname(os.path.abspath(A.__file__)), f), encoding='utf-8').read()
    n = lambda f: len(re.findall(r"abs_session\.(?:patch|post|delete)\(f\"\{(?:A\.)?ABS_URL\}/api/items/\{[^}]+\}/(?:media|cover)", src(f))); assert (n('abs_ratings.py'), n('ebook_meta.py'), n('audio_year.py')) == (13, 2, 1)


def test_f3018_refused_is_not_written(task, monkeypatch, caplog):
    """No 'old -> new' in the log for what was not written, and no step behind the due list brings the book back in."""
    monkeypatch.setattr(A, 'OVERRIDES', {f'{EB}_old': {'ignore': True}}); assert A.abs_update('old', f'{EB}_old', 'T', {'title': 'U'}, {'title': 'T'}, 'x') is False and A.abs_update('old', f'{EB}_old', 'T', {}, {'title': 'T'}, 'x') is True
    for i, t, q in (('old', 'The Fourth Move, Grand Game 4', '4'), ('o2', 'The Fifth Move', '5')): task.add(EB, i, t, ['Tom Elliot'], [('Grand Game', q)])
    task.known('old', 'o2'); t0 = A.rw_json(task.sf, track=False)['old']['t']; seen = []; monkeypatch.setattr(E, 'twin_step', lambda lid, it, *a, **k: seen.append(it['id'])); monkeypatch.setattr(E, 'author_due990', lambda all_, *a: [x for x in all_ if x[1]['id'] == 'old'])
    monkeypatch.setattr(A, 'abs_update', lambda iid, key, *a, _u=A.abs_update, **k: False if A.left_out3018(key) else _u(iid, key, *a, **k)); caplog.set_level('INFO')
    for _ in range(2): E.run_task(A, [EB], task.sf, max_books=9, refresh_days=90, closing=lambda: None)
    assert 'old' not in seen and "Grand Game 4' ->" not in caplog.text and A.rw_json(task.sf, track=False)['old']['t'] == t0



def test_f3018_no_step_notes_that_it_has_asked_for_an_ignored_book(task, monkeypatch):
    task.add(EB, 'old', 'A Fine Day', ['Tom Elliot'], []); task.known('old'); got = {}; monkeypatch.setattr(A, 'OVERRIDES', {f'{EB}_old': {'ignore': True}})
    for n, at in (('author_due990', 2), ('again1115', 2), ('series_due1102', 2), ('own_authors826', 4)): monkeypatch.setattr(E, n, lambda *a, _n=n, _at=at, **k: got.update({_n: set(a[_at])}) or [])
    E.run_task(A, [EB], task.sf, max_books=9, refresh_days=90, closing=lambda: None); assert {n: f'{EB}_old' in x for n, x in got.items()} == dict.fromkeys(('author_due990', 'again1115', 'series_due1102', 'own_authors826'), True)
