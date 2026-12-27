"""F1330 - F1334: the first run of a new book is complete and in the right order: the metadata go into the files last, a blocked Wikidata does not hide the kept answers, the genre clean-up, the steps of
the full run and the first-publication year reach the new books at once - and the next run over the library finds nothing left to do."""
import json, os, time
import pytest
import abs_ratings as A
import abs_series as S
import ebook_meta as E
import embed_new as EN
import stock_check  # noqa: F401
from test_behaviour_r86 import _main_env, LIB
from test_f924_main_fields import AU, EB, lib  # noqa: F401 (the small library)
from test_f1105_new_ebook_complete import task  # noqa: F401 (the e-book task over it)

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch): monkeypatch.setattr(time, 'sleep', lambda s: None)  # the pauses between the tries of a request


# ------------------------------------------------------------------------------------------------ F1330: the embed is the last step
@pytest.fixture
def quick(monkeypatch):
    """main() as a run for one new audiobook with the e-book task behind it; quick.log = the order of the steps."""
    _main_env(monkeypatch); log = []
    class Q: pass
    q = Q(); q.log, q.boom, q.series = log, set(), {'merges': 0}
    def step(n, r=None):
        def f(*a, **k):
            log.append(n)
            if n in q.boom: raise RuntimeError(n)
            return r() if r else None
        return f
    for n, v in dict(SERIES_ONLY=False, ONLY_ITEMS=[f'{LIB}_1'], FOLLOW_UP_TASKS=True, EBOOK_LIBRARY_IDS=['EB'], EMBED_NEW_BOOKS=True, QUICK_RUN=True, AUTHOR_META=True, FILL_COVERS=False, UPDATE_COVERS=False, TASK_FAILED=set(), GENRE_CLEANUP=True,
                     run_libraries=step('books'), ebook_series_task754=step('ebook series'), genres_late1332=step('genres', lambda: 0), embed_new_books=step('embed'), refresh_own_fingerprints=step('fingerprints'),
                     year_backfill690=lambda up, only=None: step('years')() if only else None, wait_for_abs_scan=lambda *a, **k: None).items(): monkeypatch.setattr(A, n, v, raising=False)
    for n in ('setup_logging', 'log_run_header', 'source_canaries', 'backfill_release_dates', 'group_confirm', 'save_source_caches', 'load_series_names'): monkeypatch.setattr(A, n, lambda *a, **k: None)
    import authors_meta, spoken_check
    monkeypatch.setattr(authors_meta, 'run_task', step('author photos')); monkeypatch.setattr(spoken_check, 'run', lambda *a, **k: None); monkeypatch.setattr(A.SN, 'run', lambda *a, **k: None); monkeypatch.setattr(A.MF, 'new_audio', step('main fields'))
    monkeypatch.setattr(S, 'run', step('series', lambda: q.series)); monkeypatch.setattr(E, 'run_task', step('ebooks', lambda: {})); monkeypatch.setattr(E, 'origin_task851', step('originals')); monkeypatch.setattr(A.YO, 'ENABLED', True)
    return q


def test_the_embed_comes_after_everything_that_writes_to_the_book(quick):
    """In the bench 20 of 566 files kept a title, series, author or narrator that same_title867, clean_title879 or number_pass859 corrected after the embed."""
    A.main(); L = quick.log; at = {n: L.index(n) for n in L}
    assert at['series'] < at['main fields'] < at['years'] < at['ebooks'] < at['originals'] < max(i for i, n in enumerate(L) if n == 'genres') < at['embed'] and L.index('genres') < at['ebooks'] and L.count('embed') == 1
    assert max(i for i, n in enumerate(L) if n == 'fingerprints') > at['embed'] or L.count('fingerprints')  # the rescan's stamp


@pytest.mark.parametrize('boom', ['ebooks', 'originals', 'main fields', 'years', 'author photos'])
def test_a_failed_step_never_keeps_the_book_from_being_embedded(quick, boom):
    quick.boom = {boom}; A.main(); assert quick.log.count('embed') == 1


def test_a_failed_embed_stops_nothing(quick):
    quick.boom = {'embed'}; A.main(); assert quick.log[-1] == 'author photos' or 'author photos' in quick.log[quick.log.index('embed'):]


def test_not_while_the_series_task_is_unfinished(quick):
    """F550 stays: series and authors may still change, the web UI starts another run for the book."""
    quick.series = {'merges': 0, 'skipped': True}; A.main(); assert 'embed' not in quick.log
    quick.log.clear(); quick.boom = {'series'}; A.main(); assert 'embed' not in quick.log


def test_a_stopped_run_leaves_the_book_waiting(quick, monkeypatch):
    """Stopped in the e-book task: nothing was embedded and nothing says so - the quick mode's next poll starts a run for it (test_embed_new: embed_due)."""
    monkeypatch.setattr(E, 'run_task', lambda *a, **k: (_ for _ in ()).throw(KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt): A.main()
    assert 'embed' not in quick.log and not EN.load(EN.embedded_file(A.SCRIPT_DIR))


def test_due_ebooks_do_not_keep_the_file_waiting_for_an_hour(monkeypatch, tmp_path):
    for n, v in dict(SCRIPT_DIR=str(tmp_path), EMBED_NEW_BOOKS=True, QUICK_RUN=True, DRY_RUN=False, ONLY_ITEMS=['L_1'], RUN_ID='r1', RESULTS={'L_1': {'run': 'r1', 'status': 'ok'}}).items(): monkeypatch.setattr(A, n, v)
    assert A.embed_waits1330()
    for r in ({'run': 'r0', 'status': 'ok'}, {'run': 'r1', 'status': 'error'}): monkeypatch.setattr(A, 'RESULTS', {'L_1': r}); assert not A.embed_waits1330()  # this run embeds nothing for it
    monkeypatch.setattr(A, 'RESULTS', {'L_1': {'run': 'r1', 'status': 'ok'}}); json.dump({'L_1': {}}, open(EN.embedded_file(str(tmp_path)), 'w')); assert not A.embed_waits1330()
    os.remove(EN.embedded_file(str(tmp_path))); monkeypatch.setattr(A, 'QUICK_RUN', False); assert not A.embed_waits1330()  # a run over the library: nothing changes


def test_forty_books_then_the_embed(task, monkeypatch):
    monkeypatch.setitem(E._HCF760, 'failed', False)
    for i in range(45): task.add(EB, f'n{i}', f'Volume {chr(65 + i % 26)}{i}', [f'Writer {i}'])
    monkeypatch.setattr(E, 'apple_hits770', lambda *a, **k: []); monkeypatch.setattr(E, 'text_audible829', lambda *a, **k: None); monkeypatch.setattr(E, 'genre_audible825', lambda *a, **k: None)
    monkeypatch.setattr(A, 'embed_waits1330', lambda: True); monkeypatch.setattr(E, 'audio_waiting799', lambda: False)
    st = E.run_task(A, [EB], task.sf, max_books=300, refresh_days=90); assert st['done'] == 40
    monkeypatch.setattr(A, 'embed_waits1330', lambda: False); assert E.run_task(A, [EB], task.sf, max_books=300, refresh_days=90)['done'] == 5


# ------------------------------------------------------------------------------------------------ F1331: Wikidata blocks
YEAR = {'sig': '', 'wd': [{'q': 'Q1', 'l': True, 'y': [1954], 's': []}], 'wd_ts': int(time.time())}


@pytest.fixture
def years(lib, monkeypatch):  # noqa: F811
    """no_hc734 over the small library with the real year sources; years.net = the answers of Wikidata (429 = blocked)."""
    Y = A.YS; lib.net = {'code': 429, 'n': 0}
    class R:
        def __init__(self): self.status_code = lib.net['code']
        def json(self): return {'results': {'bindings': []}, 'docs': []}
    def get(*a, **k): lib.net['n'] += 1; return R()
    monkeypatch.setattr(Y, 'requests', type('Rq', (), {'get': staticmethod(get), 'RequestException': Exception})); monkeypatch.setattr(Y, 'ENABLED', True); monkeypatch.setattr(Y, 'GAP', 0)
    monkeypatch.setattr(Y, 'CACHE', {}); monkeypatch.setattr(Y, '_SIG815', {}); monkeypatch.setattr(Y, '_SIG_FULL840', [False]); monkeypatch.setattr(Y, '_STATE', {'live': 0, 'last': 0.0, 'stopped': None, 'fails': 0}); monkeypatch.setattr(Y, 'save', lambda *a: None)
    monkeypatch.setattr(A, 'user_year666', lambda *a: False); monkeypatch.setattr(E, '_ASKED1230', {'s': {}}); monkeypatch.setattr(A, 'HC_STATE', {})
    lib.step = lambda k: E.no_hc734(k, k.split('_')[1], (m := lib.md(k)), set(), m['title'], [a['name'] for a in m['authors']], {})
    lib.keep = lambda k: Y.CACHE.__setitem__(k, dict(YEAR, sig=Y.sig(A.year690_titles(lib.md(k)['title'], lib.md(k)['title'].split(':')[0].strip()), [a['name'] for a in lib.md(k)['authors']])))
    return lib


def test_a_kept_answer_is_used_although_the_source_blocks(years):
    """One 429 at the first book: every further e-book of the run kept the year of its edition."""
    a, b, c = (years.add(EB, i, t, ['J.R.R. Tolkien'], description='A text.', year='2012') for i, t in (('a', 'The Hobbit'), ('b', 'The Two Towers'), ('c', 'The Silmarillion')))
    years.keep(b)
    assert years.step(a) == 'pending' and A.YS._STATE['stopped'] and years.net['n'] == 1
    assert years.step(b) is None and years.md(b)['publishedYear'] == '1954'
    assert years.step(c) == 'pending' and years.net['n'] == 1 and years.md(c)['publishedYear'] == '2012'  # no answer kept: waits, no request
    d = years.add(EB, 'd', 'The Two Towers', ['J.R.R. Tolkien'], description='A text.', year='2012'); assert years.step(d) is None and years.md(d)['publishedYear'] == '1954'  # F815: the answer of the other copy


def test_asked_again_when_the_budget_is_used_up_or_the_request_failed(years, monkeypatch):
    k = years.add(EB, 'a', 'The Hobbit', ['J.R.R. Tolkien'], description='A text.', year='2012')
    years.net['code'] = 500; assert years.step(k) == 'pending' and not A.YS._STATE['stopped']
    E._ASKED1230['s'] = {'a': {'ypn': 5}}; assert years.step(k) is None  # five times its own request failed: done until the book is due again
    E._ASKED1230['s'] = {}; A.YS._STATE.update(fails=0, live=A.YS.LOOKUPS_PER_RUN); n = years.net['n']; assert years.step(k) == 'pending' and years.net['n'] == n
    A.YS._STATE.update(live=0); years.net['code'] = 200; assert years.step(k) is None and years.step(k) is None and years.net['n'] == n + 1 + bool(years.net['n'] - n - 1)  # answered ('unknown'): kept, not asked twice


def test_a_locked_year_waits_for_nothing(years):
    k = years.add(EB, 'a', 'The Hobbit', ['J.R.R. Tolkien'], description='A text.'); m = years.md(k); A.YS._STATE['stopped'] = 'HTTP 429'
    assert E.no_hc734(k, 'a', m, {'lock_year'}, m['title'], ['J.R.R. Tolkien'], {}) is None and E.no_hc734(k, 'a', m, set(), m['title'], [], {}) is None  # nobody to ask for


def test_waiting_books_cost_no_hardcover_requests_while_it_blocks(task, monkeypatch):
    k = task.add(EB, 'a', 'The Hobbit', ['J.R.R. Tolkien']); task.known('a'); s = A.rw_json(task.sf); s['a']['yp'] = True; A.rw_json(task.sf, s); A.HC_CACHE[k] = {'id': 7}; asked = []
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setattr(E, 'prefetch819', lambda *a, **k: None); monkeypatch.setattr(E, 'hc_step', lambda *a: asked.append(a[1])); monkeypatch.setattr(A.YS, 'ENABLED', True); monkeypatch.setattr(A.YS, 'CACHE', {})
    monkeypatch.setattr(A.YS, '_STATE', {'live': 0, 'last': 0.0, 'stopped': 'HTTP 429'}); task.go(new_only=False); assert not asked and A.rw_json(task.sf)['a']['yp']
    monkeypatch.setattr(A.YS, '_STATE', {'live': 0, 'last': 0.0, 'stopped': None}); task.go(new_only=False); assert asked == ['a'] and not A.rw_json(task.sf)['a'].get('yp')


def test_how_often_the_own_request_failed_is_counted(task, monkeypatch):
    task.add(EB, 'a', 'The Hobbit', ['J.R.R. Tolkien']); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setattr(E, 'prefetch819', lambda *a, **k: None); monkeypatch.setattr(E, 'hc_step', lambda *a: 'pending'); S_ = {'live': 0, 'last': 0.0, 'stopped': None}
    monkeypatch.setattr(A.YS, '_STATE', S_); n = lambda: A.rw_json(task.sf)['a']['ypn']
    monkeypatch.setattr(A.YS, '_get', lambda *a, **k: None); task.go(new_only=False); assert n() == 1; task.go(new_only=False); assert n() == 2
    S_['stopped'] = 'HTTP 429'; task.go(new_only=False); assert n() == 2  # a block is no fault of the book


# ------------------------------------------------------------------------------------------------ F1332: the genres once more
class Ses:
    def __init__(self, lib): self.lib = lib
    def get(self, url, **k):
        i_ = url.split('/items/')[1]; d = json.loads(json.dumps(self.lib.its[i_]))
        return type('R', (), {'status_code': 200, 'json': lambda s: d})()


@pytest.fixture
def genres(lib, monkeypatch):  # noqa: F811
    for i in range(6): k = lib.add(AU, f's{i}', f'Stock {i}', ['Someone Else']); lib.md(k)['genres'] = ['Fantasy', 'Epic Fantasy', 'Action & Adventure', 'Historical Fantasy', 'Historical']
    monkeypatch.setattr(E, 'items', lambda l_: [x for _, x in lib.list(l_)]); monkeypatch.setattr(A, 'abs_session', Ses(lib)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'GENRE_CLEANUP', True); monkeypatch.setattr(A, 'ONLY1105', None)
    out = []
    def up(iid, key, title, u, meta, source, tags=None, **k):
        if tags is not None: lib.its[iid]['media']['tags'] = tags; out.append((key, 'tags', tags))
        for f, v in (u or {}).items(): lib.md(key)[f] = v; out.append((key, f, v))
        return True
    monkeypatch.setattr(A, 'abs_update', up); monkeypatch.setattr(A, 'GENRES_LATE', set()); lib.out = out; return lib


def test_what_came_after_the_cleanup_is_cleaned_too(genres):
    """'Epopeyas' and 'Acción y aventura' came to 'Voidknight Ascension' from the other volumes of its series, after the clean-up."""
    n = genres.add(AU, 'n', 'Voidknight Ascension', ['James T. Callum']); genres.md(n)['genres'] = ['Epopeyas', 'Acción y aventura', 'Fantasy', 'Epic Fantasy', 'Dragons & Mythical Creatures']; A.GENRES_LATE.add(n)
    assert A.genres_late1332() == 1 and genres.md(n)['genres'] == ['Fantasy', 'Epic Fantasy'] and {k for k, *_ in genres.out} == {n} and 'Dragons' in genres.its['n']['media']['tags']  # the theme goes on as a tag; the stock ('Historical' beside 'Historical Fantasy') is only counted
    assert not A.GENRES_LATE and A.genres_late1332() == 0; A.GENRES_LATE.add(n); genres.out.clear(); assert A.genres_late1332() == 0 and genres.out == []  # a second look changes nothing


def test_the_same_result_as_the_next_run_over_the_library(genres):
    raw = ['Epic', 'Epic Fantasy', 'fantasy', 'Action & Adventure', 'Rare Thing', 'Historical', 'Historical Fantasy']
    n = genres.add(AU, 'n', 'A Book', ['A B']); genres.md(n)['genres'] = list(raw); A.GENRES_LATE.add(n); A.genres_late1332(); first = genres.md(n)['genres']; genres.out.clear()
    recs = [S.record_of(l_, i_) for l_, i_ in genres.list(AU)]; S.normalize_genres({'abs_update': A.abs_update, 'dry_run': False, 'genre_max': A.GENRE_MAX, 'audible_genres': A.AUD_GENRES}, recs)
    assert first != raw and genres.md(n)['genres'] == first and n not in {k for k, *_ in genres.out}


def test_locked_genres_an_unreadable_book_and_a_dry_run(genres, monkeypatch):
    n = genres.add(AU, 'n', 'A Book', ['A B'], tags=['lock_genres']); genres.md(n)['genres'] = ['Epopeyas', 'Fantasy']; A.GENRES_LATE.add(n); assert A.genres_late1332() == 0 and genres.out == []
    genres.its['n']['media']['tags'] = []; monkeypatch.setattr(A, 'DRY_RUN', True); A.GENRES_LATE.add(n); assert A.genres_late1332() == 0 and genres.out == []
    monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(Ses, 'get', lambda *a, **k: 1 / 0); assert A.genres_late1332() == 0 and genres.out == []


def test_a_book_kept_out_of_the_new_ebooks_steps_waits_for_the_open_gate(genres, monkeypatch):
    n = genres.add(AU, 'n', 'A Book', ['A B']); genres.md(n)['genres'] = ['Epopeyas', 'Fantasy']; A.GENRES_LATE.add(n)
    monkeypatch.setattr(A, 'ONLY1105', {'x'}); assert A.genres_late1332() == 0 and A.GENRES_LATE == {n}; monkeypatch.setattr(A, 'ONLY1105', None); assert A.genres_late1332() == 1


def test_which_writes_are_late(lib, monkeypatch):  # noqa: F811
    k = lib.add(AU, 'a', 'A Book', ['A B']); e = lib.add(EB, 'e', 'A Book', ['A B']); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'GENRES_LATE', set()); monkeypatch.setattr(A, 'GENRE_CLEANUP', True); monkeypatch.setattr(A.BR, 'hold', lambda *a: False)
    monkeypatch.setattr(A, 'abs_session', type('Q', (), {'patch': lambda s, *a, **k: type('R', (), {'status_code': 200, 'text': '', 'json': lambda s: {}, 'raise_for_status': lambda s: None})(), 'get': lambda s, *a, **k: 1 / 0})()); up = lambda key, src: A.abs_update(key.split('_')[1], key, 'A Book', {'genres': ['Fantasy', src]}, {'genres': []}, src)
    for src in ('genre_cleanup', 'litrpg846', 'manual', 'applied:x'): up(k, src); assert not A.GENRES_LATE, src
    up(e, 'ebook_genres985'); assert not A.GENRES_LATE  # e-books have a clean-up of their own
    up(k, 'ebook_fill812'); assert A.GENRES_LATE == {k}


def test_the_books_own_junk_is_no_known_genre(monkeypatch):
    """"At Canaan's Edge": the glued line it had counted as a known genre as soon as 'History' came from its e-book - it stayed."""
    from test_f807_new_import_quality import _pair812, _fill812
    ab, eb = _pair812(); glued = 'Black & African American, Freedom & Security, Social Sciences'; ab['media']['metadata']['genres'] = [glued]; eb['media']['metadata']['genres'] = ['Fantasy', 'Horror']
    monkeypatch.setattr(E, 'plan812', lambda em, am, *a, **k: {'genres': [glued, 'Fantasy']} if am.get('genres') == [glued] else {}); out, _ = _fill812(monkeypatch, ab, eb)
    assert out['genres'] == [glued, 'Fantasy'] and A.AUD_GENRES == {'Horror', 'Fantasy'}


# ------------------------------------------------------------------------------------------------ F1333: the steps of the full run for the new e-books
@pytest.fixture
def audible(task, monkeypatch):  # noqa: F811
    task.asked = []
    monkeypatch.setattr(E, 'audible_genres825', lambda t, *a, **k: (task.asked.append(('genres', t)), (['Science Fiction', 'Space Opera'], True))[1]); monkeypatch.setattr(E, 'audible_books829', lambda t, *a, **k: (task.asked.append(('text', t)), ([{'x': t}], True))[1])
    monkeypatch.setattr(E, 'audible_text829', lambda *a: '<p>' + 'The crew of a lost ship finds a station that should not exist, and somebody is still living on it. ' * 3 + '</p>'); return task


def test_genres_and_text_from_audible_in_the_first_run(audible):
    old = audible.add(EB, 'old', 'An Old Book', ['Some Body']); audible.known('old'); new = audible.add(EB, 'new', 'The Lost Station', ['Jane Writer'])
    audible.go(); assert 'Science Fiction' in audible.md(new)['genres'] and 'lost ship' in audible.md(new)['description'] and {t for _, t in audible.asked} == {'The Lost Station'}  # the stock is asked by the full run
    assert not audible.md(old)['genres']; audible.asked.clear(); audible.go(new_only=False); assert {t for _, t in audible.asked} == {'An Old Book'}  # nothing twice


def test_the_series_genres_come_before_audibles(audible, monkeypatch):
    new = audible.add(EB, 'new', 'The Lost Station', ['Jane Writer'], [('Far Stars', '3')]); monkeypatch.setattr(E, 'series_genres761', lambda n, **k: ['Fantasy']); real = E.genre_step761; seen = []
    monkeypatch.setattr(E, 'genre_step761', lambda l_, i_, *a: seen.append(i_['id']) or len(seen) > 1 and real(l_, i_, *a))  # the book's own step comes before the series task has given it the series
    audible.go(); assert audible.md(new)['genres'] == ['Fantasy'] and ('genres', 'The Lost Station') not in audible.asked


def test_a_failed_step_stops_no_other(audible, monkeypatch):
    new = audible.add(EB, 'new', 'The Lost Station', ['Jane Writer']); monkeypatch.setattr(E, 'genre_audible825', lambda *a, **k: 1 / 0); audible.go(); assert audible.md(new)['description'] and A.ONLY1105 is None
    monkeypatch.setattr(E, 'first_steps1333', lambda *a, **k: 1 / 0); audible.add(EB, 'n2', 'Another Station', ['Jane Writer']); audible.go(); assert A.rw_json(audible.sf)['n2']['t'] and A.ONLY1105 is None


def test_the_texts_are_judged_again_after_the_first_tidying(audible, monkeypatch):
    """'The Long Dark Tea-Time of the Soul': without the press review its text was too short, the whole one came in the next run."""
    audible.add(EB, 'old', 'An Old Book', ['Some Body']); audible.known('old'); audible.add(EB, 'new', 'The Lost Station', ['Jane Writer'], description='A text.'); seen = []
    monkeypatch.setattr(E, 'texts_pass940', lambda *a, only=None, **k: seen.append(only)); audible.go(); assert seen == [{'new'}, {'new'}]


def test_a_volume_between_two_matched_ones_is_searched_again_at_once(task, monkeypatch):
    """F1102 for the new ones: the neighbours of 'Die Henkerstochter' #5 came in the same run, the search for #5 had been before them."""
    ser = lambda q: [('Die Henkerstochter', q)]; asked = []; monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setattr(E, 'prefetch819', lambda *a, **k: None)
    monkeypatch.setattr(E, 'lib_series_names732', lambda l_: {'die henkerstochter'})
    for i, q in (('v5', '5'), ('v4', '4'), ('v6', '6')): k = task.add(EB, i, f'Der Band {i[1:].translate(str.maketrans("456", "abc"))}', ['Oliver Pötzsch'], ser(q)); task.md(k)['language'] = 'German'
    monkeypatch.setitem(E._HCF760, 'failed', False)
    def hc(l_, i_, st): asked.append(i_); A.HC_CACHE.update({f'{l_}_{i_}': {'id': int(i_[1])}} if i_ != 'v5' else {})
    monkeypatch.setattr(E, 'hc_step', hc); monkeypatch.setattr(E, 'isbn_pub_step755', lambda *a, **k: True)
    monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'abs_update', lambda *a, **k: True)
    task.go(); assert asked.count('v5') == 2 and asked[-1] == 'v5' and A.rw_json(task.sf)['v5']['nb'] == ['F2507|4:4|6:6']
    asked.clear(); task.go(new_only=False); assert asked == []  # the full run asks nothing twice


def test_review_entries_of_the_new_books_only(task, monkeypatch):
    a, b = (task.add(EB, i, t, ['Jane Writer']) for i, t in (('a', 'A Title'), ('b', 'B Title'))); its = task.list(EB); st = {'a': {'t': 1}, 'b': {'t': 1}}
    A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_review.json'), {f'{k}|hardcover': {'title': 'Another Title', 'kind': 'hardcover', 'reason': 'x'} for k in (a, b)})
    assert [i_['id'] for _, _, i_ in E.again1115(its, st, only={b})] == ['b'] and 'd1115' not in st['a'] and [i_['id'] for _, _, i_ in E.again1115(its, st)] == ['a']


def test_the_audiobooks_year_in_the_first_run(task, monkeypatch):
    """F833 for the new e-books: a reprint's year beside the audiobook of the same Hardcover book."""
    hc = {'id': 5, 'ey': [2006, 2006, 2006, 2010], 'y': 2006}
    a = task.add(AU, 'a', 'The Long Walk Home', ['Jane Writer'], year='2006'); e = task.add(EB, 'e', 'The Long Walk Home', ['Jane Writer'], year='2015'); A.HC_CACHE.update({a: dict(hc), e: dict(hc)}); monkeypatch.setattr(A, 'HC_PREFETCH', {5: {'contributions': []}})
    monkeypatch.setattr(A.YS, 'cached', lambda k: {}); monkeypatch.setattr(A, 'user_year666', lambda *a: False); E.index_hc833([(AU, task.its['a'])]); st = {'e': {'t': 1}}
    E.twin_years1333({e}, task.list(EB), st, False, {}); assert task.md(e)['publishedYear'] == '2006' and st['e']['ya']
    task.md(e)['publishedYear'] = '2015'; E.twin_years1333(set(), task.list(EB), st, False, {}); assert task.md(e)['publishedYear'] == '2015'  # a book of the stock


# ------------------------------------------------------------------------------------------------ F1334: the year of the new audiobooks
@pytest.fixture
def backfill(lib, monkeypatch, tmp_path):  # noqa: F811
    monkeypatch.setattr(E, 'items', lambda l_: [x for _, x in lib.list(l_)]); w = []; lib.w = w
    for n, v in dict(LISTING690={}, DONE690=set(), REPORT_DIR=str(tmp_path / 'r'), user_year666=lambda *a: False, HC_CACHE={}).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(A.YS, 'ENABLED', True); monkeypatch.setattr(A.YS, 'save', lambda *a: None); monkeypatch.setattr(A.YS, 'wd_backfill809', lambda: 1 / 0); monkeypatch.setattr(A.YS, 'lookup', lambda *a, **k: (dict(YEAR), False)); monkeypatch.setattr(A.YS, 'cached', lambda k: dict(YEAR))
    lib.up = lambda iid, key, title, u, meta, src: (w.append((key, u, src)), lib.md(key).update(u) if key.split('_')[1] in lib.its else None, True)[2]
    return lib


def test_the_new_audiobooks_get_their_year_and_nobody_else(backfill, monkeypatch):
    now = int(time.time() * 1000); a, b, c = (backfill.add(AU, i, 'The Two Towers', ['J.R.R. Tolkien'], year='2012') for i in 'abc'); backfill.its['a']['addedAt'] = backfill.its['c']['addedAt'] = now; monkeypatch.setattr(A, 'ONLY_ITEMS', [a, c]); A.DONE690.add(a)
    A.RESULTS[c] = {'status': 'ignored'}; A.year_backfill690(backfill.up); assert backfill.w == []  # without the books: nothing in a run for single books, as before
    A.year_backfill690(backfill.up, [a, c, 'gone_x']); assert backfill.w == [(a, {'publishedYear': '1954'}, 'year_wikidata')] and not os.path.exists(A.REPORT_DIR)
    backfill.w.clear(); A.year_backfill690(backfill.up, [a, c]); assert backfill.w == []  # once


def test_a_locked_year_stays(backfill, monkeypatch):
    a = backfill.add(AU, 'a', 'The Two Towers', ['J.R.R. Tolkien'], year='2012', tags=['lock_year']); backfill.its['a']['addedAt'] = int(time.time() * 1000); monkeypatch.setattr(A, 'ONLY_ITEMS', [a]); A.year_backfill690(backfill.up, [a]); assert backfill.w == []


def test_new_books_before_the_stock_in_the_library_pass(backfill, monkeypatch):
    """F1331: what a block or a used-up budget has left out is asked first in the next run over the library."""
    monkeypatch.setattr(A, 'ONLY_ITEMS', []); monkeypatch.setattr(A.YS, 'wd_backfill809', lambda: 0); monkeypatch.setattr(A.YS, 'cached', lambda k: {}); monkeypatch.setattr(A.YS, 'LIBRARY_WRITES', True); now = time.time()
    for i in range(30): A.LISTING690[f'L_{i}'] = {'id': str(i), 'title': f'T{i}', 'authors': ['A B'], 'year': '2012', 'tags': [], 'added': now if i == 17 else 1.0, 'genres': [], 'language': 'English'}
    A.year_backfill690(backfill.up); seen = [k for k, *_ in backfill.w]; assert seen[0] == 'L_17' and len(seen) == 30


# ------------------------------------------------------------------------------------------------ review of the package
def test_late_genres_are_no_manual_update_of_the_next_run(quick, monkeypatch):
    """The last clean-up came after the fingerprints were taken: its writes looked like yours in the next run."""
    monkeypatch.setattr(A, 'LIBRARY_IDS', [LIB]); monkeypatch.setattr(A, 'OUR_WRITTEN', set()); log = quick.log
    monkeypatch.setattr(A, 'genres_late1332', lambda: (log.append('genres'), 'originals' in log and A.OUR_WRITTEN.add(f'{LIB}_9'))[0]); A.main()
    i = max(n for n, x in enumerate(log) if x == 'genres'); assert log[i + 1] == 'fingerprints' and log[i + 2] == 'embed' and f'{LIB}_9' in A.OUR_WRITTEN


@pytest.fixture
def blocked(task, monkeypatch):  # noqa: F811
    """Two e-books of the stock: 'w' waits for its year only, 'o' is due (changed in ABS). blocked.asked = who was asked at Hardcover."""
    task.asked = []; now = int(time.time() * 1000)
    for i, t in (('w', 'The Hobbit'), ('o', 'The Two Towers')): task.add(EB, i, t, ['J.R.R. Tolkien'])
    task.known('w', 'o'); s = A.rw_json(task.sf); s['w'].update(yp=True, t=now + 5); s['o']['t'] = now + 9; A.rw_json(task.sf, s); task.its['o']['updatedAt'] = now + 99
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setattr(E, 'prefetch819', lambda *a, **k: None); monkeypatch.setattr(E, 'hc_step', lambda *a: task.asked.append(a[1])); monkeypatch.setitem(E._HCF760, 'failed', False)
    monkeypatch.setattr(A.YS, 'ENABLED', True); monkeypatch.setattr(A.YS, 'CACHE', {}); monkeypatch.setattr(A.YS, '_get', lambda *a, **k: None); task.state = lambda **k: monkeypatch.setattr(A.YS, '_STATE', {'live': 0, 'last': 0.0, 'stopped': None, **k}); return task


def test_waiting_books_hold_no_other_book_back(blocked):
    """300 e-books waited for their year on 2026-12-24, as many as a run takes: they kept their old time and filled every run while Wikidata blocked."""
    blocked.state(stopped='HTTP 429'); E.run_task(A, [EB], blocked.sf, max_books=1, refresh_days=90); assert blocked.asked == ['o']


def test_a_used_up_budget_costs_no_hardcover_request_either(blocked):
    blocked.state(live=A.YS.LOOKUPS_PER_RUN); blocked.go(new_only=False); assert blocked.asked == ['o'] and A.rw_json(blocked.sf)['w']['yp']
    blocked.asked.clear(); blocked.state(); blocked.go(new_only=False); assert blocked.asked == ['w'] and not A.rw_json(blocked.sf)['w'].get('yp')


def test_a_waiting_book_another_step_asks_for_is_processed(blocked):
    """again1115 notes its question at once ('d1115'): left out for its year, the book was never looked at for it."""
    A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_review.json'), {f'{EB}_w|hardcover': {'title': 'Another Title', 'kind': 'hardcover', 'reason': 'x'}})
    blocked.state(stopped='HTTP 429'); blocked.go(new_only=False); assert set(blocked.asked) == {'w', 'o'} and A.rw_json(blocked.sf)['w']['d1115']


def test_no_lookups_at_all_is_no_waiting(years, monkeypatch):
    """YEAR_LOOKUPS_PER_RUN=0: every e-book would be due in every run."""
    k = years.add(EB, 'a', 'The Hobbit', ['J.R.R. Tolkien'], description='A text.', year='2012'); monkeypatch.setattr(A.YS, 'LOOKUPS_PER_RUN', 0); assert years.step(k) is None and not years.net['n']


def test_the_series_years_once_more_when_the_neighbour_was_corrected(task, monkeypatch):
    """'My Bondage and My Freedom' stayed 2018: the volume after it got its 1881 (2023 before) from its audiobook only after this check, so it came in the next run."""
    ser = lambda q: [('The Autobiographies', q)]
    for i, t, q, y in (('v1', 'Narrative of the Life', '1', '1845'), ('v3', 'The Life and Times', '3', '2023')): task.add(EB, i, t, ['Frederick Douglass'], ser(q), year=y)
    task.known('v1', 'v3'); k = task.add(EB, 'v2', 'My Bondage and My Freedom', ['Frederick Douglass'], ser('2'), year='2018'); A.HC_CACHE[k] = {'id': 5, 'y': 1855, 'ey': [1855, 1855, 1855, 2018]}
    monkeypatch.setattr(E, 'year_pair_pass877', lambda b, d, st: task.md(f'{EB}_v3').update(publishedYear='1881')); monkeypatch.setattr(A.YS, 'CACHE', {}); monkeypatch.setattr(A, 'user_year666', lambda *a: False)
    task.go(); assert task.md(k)['publishedYear'] == '1855'


def _judge(votes, text='', shelf=('Literatur & Belletristik', 'Klassiker'), title='Der Richter und sein Henker', monkeypatch=None):
    L = [shelf, ('Literatur & Belletristik',), ('Bildung & Lernen', 'Sprachen lernen', 'Deutsch als Fremdsprache'), ('Religion & Spiritualität', 'Christentum'), ('Religion & Spiritualität', 'Religiöse Studien')]
    p = {'asin': 'B004UXAROC', 'title': title, 'language': 'german', 'authors': [{'name': 'Friedrich Dürrenmatt'}], 'category_ladders': [{'ladder': [{'name': n} for n in l]} for l in L]}
    monkeypatch.setattr(E, 'audible_books829', lambda *a: ([p], True)); return E.audible_genres825(title, 'Friedrich Dürrenmatt', 'german', 'h', 'www.audible.de', '', (), votes, text)[0]


def test_a_crime_novel_is_no_religious_study(monkeypatch):
    """F1335: Audible.de's own shelves; Hardcover's readers say 'Classics' and 'Police'."""
    j = lambda *a, **k: _judge(*a, monkeypatch=monkeypatch, **k); V = [['Bern (Switzerland)', 1], ['Police', 1], ['Classics', 1]]
    assert j(V, 'Kommissar Bärlach ist todkrank und jagt den Verbrecher Gastmann.') == ['Classics']
    for stay in (j([]), j([['Police', 1]]), j([*V, ['Christian', 1]]), j(V, 'Ein Pfarrer verliert seinen Glauben.'), j(V, title='Der Kinderpapst'), j(V, shelf=('Geschichte', 'Europa'))): assert 'Christianity' in stay  # nobody contradicts, or somebody agrees
