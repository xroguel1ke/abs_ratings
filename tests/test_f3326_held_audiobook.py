"""F3326: an audiobook whose genres are locked or yours keeps its order; its e-book follows it and no second step turns it round in every run. All books here are made up."""
import os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, abs_series as S, ebook_meta as E

HF = ['Historical Fiction', 'Fantasy', 'Epic Fantasy', 'Military Fantasy']; TIDY = ['Fantasy', 'Historical Fiction', 'Epic Fantasy', 'Military Fantasy']
P = '/data/{}/Ada Quill/Lantern League/01 - Glass Harbour'


@pytest.fixture
def pair(monkeypatch, tmp_path):
    def make(audio, ebook, tags=(), held=False, undone=False, lang='English', status='ok'):
        md = lambda g, l='English': {'title': 'Glass Harbour', 'authorName': 'Ada Quill', 'authors': [{'name': 'Ada Quill'}], 'language': l, 'seriesName': 'Lantern League #1', 'series': [{'name': 'Lantern League', 'sequence': '1'}], 'genres': list(g)}
        au = {'id': 'a', 'path': P.format('audiobooks') + ' {Bo Reed}', 'media': {'tags': list(tags), 'metadata': md(audio, lang)}}; eb = {'id': 'e', 'path': P.format('ebooks'), 'media': {'tags': [], 'metadata': md(ebook)}}; w = []
        fold = {('__folder__', E.folder_key739(eb['path'])): ('au', au)}
        for k, v in dict(A=A, items=lambda l: [au] if l == 'au' else [], full=lambda i: {'a': au, 'e': eb}[i], lib_series_names732=lambda l: set(), _AUDIO_BY750=fold, _AUDIO_GENRES752={S.genre_key(g) for g in HF}, _SER_GENRES761={}, _AUD1450={}, hc_twin834=lambda *a: None, same_book=lambda em, am: (em['language'] == am['language'], 'language'), folder_twin_ok739=lambda *a: (False, ''), folder_twin761=lambda *a: (False, ''), text_language751=lambda i: '', read_opf731=lambda i: '', review758=lambda *a, **k: None, audio2654=lambda m, tw: m,
                         ebook_updates=lambda em, am, *a: ({'genres': E.ebook_genres752(am['genres'])} if (E.ebook_genres752(am['genres']) or em['genres']) != em['genres'] else {}, [])).items(): monkeypatch.setattr(E, k, v)
        for k, v in dict(RESULTS={'au_a': {'status': status}}, LIBRARY_IDS=['au'], EBOOK_LIBRARY_IDS=['eb'], DRY_RUN=False, GENRE_MAX=6, HC_CACHE={}, GENRE_SERIES_DROPS={}, GENRE_LADDERS={}, USER_DROPS={}, MANUAL_FIELDS={'au_a': {'genres': {}}} if held else {}, _UNDONE_VAL={('au_a', 'genres'): {'x'}} if undone else {},
                         journal_last=lambda *a: None, library_fiction756=lambda l: True, genre_blocked756=lambda *a: False, yours981=lambda *a: False, votes1167=lambda: {}, rw_json=lambda *a, **k: {}, CHANGES_FILE=str(tmp_path / 'c.jsonl')).items(): monkeypatch.setattr(A, k, v)
        monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, src, **kw: w.append((src, list(up['genres']))) or eb['media']['metadata'].update(genres=list(up['genres'])) or True)
        def run():
            w.clear(); E.twin_step('eb', eb, {}, fold, {}, {}, False, {}); E.genre_pass985([('eb', eb)], False, {}); return list(w)
        return run, eb['media']['metadata']
    return make


@pytest.mark.parametrize('how', [dict(tags=['lock_genres']), dict(tags=['lock_all']), dict(tags=['lock_metadata']), dict(held=True), dict(undone=True)])
@pytest.mark.parametrize('ebook, first', [(HF, []), (TIDY, [('ebook_twin725', HF)])])
def test_three_runs_with_a_held_audiobook(pair, how, ebook, first):
    run, m = pair(HF, ebook, **how); assert [run(), run(), run()] == [first, [], []] and m['genres'] == HF


def test_an_empty_ebook_gets_its_order(pair, monkeypatch):
    run, m = pair(HF, [], tags=['lock_genres']); monkeypatch.setattr(E, 'twin_step', lambda *a: False)   # the twin step had not got to it yet
    assert run() == [('ebook_genres985', HF)] and run() == [] and m['genres'] == HF


def test_without_a_lock_the_order_is_put_right(pair):
    run, m = pair(HF, HF); assert run() == [('ebook_genres985', TIDY)] and m['genres'] == TIDY   # its audiobook gets the same order from the library's genre step


def test_another_audiobook_holds_nothing(pair):
    run, m = pair(HF, HF, tags=['lock_title', 'lock_cover']); assert run() == [('ebook_genres985', TIDY)]


@pytest.mark.parametrize('more', [dict(lang='German'), dict(status='error')])
def test_no_pair_is_looked_after_here(pair, more):
    run, m = pair(HF, HF, tags=['lock_genres'], **more); assert [run(), run()] == [[('ebook_genres985', TIDY)], []]   # twin_step takes nothing from this audiobook


def test_a_place_alone_is_filled(pair, monkeypatch):
    run, m = pair(HF, ['Great Britain'], tags=['lock_genres']); monkeypatch.setattr(E, 'twin_step', lambda *a: False)
    assert run() == [('ebook_genres985', HF)] and run() == []


def test_an_audiobook_without_genres_holds_nothing(pair):
    run, m = pair([], HF, tags=['lock_genres']); assert [run(), run()] == [[('ebook_genres985', TIDY)], []]


def test_an_error_there_stops_nothing(pair, monkeypatch):
    run, m = pair(HF, HF, tags=['lock_genres']); monkeypatch.setattr(E, 'held_audio3326', lambda: 1 / 0); monkeypatch.setattr(E, 'twin_step', lambda *a: False); assert run() == [('ebook_genres985', TIDY)]


# ---------------------------------------------------------------- F3395: the copy of the audiobook's genres and genre_pass985 agree on the order, whatever the audiobook has
OLD, NEW = ['LitRPG', 'Fantasy', 'Epic Fantasy'], ['Fantasy', 'LitRPG', 'Epic Fantasy']


@pytest.fixture
def row(pair, monkeypatch):
    """Volume 5 of a row of e-books that begin with 'Fantasy'; a later write put 'LitRPG' in front of it. Every write goes into the journal."""
    import json, row_front as RF
    def make(audio, ebook, proof='e', **how):
        run, m = pair(audio, ebook, **how); monkeypatch.setattr(E, '_AUDIO_GENRES752', {S.genre_key(g) for g in (*HF, *OLD, 'Humorous')}); day = [10]; RF._TURNS.clear(); p = A.CHANGES_FILE; au = E._AUDIO_BY750[next(iter(E._AUDIO_BY750))][1]
        def line(k, o, n, d, src='x'): open(p, 'a').write(json.dumps({'run': 'r', 'ts': f'2026-12-{d:02d}', 'item': k, 'key': k, 'field': 'genres', 'old': o, 'new': n, 'source': src, 'dry_run': False}) + '\n')
        vols = {f'{l}{i}': (l, {'id': f'{l}{i}', 'path': f'/x/{l}{i}', 'media': {'metadata': {'title': f'Volume {i}', 'authorName': 'Ada Quill', 'seriesName': f'Lantern League #{i}', 'genres': NEW}}}) for l in ('eb', 'au') for i in (2, 3, 4, 5)}
        for k, (l, _) in vols.items(): line(f'{l}_{k}', ['Epic Fantasy'], NEW, 1)
        if proof != 'none': line({'e': 'eb_e', 'a': 'au_a'}[proof], NEW, OLD, 9)
        eb = {'id': 'e', 'path': P.format('ebooks'), 'media': {'metadata': m}}
        monkeypatch.setattr(E, 'items', lambda l: [*(i for q, i in vols.values() if q == l), {'eb': eb, 'au': au}[l]]); up = A.abs_update
        monkeypatch.setattr(A, 'abs_update', lambda i, k, t, u, old, src, **kw: line(k, list(m['genres']), list(u['genres']), day[0], src) or up(i, k, t, u, old, src, **kw))
        def days(n=1): out = []; [(day.__setitem__(0, day[0] + 1), E._ORDER3395.clear(), out.append(run())) for _ in range(n)]; return out
        return days, m, au['media']['metadata'], line
    return make


@pytest.mark.parametrize('proof', ['e', 'a'])  # the proof in the journal of the e-book, or of the audiobook
def test_the_audiobook_keeps_the_old_order(row, proof):
    days, m, am, _ = row(OLD, NEW if proof == 'a' else OLD, proof); assert days() == ([[]] if proof == 'a' else [[('ebook_genres985', NEW)]])
    assert m['genres'] == NEW and days(3) == [[], [], []] and am['genres'] == OLD


def test_the_audiobook_was_put_right_as_well(row):
    days, m, am, line = row(OLD, OLD, 'a'); days(); assert m['genres'] == NEW; line('au_a', OLD, NEW, 12); am['genres'] = NEW; assert days(3) == [[], [], []] and m['genres'] == NEW


def test_new_genres_of_the_audiobook_come_in_the_right_order(row):
    days, m, am, _ = row(OLD, OLD); days(); am['genres'] = [*OLD, 'Humorous']; got = days(3); assert got[1:] == [[], []] and [s for s, _ in got[0]] == ['ebook_twin725'] and m['genres'] == [*NEW, 'Humorous']


def test_your_own_order_of_the_audiobook_is_followed(row):
    days, m, am, _ = row(OLD, NEW, 'e', held=True); days(); assert m['genres'] == OLD and days(3) == [[], [], []]


def test_the_main_genre_first_holds_too(pair):
    """F2457: the same with an order that no row decides."""
    run, m = pair(HF, HF); assert run() == [('ebook_genres985', TIDY)] and [run(), run(), run()] == [[], [], []] and m['genres'] == TIDY


HELL = [['Fantasy', 'Science Fiction', 'Military Science Fiction', 'Space Opera'], ['Science Fiction', 'Fantasy', 'Military Science Fiction', 'Space Opera']]  # 'Welcome to Hell' (Tasmanian Special Forces Group #1): its row of e-books, its audiobook


@pytest.mark.parametrize('before', [[], NEW])  # brand-new: empty, or with the genres of its own file
def test_a_new_ebook_beside_its_audiobook(row, before):
    """No line in the journal yet. The audiobook's order stands for a reason: written once, in the first run, and it stays; the row of e-books that begins with the other genre does not turn the copy round."""
    days, m, am, line = row(OLD, before, 'none'); got = days(3); assert got == [[('ebook_twin725', OLD)], [], []] and m['genres'] == OLD


def test_the_ebook_first_the_audiobook_later(row):
    days, m, am, line = row([], NEW, 'none'); assert days(2) == [[], []]; am['genres'] = OLD; assert days(3) == [[('ebook_twin725', OLD)], [], []]


def test_welcome_to_hell(row, monkeypatch):
    days, m, am, line = row(NEW, NEW, 'none'); fan, sf = HELL; monkeypatch.setattr(E, '_AUDIO_GENRES752', {S.genre_key(g) for g in fan}); lst = E.items
    monkeypatch.setattr(E, 'items', lambda l: [{**i, 'media': {**i['media'], 'metadata': {**i['media']['metadata'], 'genres': fan}}} if i['id'][:2] == 'eb' else i for i in lst(l) if i['id'][:2] != 'au'])  # one audiobook only
    monkeypatch.setattr(E, 'order3395', lambda lid, x, key, tw, new, votes, heads, fronts, f=E.order3395: f(lid, x, key, tw, new, votes, {E.series_key732('Lantern League'): ('sciencefiction', True)}, fronts))
    m['genres'] = list(fan); line('au_a', fan, sf, 9, 'genre_cleanup'); am['genres'] = list(sf); assert days(3) == [[('ebook_twin725', sf)], [], []] and m['genres'] == sf


def test_a_copy_alone_never_proves_a_taking(row):
    """The journal shows Fantasy -> LitRPG on the e-book, but as a copy: nothing is turned round."""
    days, m, am, line = row(OLD, OLD, 'none'); line('eb_e', NEW, OLD, 9, 'ebook_twin725'); assert days(3) == [[], [], []] and m['genres'] == OLD
