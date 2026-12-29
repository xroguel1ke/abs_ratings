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
