"""F3322 - F3325: names that are no rival house, Fantasy by the row, an article the cover and the file have, Historical Fiction on a world of its own. All books here are made up."""
import json, os, sys, time
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, abs_series as S, ebook_meta as E, genre_order as GO, main_fields as MF, recording_isbns as RI


# ---- F3322
def book(i, title, pub, author='Ada Quill', isbn=''):
    return {'id': i, 'media': {'tags': [], 'metadata': {'title': title, 'authorName': author, 'authors': [{'name': author}], 'publisher': pub, 'seriesName': '', 'isbn': isbn, 'language': 'English'}}}


@pytest.mark.parametrize('was, page, imprint, hc, ol, want', [
    ('Disney Book Group', 'Disney Lucasfilm Press', 'Disney Lucasfilm Press', 'Disney Electronic Content', '', ['Disney Lucasfilm Press']),
    ('Disney Book Group', 'Disney Lucasfilm Press', 'Disney Lucasfilm Press', 'Disney Press', '', []),
    ('Random House Publishing Group', 'Del Rey', 'Del Rey', '', 'Random House Worlds', ['Del Rey']),
    ('Random House Publishing Group', 'Del Rey', 'Del Rey', '', 'Ballantine Books', []),
    ('Random House Publishing Group', 'Bantam Books', 'Bantam Books', '', 'Random House Worlds', [])])   # the division stands above Del Rey, not above Bantam
def test_a_distribution_is_no_rival(monkeypatch, tmp_path, was, page, imprint, hc, ol, want):
    n = '9780593135204'; bs = [*(book(f'r{x}', f'Rest {x}', imprint, f'Other {x}') for x in range(3)), book('x', 'Glass Harbour', was, isbn=n)]; w = []
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['e']); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'c.jsonl'))
    monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); monkeypatch.setattr(E, 'full', lambda i: next(b for b in bs if b['id'] == i)); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, '_UNDONE_VAL', {})
    monkeypatch.setattr(RI, 'numbers', lambda *a: {n: [(1, {'title': 'Glass Harbour', 'publisher': {'name': hc}})]} if hc else {}); monkeypatch.setattr(RI, '_OWN', {'path': None, 'd': {}}); monkeypatch.setattr(RI, '_PAGES', {'own': {}, 'read': {}, 'kinds': {}, 'np': {}})
    json.dump({n: ['Glass Harbour', ['Ada Quill'], int(time.time()), ol]}, open(tmp_path / RI.OWNERS, 'w')); json.dump({'books': {'e_x': {'v': 'right', 'np': [['u', page]]}}}, open(tmp_path / 'ebook_content.json', 'w'))
    monkeypatch.setattr(A, 'abs_update', lambda iid, k, t, up, m, src, **kw: w.append(up['publisher']) or True); MF.imprint3070(A, E, [('e', b) for b in bs], False, {}); assert w == want


def test_one_spelling(): assert S.house980('Delacorte') == S.house980('Delacorte Press') == 'Delacorte Press' and S.house980('Delacorte Books for Young Readers') != 'Delacorte Press'


# ---- F3323
@pytest.mark.parametrize('votes, want', [([['Fantasy', 2]], True), ([['Magic', 1]], True), ([['Fantasy', 0]], False), ([['Magical Realism', 3]], False), ([['Science Fiction & Fantasy', 3]], False), ([['Adventure', 5]], False), (None, False)])
def test_a_reader_names_it(votes, want): assert E.magic3323(votes) is want


@pytest.mark.parametrize('mine, votes, others, drop, want', [
    (['Adventure', 'Young Adult'], [['Fantasy', 2]], ['Fantasy'], (), ['Fantasy', 'Adventure', 'Young Adult']),
    (['Crime Fiction', 'Mystery'], [['Magic', 1]], ['Fantasy'], (), ['Fantasy', 'Crime Fiction', 'Mystery']),
    (['Crime Fiction', 'Mystery'], [['Mystery', 4]], ['Fantasy'], (), None),        # only the row says so
    (['Crime Fiction', 'Mystery'], [['Magic', 1]], ['Mystery'], (), None),          # only a reader
    (['Adventure', 'Young Adult'], [['Fantasy', 2]], ['Fantasy'], ('fantasy',), None)])  # you took it off
def test_fantasy_of_the_row(monkeypatch, mine, votes, others, drop, want):
    b = lambda i, g: {'id': str(i), 'path': f'/data/ebooks/Ada Quill/Lantern League/{i} - t{i}', 'media': {'tags': [], 'metadata': {'title': f'Lantern {i}', 'authorName': 'Ada Quill', 'language': 'English', 'seriesName': f'Lantern League #{i}', 'genres': g}}}
    me = b(9, list(mine)); bs = [('l', me), *(('l', b(i, list(others))) for i in range(1, 6))]; w = {}
    for k, v in dict(A=A, items=lambda l: [], lib_series_names732=lambda l: set(), full=lambda i: next(x for _, x in bs if x['id'] == i), _AUDIO_BY750={}, _SER_GENRES761={}, audience_now1450=lambda *a, **k: set(), hc_twin834=lambda *a: None).items(): monkeypatch.setattr(E, k, v)
    for k, v in dict(HC_CACHE={'l_9': {'gva': votes}}, LIBRARY_IDS=[], EBOOK_LIBRARY_IDS=['l'], GENRE_SERIES_DROPS={}, MANUAL_FIELDS={}, DRY_RUN=False, GENRE_MAX=6, library_fiction756=lambda l: True, genre_blocked756=lambda *a: False, journal_last=lambda *a: None,
                     yours981=lambda *a: False, votes1167=lambda: {'l_9': votes}, user_dropped=lambda k, f: set(drop) if k == 'l_9' else set(), rw_json=lambda *a, **k: {}).items(): monkeypatch.setattr(A, k, v)
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, m, src: w.update({i: up['genres']}) or True); E.genre_pass985(bs, False, {}); assert w.get('9') == want
    if want: w.clear(); E.genre_pass985(bs, False, {}); assert not w


# ---- F3324
@pytest.mark.parametrize('covers, files, hc, want', [
    (['the', None], ['Lantern Wars 05', 'The Lamps of Harbour'], 'Lamps of Harbour: Lantern Wars, Book 5', 'The Lamps of Harbour'),
    (['', None], ['The Lamps of Harbour'], 'Lamps of Harbour', None), (['the'], ['Lamps of Harbour'], 'Lamps of Harbour', None), (['the'], [], 'Lamps of Harbour', None),
    (['the'], ['The Lamps of Harbour'], 'Harbour Lights', None), (['a'], ['A Lamps of Harbour'], 'Lamps of Harbour', None)])
def test_cover_and_file_have_the_article(covers, files, hc, want):
    assert MF.article2552('Lamps of Harbour', hc, ['Lamps of Harbour'], files, covers) == want
    if want: assert MF.article2552(want, hc, ['Lamps of Harbour'], files, covers) is None   # and it stays


# ---- F3325
HF, W = 'Historical Fiction', ['Renaissance', 'Epic Fantasy', 'Military Fantasy']
@pytest.mark.parametrize('g, votes, want', [
    ([HF, 'Fantasy', *W], None, ['Fantasy', HF, *W]), ([HF, 'Romance', 'Fantasy', 'Epic Fantasy'], [['Fantasy', 2]], ['Fantasy', HF, 'Romance', 'Epic Fantasy']),
    ([HF, 'Fantasy', *W], [[HF, 5], ['Fantasy', 2]], None), ([HF, 'Fantasy', *W], [[HF, 1], ['Fantasy', 1]], None),   # the readers call it so
    ([HF, 'Fantasy', 'Epic Fantasy'], None, None), ([HF, 'Fantasy', 'Epic Fantasy'], [['Fantasy', 1]], ['Fantasy', HF, 'Epic Fantasy']),   # one sub-genre needs a reader
    ([HF, 'Fantasy', 'Historical Fantasy'], None, None), ([HF, 'Fantasy', 'Ancient'], [['Fantasy', 3]], None),          # our own world with magic
    ([HF, 'Epic Fantasy'], None, None), (['Literary Fiction', HF, 'Fantasy', 'Epic Fantasy'], None, None), (['Romance', HF, 'Fantasy', 'Epic Fantasy'], None, None), ([], None, None)])
def test_a_world_of_its_own(g, votes, want):
    out = GO.history3325(g, votes); assert out == (want or g) and GO.history3325(out, votes) == out


def test_the_row_decides_together():
    g = [HF, 'Fantasy', *W]; h = GO.heads([('lamps', '1', g, ['Lamp'], None), ('lamps', '2', g, ['Oil'], [['Fantasy', 1]])]); assert GO.tidy(g, ['Lamp'], None, 6, h['lamps'])[0] == 'Fantasy'
    v = [[HF, 5], ['Fantasy', 2]]; h = GO.heads([('king', '1', g, ['Crown'], v), ('king', '2', g, ['Sword'], v), ('king', '3', g, ['Horn'], None)]); assert GO.tidy(g, ['Horn'], None, 6, h['king'])[0] == HF
