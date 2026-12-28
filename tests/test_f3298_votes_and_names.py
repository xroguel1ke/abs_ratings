"""F3298 - F3301: one vote takes no children's genre; Science Fiction nobody says; the American Tor; words in capitals beside normal ones."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, abs_series as S, ebook_meta as E, main_fields as MF


# ---- F3298
@pytest.mark.parametrize('votes, want', [
    (None, False), ([['Young Adult', 1]], False), ([['Young Adult', 1], ['Young Adult Fiction', 1]], False), ([['Young Adult', 2]], True), ([['Young Adult', 2], ['Juvenile Fiction', 1]], True),
    ([['Young Adult', 3], ['Juvenile Fiction', 1], ["Children's stories", 1], ['Middle Grade', 1]], False), ([['Young Adult', 2], ['Kids', 2]], False)])
def test_two_readers_and_more_than_children(votes, want): assert E.teens3298(votes) is want


@pytest.mark.parametrize('src, old, new, cur, votes, want', [
    ('ebook_genres985', ["Children's Books", 'Adventure', 'Fantasy'], ['Fantasy', 'Adventure'], ['Fantasy', 'Adventure'], [['Young Adult', 1]], ["Children's Books", 'Adventure', 'Fantasy']),
    ('ebook_moved803', ['Juvenile Fiction', 'Fantasy & Magic'], ['Fantasy'], ['Fantasy'], [['Young Adult', 1], ['Juvenile Fiction', 1]], ["Children's Books", 'Fantasy']),
    ('ebook_moved803', ["Children's Fantasy", 'Fantasy'], ['Fantasy'], ['Fantasy'], [], None),                 # the file does not say Juvenile Fiction
    ('ebook_genres985', ["Children's Books", 'Fantasy'], ['Fantasy'], ['Fantasy'], [['Young Adult', 2]], None),   # the readers do prove it
    ('ebook_genres985', ["Children's Books", 'Fantasy', 'Horror'], ['Fantasy'], ['Fantasy'], [], None),        # more went than this
    ('ebook_genres985', ["Children's Books", 'Fantasy'], ['Fantasy'], ['Fantasy', 'Young Adult'], [], None),   # changed since then
    ('ebook_twin725', ["Children's Books", 'Fantasy'], ['Fantasy'], ['Fantasy'], [], None)])
def test_the_childrens_genre_comes_back(monkeypatch, src, old, new, cur, votes, want):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E, '_AUDIO_GENRES752', {S.genre_key(g) for g in ("Children's Audiobooks", 'Fantasy', 'Adventure')}); monkeypatch.setattr(A, 'HC_CACHE', {'l_i': {'gva': votes}})
    monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': src, 'old': old, 'new': new}); assert E.kids_back3298('l_i', cur) == want


# ---- F3299
@pytest.mark.parametrize('votes, sf, n, want', [
    ([['Fantasy', 12], ['Young Adult', 5]], False, 4, True), ([['Fantasy', 4]], False, 6, False), ([['Fantasy', 12], ['Science Fiction', 1]], False, 6, False), ([['Fantasy', 12], ['Space Opera', 1]], False, 6, False),
    ([['Fantasy', 12]], False, 3, False), ([['Fantasy', 12]], True, 5, False), ([], False, 6, False)])
def test_science_fiction_nobody_says(monkeypatch, votes, sf, n, want):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set())
    b = lambda i, g: {'id': str(i), 'media': {'metadata': {'title': f't{i}', 'authorName': 'Ada Quill', 'seriesName': f'Lantern League #{i}', 'genres': g}}}
    me = b(9, ['Fantasy', 'Science Fiction']); assert E.fantasy_only3299([('l', me)] + [('l', b(i, ['Fantasy'] + ['Science Fiction'] * (sf and not i))) for i in range(n)], me, 'l', votes) is want


# ---- F3300
@pytest.mark.parametrize('pub, isbn, page, want', [
    ('Tor', '9780765300003', {}, 'Tor Books'), ('Tor', '9781429900003', {'np': [['p', 'Tom Doherty Associates']]}, 'Tor Books'), ('Tor', '9780312800000', {}, 'Tor Books'),
    ('Tor', '9781035000005', {}, None), ('Tor', '9780330500005', {'np': [['p', 'Tom Doherty Associates']]}, None), ('Tor', '9780765300003', {'np': [['e', 'Pan Macmillan']]}, None),
    ('Tor', '9780316700009', {}, None), ('Tor', '', {'np': [['p', 'Tom Doherty Associates']]}, None), ('Orbit', '9780765300003', {}, None)])
def test_the_american_tor(monkeypatch, tmp_path, pub, isbn, page, want):
    b = {'id': 'x', 'media': {'tags': [], 'metadata': {'title': 'The Lantern', 'authorName': 'Ada Quill', 'publisher': pub, 'isbn': isbn}}}; json.dump({'books': {'e_x': page}}, open(tmp_path / 'ebook_content.json', 'w')); w = []
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(E, 'isbn13_755', lambda v: str(v or '')); monkeypatch.setattr(E, 'foreign_pub824', lambda *a: False); monkeypatch.setattr(A, 'yours981', lambda *a: False)
    monkeypatch.setattr(MF, 'held_', lambda *a, **k: False); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, '_UNDONE_VAL', {}); monkeypatch.setattr(E, 'full', lambda i: b); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, m, src: w.append((up['publisher'], src)) or True); MF.american_tor3300(A, E, [('e', b)], False, {}); assert w == ([(want, 'american_tor3300')] if want else [])


# ---- F3301
@pytest.mark.parametrize('t, want', [
    ('(Barely not a) GRIM LANTERN', '(Barely Not a) Grim Lantern'), ('Neon Harbour: ANIMA, Vol. 2', None), ('86—EIGHTY-SIX, Vol. 3', None), ('A FUBAR Kind of Day', None), ('GRIM LANTERN', None),
    ('The NASA LANTERN of old', None), ('Hell Divers VIII: King of the Wastes', None), ('Grim Lantern', None), ('', None)])
def test_loud_words(monkeypatch, t, want): monkeypatch.setattr(E, 'A', A); assert E.loud_words3301(t, 'English') == want


def test_loud_words_only_english(monkeypatch): monkeypatch.setattr(E, 'A', A); assert E.loud_words3301('(Fast kein) FINSTERER LEUCHTTURM', 'German') is None


# ---- F3303
@pytest.mark.parametrize('gs, want', [
    (["Children's Fantasy", 'Animals'], True), (["children's", 'caper', 'grade 6-9'], True), (['Children’s Fiction'], True), (["children's", 'crime'], False), (["Children's Books", 'Fantasy'], False), (['grade 6-9'], False), (['Fantasy'], False), ([], False), (None, False)])
def test_the_file_says_children(gs, want): assert A.kids_file3303(gs) is want


@pytest.fixture
def books(monkeypatch, tmp_path):
    def run(old, cur, votes=(), dropped=(), twin=False):
        monkeypatch.setattr(E, 'A', A); w = []; it = {'id': 'i', 'path': '/x/i', 'media': {'tags': [], 'metadata': {'title': 'The Lantern', 'authorName': 'Ada Quill', 'seriesName': '', 'genres': list(cur), 'language': 'English'}}}
        fake = {'genres': {'source': 'ebook_genres985', 'old': ['Fantasy'], 'new': list(cur)}, 'kids_file3303': {'old': old} if A.kids_file3303(old) else None}; monkeypatch.setattr(A, 'journal_last', lambda k, f: fake.get(f))
        monkeypatch.setattr(A, 'HC_CACHE', {'l_i': {'gva': [list(v) for v in votes]}}); monkeypatch.setattr(A, 'user_dropped', lambda k, f: set(dropped)); monkeypatch.setattr(A, 'votes1167', lambda: {'l_i': [list(v) for v in votes]})
        monkeypatch.setattr(E, '_same_twin', lambda *a: (None,)); monkeypatch.setattr(E, 'hc_twin834', lambda *a: {'id': 't'} if twin else None); monkeypatch.setattr(E, '_AUDIO_GENRES752', {S.genre_key(g) for g in ("Children's Audiobooks", 'Fantasy', 'Adventure', 'Young Adult')})
        monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); monkeypatch.setattr(E, 'full', lambda i: it); monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, *a, **q: w.append(up['genres']) or True)
        monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', False); E.genre_pass985([('l', it)], False, {}); return w
    return run


@pytest.mark.parametrize('q, comes', [
    ({}, True), ({'votes': [['Young Adult', 2], ['Juvenile Fiction', 2]]}, True), ({'votes': [['Young Adult', 3]]}, False), ({'dropped': {"childrensbooks"}}, False), ({'twin': True}, False)])
def test_the_childrens_genre_of_the_file(books, q, comes):
    w = books(["Children's Fantasy", 'Adventure'], ['Adventure', 'Fantasy'], **q); assert bool(w and "Children's Books" in w[-1]) is comes


def test_no_childrens_genre_on_litrpg(books):  # F845 takes it off again, in every run
    assert not any("Children's Books" in x for x in books(["Children's Fantasy"], ['Fantasy', 'LitRPG']))
