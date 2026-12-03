"""Shadow test 2026-12-03 (folder-only library: ABS without audio file tags) - year / ISBN only from Audible + Hardcover. F440-F448.
Offline: every Hardcover GraphQL call is faked (A.hc_query). Each test fails on f986295 and passes with the patch.
Conventions as tests/test_audit_l28.py (A = abs_ratings)."""
import os, re, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp()); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
for v_ in ('RECORD_DIR', 'REPLAY_DIR'): os.environ.pop(v_, None)  # the live queries are under test
import abs_ratings as A

SRC = open(A.__file__, encoding='utf-8').read()


class MP:
    """Tiny monkeypatch (the tests also run without pytest)."""
    def __init__(self): self._undo = []
    def setattr(self, obj, name, val): self._undo.append((obj, name, getattr(obj, name))); setattr(obj, name, val)
    def undo(self):
        for obj, name, val in reversed(self._undo): setattr(obj, name, val)


def _env(mp, routes):
    """Fake Hardcover: routes = [(substring of the query, answer or callable(query, vars))]; records every query."""
    asked = []

    def fake(q, v=None):
        asked.append((q, v))
        for sub, ans in routes:
            if sub in q: return ans(q, v) if callable(ans) else ans
        return {}
    mp.setattr(A, 'hc_query', fake)
    mp.setattr(A, 'HARDCOVER_ENABLED', True)
    A.HC_STATE['disabled'] = None
    return asked


def _doc(id_, title, author, ratings, **kw):
    return dict({'id': id_, 'title': title, 'slug': re.sub(r'\W+', '-', title.lower()), 'rating': 4.0, 'ratings_count': ratings,
                 'contributions': [{'author': {'name': author}}], 'alternative_titles': []}, **kw)


# ---------------------------------------------------------------- F446: editions earliest first (book fields + the F123 extra request)
def test_f446_editions_sorted_by_release_date():
    assert 'order_by:{release_date:asc}' in A.HC_BOOK_FIELDS and 'editions(limit:60)' not in A.HC_BOOK_FIELDS
    mp = MP()
    try:
        asked = _env(mp, [('search(query', {'search': {'results': {'hits': [{'document': _doc(7, 'Small Gods', 'Terry Pratchett', 910)}]}}}),
                          ('books(where:{id', {'books': [{'release_year': 1992, 'cached_tags': {}, 'editions': [{'release_date': '1992-05-01'}]}]})])
        d, st = A.get_hardcover_data('k1', ['Small Gods'], ['Terry Pratchett'], None, None, lang='English', abs_title='Small Gods')
        assert st == 'found' and d['edition_years'] == [1992]
        extra = [q for q, _ in asked if 'books(where:{id' in q]
        assert extra and all('order_by:{release_date:asc}' in q for q in extra)
    finally: mp.undo()


# ---------------------------------------------------------------- F447: the translation check asks the editions of THAT year
def test_f447_language_check_asks_the_year():
    mp = MP()
    try:
        def ans(q, v):  # Small Gods: 60 editions in Hardcover's order hold only translations of 1992; the 1992 query finds Gollancz
            if '1992-01-01' in q and '1992-12-31' in q:
                return {'editions': [{'release_date': '1992-05-01', 'language': {'language': 'English'}},
                                     {'release_date': '1992-09-01', 'language': {'language': 'Polish'}}]}
            return {'editions': [{'release_date': '1992-01-01', 'language': {'language': 'Polish'}}] + [
                {'release_date': '2005-01-01', 'language': {'language': 'English'}}] * 30}
        _env(mp, [('editions(where:{book_id', ans)])
        hc = {'id': 5, 'edition_years': [1992] + [2005] * 30}
        assert A.hc_year_language_ok(hc, 1992, 'English') is True
    finally: mp.undo()


# ---------------------------------------------------------------- F442: print ISBN - readers order, ISBN-10 'asin', editions without language
def test_f442_replacement_isbn_stages():
    mp = MP()
    try:
        asked = _env(mp, [('editions(where:{book_id', {'editions': [
            {'isbn_13': '9781250777959', 'asin': '125077795X', 'audio_seconds': 63060, 'users_count': 900, 'language': {'language': 'English'}},
            {'isbn_13': '9780765387561', 'asin': '0765387565', 'audio_seconds': None, 'users_count': 500, 'language': {'language': 'English'}}]})])
        mp.setattr(A, 'ASIN_OWNERS', {})
        r = A.hc_replacement_isbn({'id': 1}, '125077795X', 63000, 'English')
        assert r and r[0] == '9780765387561', r  # the print edition Amazon lists by its ISBN-10 counts as print
        q = asked[-1][0]
        assert 'order_by:{users_count:desc_nulls_last}' in q and 'audio_seconds:{_is_null:true}' in q
        # an ISBN-10 'asin' that IS this book's audiobook ASIN is no print edition
        _env(mp, [('editions(where:{book_id', {'editions': [{'isbn_13': '9780765387561', 'asin': '0765387565', 'audio_seconds': None, 'language': {'language': 'English'}}]})])
        assert A.hc_replacement_isbn({'id': 1}, '0765387565', 1, 'English') is None
        # second stage: no language on Hardcover, the ISBN group decides; the most read edition first
        _env(mp, [('editions(where:{book_id', {'editions': [
            {'isbn_13': '9783426198179', 'asin': None, 'audio_seconds': None, 'users_count': 3, 'language': None},
            {'isbn_13': '9780241188514', 'asin': None, 'audio_seconds': None, 'users_count': 2, 'language': None},
            {'isbn_13': '9780393248890', 'asin': None, 'audio_seconds': None, 'users_count': 40, 'language': None}]})])
        r = A.hc_replacement_isbn({'id': 1}, None, 1, 'English')
        assert r and r[0] == '9780393248890' and 'no language' in r[1], r
        assert A.hc_replacement_isbn({'id': 1}, None, 1, 'German')[0] == '9783426198179'
        assert A.hc_replacement_isbn({'id': 1}, None, 1, 'Spanish') is None  # no ISBN group known: no guess
    finally: mp.undo()


# ---------------------------------------------------------------- F443: another work (spin-off, numbered volume, joined title)
def test_f443_other_work_rejected():
    ok = lambda t, h, s=(): A.hc_acceptable([t], ['X Author'], _doc(1, h, 'X Author', 10), 0.6, list(s))[0]
    assert not ok("So I'm a Spider, So What?, Vol. 1", "So I'm a Spider, So What? Ex, Vol. 1", [("So I'm a Spider, So What?", '1')])
    assert not ok('Casual Farming', 'Casual Farming 2', [('Casual Farming', None)])
    assert not ok('Weathering With You', 'Weathering With You, Vol. 1')
    assert not ok('Die Abenteuer des Tom Sawyer', 'Die Abenteuer des Tom Sawyer und Huckleberry Finn')
    # unchanged
    assert ok('Casual Farming', 'Casual Farming 1', [('Casual Farming', None)])
    assert ok('Small Gods', 'Small Gods', [('Discworld', '13')])
    assert ok('The Rising of the Shield Hero Volume 07', 'The Rising of the Shield Hero (Light Novel), Vol. 7', [('The Rising of the Shield Hero', '7')])
    assert ok('Harry Potter and the Chamber of Secrets', 'Harry Potter and the Chamber of Secrets')
    assert ok('The Saga of Tanya the Evil, Vol. 2', 'The Saga of Tanya the Evil (Light Novel), Vol. 2: Plus Ultra', [('The Saga of Tanya the Evil', '2')])
    assert ok("Legend of the Arch Magus: Publisher's Pack", "Legend of the Arch Magus: Publisher's Pack 2", [('Legend of the Arch Magus', '1-2')])  # a range: no guess


def test_f443_asin_hit_of_the_spinoff_falls_back_to_the_search():
    mp = MP()
    try:
        spin = _doc(11, "So I'm a Spider, So What? Ex, Vol. 1", 'Okina Baba', 1)
        ln = _doc(12, "So I'm a Spider, So What?, Vol. 1 (Light Novel)", 'Okina Baba', 60)
        _env(mp, [('editions(where:$w', {'editions': [{'title': spin['title'], 'asin': 'B09XYS1QW1', 'book': spin}]}),
                  ('search(query', {'search': {'results': {'hits': [{'document': ln}]}}}),
                  ('books(where:{id', {'books': [{'release_year': 2015, 'cached_tags': {}, 'editions': []}]})])
        d, st = A.get_hardcover_data('k2', ["So I'm a Spider, So What?, Vol. 1"], ['Okina Baba'], 'B09XYS1QW1', None,
                                     abs_series=[("So I'm a Spider, So What?", '1')], lang='English', abs_title="So I'm a Spider, So What, Vol. 1")
        assert st == 'found' and d['id'] == 12, d
    finally: mp.undo()


# ---------------------------------------------------------------- F444: an empty ASIN duplicate -> the rated book of the title search
def test_f444_empty_asin_entry_loses_to_the_rated_book():
    mp = MP()
    try:
        dup = _doc(21, 'Overlord, Vol. 10: The Ruler of Conspiracy', 'Kugane Maruyama', 0, release_year=2023)
        real = _doc(22, 'Overlord, Vol. 10 (light novel): The Ruler of Conspiracy', 'Kugane Maruyama', 40)
        routes = [('editions(where:$w', {'editions': [{'title': dup['title'], 'asin': 'B0BXOVL010', 'book': dup}]}),
                  ('search(query', {'search': {'results': {'hits': [{'document': real}]}}}),
                  ('books(where:{id', {'books': [{'release_year': 2016, 'cached_tags': {}, 'editions': [{'release_date': '2016-01-01'}]}]})]
        _env(mp, routes)
        args = ('k3', ['Overlord, Vol. 10', 'Overlord, Vol. 10: The Ruler of Conspiracy'], ['Kugane Maruyama'], 'B0BXOVL010', None)
        kw = dict(abs_series=[('Overlord', '10')], lang='English', abs_title='Overlord, Vol. 10')
        d, st = A.get_hardcover_data(*args, **kw)
        assert st == 'found' and d['id'] == 22 and d['year'] == 2016, d
        # nothing rated found: the identifier hit stays (as before)
        _env(mp, [routes[0], ('search(query', {'search': {'results': {'hits': []}}})])
        d, st = A.get_hardcover_data(*args, **kw)
        assert st == 'found' and d['id'] == 21 and d['source'] == 'ASIN'
    finally: mp.undo()


# ---------------------------------------------------------------- F445: recording details within 2 % + a shared narrator
def test_f445_long_recording_is_the_same():
    aud = {'runtime_sec': 1953 * 60, 'narrators_raw': ['Allyson Johnson']}
    assert A.same_recording_loose(1942 * 60, ['Allyson Johnson'], aud)  # At All Costs: 11 min of 32.5 h
    assert not A.same_recording_loose(1942 * 60, ['Someone Else'], aud)
    assert not A.same_recording_loose(1942 * 60, ['Full Cast'], {'runtime_sec': 1953 * 60, 'narrators_raw': ['Full Cast']})
    assert not A.same_recording_loose(648 * 60, ['Victor Bevine'], {'runtime_sec': 678 * 60, 'narrators_raw': ['Victor Bevine']})  # 4.4 %
    # wired only into the details (publisher / year / abridged / empty narrators); same_rec_rt keeps deciding series and titles
    for frag in ("new_pub = (md_raw.get('publisher') or {}).get('name') if same_rec_fill_ else None",
                 "new_year = parse_release_year(md_raw.get('releaseDate')) if same_rec_fill_ else None",
                 "if fmt and same_rec_fill_:", "if aud_narr and not meta.get('narrators') and same_rec_fill_:"):
        assert frag in SRC, frag


# ---------------------------------------------------------------- F448: year title gate (translations)
def test_f448_translation_year_gate():
    cc = 'title 0.43, author ✓, Audible title is an alternative title on Hardcover'
    assert A.hc_year_title_ok({'source': 'search', 'title': 'The Neverending Story'}, 'Die unendliche Geschichte', 'Die unendliche Geschichte', cc)
    assert A.hc_year_title_ok({'source': 'edition title', 'title': 'The Two Towers'}, 'Die zwei Türme', 'Die zwei Türme', 'title 0.52, author ✓')
    assert not A.hc_year_title_ok({'source': 'search', 'title': 'Graveyard Shift, and Other Stories from Night Shift'}, 'Graveyard Shift', 'Graveyard Shift',
                                  'title 1.00, author ✓, Audible title is an alternative title on Hardcover')  # a collection's year
    assert not A.hc_year_title_ok({'source': 'search', 'title': "Dragon's Kin"}, 'Dragonsblood', 'Dragonsblood',
                                  'title 0.30, author ✗, Audible title is an alternative title on Hardcover')
    assert "hy_ok = hc_year_title_ok(hc_data, title, (aud_data or {}).get('title_raw'), cc_why)" in SRC


# ---------------------------------------------------------------- F440 / F441: a sure match without ASIN fills year / print ISBN
def test_f440_year_of_a_sure_match_without_crosscheck():
    mp = MP()
    try:
        _env(mp, [('editions(where:{book_id', {'editions': [{'release_date': '2020-10-06', 'language': {'language': 'English'}}]})])
        hc = {'id': 9, 'year': 2020, 'edition_years': [2020, 2020, 2021, 2022], 'source': 'search', 'title': 'The Invisible Life of Addie LaRue'}
        assert A.hc_fill_year(hc, 2020, True, False, 'English') == 2020
        assert A.hc_fill_year(hc, 2019, True, False, 'English') is None  # never after an Audible edition's release
        assert A.hc_fill_year(dict(hc, year=2006, edition_years=[2006, 2022, 2022, 2023]), None, True, False, 'English') is None  # implausible
    finally: mp.undo()
    blk = SRC[SRC.index('if hc_data and hc_sure_match(hc_data, title, authors):'):][:900]
    assert 'not hc_cc_ran_' in blk and "not str(meta.get('publishedYear') or '').strip()" in blk and 'hc_fill_year(' in blk and "'lock_year' not in tags" in blk


def test_f441_isbn_of_a_sure_match_without_asin():
    hc = {'id': 9, 'source': 'search', 'title': 'Anathem', 'authors': ['Neal Stephenson']}
    assert A.hc_isbn_sure(hc, 'Anathem', ['Neal Stephenson'], 'English')
    assert not A.hc_isbn_sure(hc, 'Anathem', ['Neal Stephenson'], None)  # language unknown: no ISBN group to check
    assert not A.hc_isbn_sure(dict(hc, source='ISBN'), 'Anathem', ['Neal Stephenson'], 'English')  # tied by the ABS ISBN itself
    assert not A.hc_isbn_sure(dict(hc, title='Slewfoot: A Tale of Bewitchery'), 'Slewfoot', ['Brom'], 'English')  # no sure title
    assert 'if not verified and hc_isbn_sure(hc_data, title, authors, hc_bl_):' in SRC


if __name__ == '__main__':
    fails = 0
    for n_, f_ in list(globals().items()):
        if n_.startswith('test_') and callable(f_):
            try: f_(); print('PASS', n_)
            except Exception as e: fails += 1; print('FAIL', n_, type(e).__name__, str(e)[:200])
    sys.exit(1 if fails else 0)


def test_round35_joined_title_full_targets_only():
    """F428: 'Percy Jackson and the Lightning Thief' is the same book as 'Percy Jackson: The Lightning Thief'; Tom Sawyer + Huckleberry Finn stays rejected"""
    import abs_ratings as A
    assert A.hc_other_work(['Percy Jackson: The Lightning Thief'], {'title': 'Percy Jackson and the Lightning Thief'}) == ''
    assert A.hc_other_work(['Sherlock Holmes - Der Hund der Baskervilles'], {'title': 'Sherlock Holmes und der Hund der Baskervilles'}) == ''
    assert A.hc_other_work(['Die Abenteuer des Tom Sawyer'], {'title': 'Die Abenteuer des Tom Sawyer und Huckleberry Finn'})
    src = open(A.__file__, encoding='utf-8').read()
    assert "F438 (round 35): the book's own text says another language" in src
