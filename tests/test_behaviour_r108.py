"""Round 108 (field loop titles round 14, 2026-12-07): F612 a title that differs from Audible's title of the same recording ONLY by
characters the book-folder naming replaces takes Audible's spelling - '[' / ']' for '(' / ')' (Chrysalis 5 'Enemy A[n]t the Gates', the
download folder's form that ABS took as the title; Audible B0D4W3331P and Hardcover 'Enemy A(n)t the Gates') and the rename's safe()
(': ' -> ' - ', a glued ':' -> '-', '/ ? * ...' -> '_'). Same recording only, lock_title respected; '[]' alone needs no folder evidence.
Real book step (process_queue, DRY_RUN) as in r107. Fails on 419e4d1, passes with the patch."""
import json, os, sqlite3, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A
import abs_series as B

HOST = 'api.audible.com'
LIB = 'L108'
S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]


class _Resp:
    def __init__(self, code, data): self.status_code, self._d, self.text = code, data, json.dumps(data)
    def json(self): return self._d


class _FakeABS:
    def __init__(self, items): self.items = items
    def get(self, url, params=None, timeout=None, **kw):
        iid = url.rstrip('/').split('/')[-1]
        return _Resp(200, self.items[iid]) if '/api/items/' in url and iid in self.items else _Resp(404, {})
    def patch(self, url, json=None, timeout=None, **kw): return _Resp(200, {})
    def post(self, *a, **k): return _Resp(404, {})


def _offline(self, method, url, **kw):
    r = requests.Response(); r.url = url; r.status_code, r._content = 404, b'{}'
    return r


def _product(asin, title, sub, series, num, minutes=900, author='A. Writer', narrator='Some Reader'):
    p = {'asin': asin, 'title': title, 'authors': [{'name': author}], 'narrators': [{'name': narrator}], 'runtime_length_min': minutes,
         'language': 'english', 'publisher_name': 'Podium Audio', 'release_date': '2023-11-21', 'rating': {},
         'series': [{'title': series, 'sequence': num, 'asin': 'S' + asin}]}
    if sub: p['subtitle'] = sub
    return p


def _siblings(series, vols, author='A. Writer'):
    """vols = [(num, library title, library subtitle, Audible title, Audible subtitle)] -> SERIES_BOOKS (listing) + SOURCE_STATE."""
    A.SERIES_BOOKS.clear()
    for i, t, s, at, asub in vols:
        A.note_listing_item(LIB, {'id': f'sib-{series}-{i}', 'relPath': f'{author}/{series}/{i:02d} - {t}', 'media': {'duration': 54000, 'metadata': {
            'title': t, 'subtitle': s, 'authorName': author, 'seriesName': f'{series} #{i}', 'language': 'English', 'asin': f'B0SIB{i:05d}'}}})
        A.SOURCE_STATE[f'{LIB}_sib-{series}-{i}'] = {'aud': {'title_raw': at, 'subtitle_raw': asub}}


_N = [0]


def run_book(title, sub, series, num, product, author="A. Writer", narrator="Some Reader", minutes=None, recent=False, tags=None, rel=None):
    """One library book through process_queue (DRY_RUN). Returns [(source, updates)] of every abs_update call."""
    _N[0] += 1; iid = f"r108-{_N[0]}"
    md = {'title': title, 'subtitle': sub, 'authors': [{'name': author}], 'narrators': [narrator], 'asin': product['asin'], 'genres': [],
          'publisher': 'Podium Audio', 'publishedYear': '2023', 'description': '', 'isbn': None, 'language': 'English', 'explicit': False,
          'abridged': False, 'series': [{'id': 's1', 'name': series, 'sequence': num}]}
    item = {'id': iid, 'libraryId': LIB, 'relPath': rel or f'{author}/{series}/{num} - {title} {{{narrator}}}', 'path': '/books/x', 'mediaType': 'book', 'tags': list(tags or []),
            'addedAt': (time.time() - (2 if recent else 400) * 86400) * 1000,
            'media': {'metadata': md, 'duration': (minutes or product['runtime_length_min']) * 60, 'tags': list(tags or []), 'audioFiles': [], 'chapters': [], 'coverPath': None}}
    calls, orig = [], A.abs_update
    saved = (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
             requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep)

    def rec(iid_, key, title_, updates, old_meta, source, *a, **k):
        calls.append((source, dict(updates or {})))
        return orig(iid_, key, title_, updates, old_meta, source, *a, **k)
    try:
        A.abs_session, A.DRY_RUN, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.HARDCOVER_ENABLED = _FakeABS({iid: item}), True, False, True, False
        A.aud_prefetch = lambda items: None; A.hc_prefetch = lambda keys: None
        A.throttle = lambda *a, **k: None; A.BASE_SLEEP = 0; time.sleep = lambda *a, **k: None  # the replacement search (runtime off) is offline
        requests.sessions.Session.request = _offline
        A.abs_update = rec
        A.AUD_PREFETCH[(HOST, product['asin'])] = product
        A.process_queue([{'id': iid, '_lib': LIB, 'media': item['media']}], {}, {}, {})
    finally:
        A.abs_update = orig
        (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
         requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep) = saved
    return calls


def last(calls, field):
    vals = [u[field] for _, u in calls if field in u]
    return vals[-1] if vals else None


def test_f612_folder_safe_form():
    f = A.folder_safe612
    assert f('Enemy A(n)t the Gates') == f('Enemy A[n]t the Gates') == 'Enemy A(n)t the Gates'
    assert f('Re:Born') == f('Re-Born') == 'Re-Born'
    assert f('AC/DC: The Story') == f('AC_DC - The Story') == 'AC_DC - The Story'
    assert f('Who Goes There?') == f('Who Goes There_')
    assert f('Feet of Clay') != f('Feet Of Clay') and f('Armour') != f('Armor')  # case and words still count


def test_f612_folder_title_spelling_rule():
    fts = A.folder_title_spelling
    it = lambda t: {'relPath': f'RinoZ/Chrysalis/05 - {t} {{Jeff Hays, Annie Ellicott}}'}
    assert fts('Enemy A[n]t the Gates', 'Enemy A(n)t the Gates', 'Chrysalis 5', it('Enemy A[n]t the Gates'), S(('Chrysalis', '5'))) == 'Enemy A(n)t the Gates'
    # '[]' for '()' alone: also when the folder was renamed since / without the item
    assert fts('Enemy A[n]t the Gates', 'Enemy A(n)t the Gates (Unabridged)', None, it('Something Else')) == 'Enemy A(n)t the Gates'
    assert fts('Enemy A[n]t the Gates', 'Enemy A(n)t the Gates', None, None) == 'Enemy A(n)t the Gates'
    assert fts('Dragon Day [Binaural]', 'Dragon Day (Binaural)', None, None) == 'Dragon Day (Binaural)'
    # the rename's replacements (folder evidence needed as for F410)
    assert fts('Re-Born', 'Re:Born', None, it('Re-Born')) == 'Re:Born'
    assert fts('AC_DC - The Story', 'AC/DC: The Story', None, it('AC_DC - The Story')) == 'AC/DC: The Story'
    assert fts('Re-Born', 'Re:Born', None, it('Other Folder')) is None
    # stays: other words, the same spelling, real brackets of the title ('[Traveling] Merchant Crab' = Audible's), case
    assert fts('Enemy A[n]t at the Gates', 'Enemy A(n)t the Gates', None, it('Enemy A[n]t at the Gates')) is None
    assert fts('Enemy A(n)t the Gates', 'Enemy A(n)t the Gates', None, it('Enemy A(n)t the Gates')) is None
    assert fts('[Traveling] Merchant Crab (Book 2)', '[Traveling] Merchant Crab (Book 2): A LitRPG Adventure', 'A LitRPG Adventure',
               it('[Traveling] Merchant Crab (Book 2)')) is None
    assert fts('Enemy a[n]t the gates', 'Enemy A(n)t the Gates', None, None) is None


def test_f612_real_book_step():
    A.SERIES_BOOKS.clear()
    p = _product('B0D4W3331P', 'Enemy A(n)t the Gates', 'Chrysalis 5', 'Chrysalis', '5', minutes=1249, author='RinoZ', narrator='Jeff Hays')
    c = run_book('Enemy A[n]t the Gates', None, 'Chrysalis', '5', p, author='RinoZ', narrator='Jeff Hays')
    assert last(c, 'title') == 'Enemy A(n)t the Gates', c
    # stable: the next run leaves the title (the folder keeps its '[n]')
    c = run_book('Enemy A(n)t the Gates', None, 'Chrysalis', '5', p, author='RinoZ', narrator='Jeff Hays',
                 rel='RinoZ/Chrysalis/05 - Enemy A[n]t the Gates {Jeff Hays}')
    assert last(c, 'title') is None, c
    # renamed folder: '[]' alone still goes
    c = run_book('Enemy A[n]t the Gates', None, 'Chrysalis', '5', p, author='RinoZ', narrator='Jeff Hays', rel='RinoZ/Chrysalis/05 - Chrysalis 5 {Jeff Hays}')
    assert last(c, 'title') == 'Enemy A(n)t the Gates', c
    # lock_title / another recording (runtime 5 h vs 21 h): no change
    c = run_book('Enemy A[n]t the Gates', None, 'Chrysalis', '5', p, author='RinoZ', narrator='Jeff Hays', tags=['lock_title'])
    assert last(c, 'title') is None, c
    c = run_book('Enemy A[n]t the Gates', None, 'Chrysalis', '5', p, author='RinoZ', narrator='Jeff Hays', minutes=300)
    assert last(c, 'title') is None, c
    # the rename's ':' -> '-'
    p = _product('B0REBORN01', 'Re:Born', None, 'Reborn Saga', '2', minutes=700)
    c = run_book('Re-Born', None, 'Reborn Saga', '2', p)
    assert last(c, 'title') == 'Re:Born', c
