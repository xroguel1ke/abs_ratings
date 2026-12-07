"""Round 107 (field loop titles round 13, 2026-12-07): F610 the kind-of-book subtitle drop ('A Novel', 'Roman' - RE_GENERIC_SUBTITLE,
user 2026-11-28) also when the book has no usable Audible product this run (runtime off, other book, other language: the F84 branch
only ran the label cleaner - 'A Novel' stayed on such a book while the Audible branch dropped it on The Outsider). F611 the own series'
label in brackets behind ANOTHER series' label goes ('Light of Terra, Book 4 (The Duchy of Terra, Book 1)' on The Duchy of Terra #4 ->
'Light of Terra, Book 4', like 'Shadow of Terra, Book 1' on #7) and the label in front stays (no recent-book label drop).
Real book step (process_queue, DRY_RUN) as in r106. Fails on 9a36b45, passes with the patch."""
import json, os, sqlite3, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A
import abs_series as B

HOST = 'api.audible.com'
LIB = 'L107'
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


def run_book(title, sub, series, num, product, author='A. Writer', narrator='Some Reader', minutes=None, recent=False, tags=None):
    """One library book through process_queue (DRY_RUN). Returns [(source, updates)] of every abs_update call."""
    _N[0] += 1; iid = f"r107-{_N[0]}"
    md = {'title': title, 'subtitle': sub, 'authors': [{'name': author}], 'narrators': [narrator], 'asin': product['asin'], 'genres': [],
          'publisher': 'Podium Audio', 'publishedYear': '2023', 'description': '', 'isbn': None, 'language': 'English', 'explicit': False,
          'abridged': False, 'series': [{'id': 's1', 'name': series, 'sequence': num}]}
    item = {'id': iid, 'libraryId': LIB, 'relPath': f'{author}/{series}/{num} - {title} {{{narrator}}}', 'path': '/books/x', 'mediaType': 'book', 'tags': list(tags or []),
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


def test_f610_generic_subtitle_without_usable_audible_product():
    A.SERIES_BOOKS.clear()
    # Audible's product is another recording (runtime 15 h vs the file's 5 h): no Audible metadata this run, the F84 branch decides
    p = _product('B0FLINCH01', 'Never Flinch', 'A Novel', 'Holly Gibney', '4', minutes=900, author='Stephen King')
    for sub in ('A Novel', 'A Thriller', 'Roman', 'Ein Roman', 'A Novella.'):
        c = run_book('Never Flinch', sub, 'Holly Gibney', '4', p, author='Stephen King', minutes=300)
        assert last(c, 'subtitle') == '', (sub, c)
    # the label cleaner still runs first: 'A Novel (Holly Gibney, Book 4)' -> 'A Novel' -> ''
    c = run_book('Never Flinch', 'A Novel (Holly Gibney, Book 4)', 'Holly Gibney', '4', p, author='Stephen King', minutes=300)
    assert last(c, 'subtitle') == '', c
    # a real subtitle / a memoir line stay (only the generic rule's values)
    for keep in ('A Memoir of the Craft', 'A Novel of the Malazan World', 'The Lost Abhorsen'):
        c = run_book('Never Flinch', keep, 'Holly Gibney', '4', p, author='Stephen King', minutes=300)
        assert last(c, 'subtitle') is None, (keep, c)
    # the Audible branch as before (same recording)
    c = run_book('Never Flinch', 'A Novel', 'Holly Gibney', '4', p, author='Stephen King')
    assert last(c, 'subtitle') == '', c


def test_f611_bracketed_own_label_behind_other_series_label():
    bol = B.bracket_own_label611
    D = lambda n: S(('The Duchy of Terra', n))
    assert bol('Light of Terra, Book 4 (The Duchy of Terra, Book 1)', D('4')) == 'Light of Terra, Book 4'
    assert bol('Light of Terra, Book 6 (The Duchy of Terra, Book 3)', D('6')) == 'Light of Terra, Book 6'
    assert bol('Shadow of Terra, Book 1 (The Duchy of Terra, Book 7)', D('7')) == 'Shadow of Terra, Book 1'
    assert bol('Light of Terra, Book Four (Duchy of Terra, Book 1)', D('4')) == 'Light of Terra, Book Four'
    # stays: neither number is the own one, the bracket names another series, the front is the own series / no label / a tagline
    assert bol('Light of Terra, Book 2 (The Duchy of Terra, Book 1)', D('4')) is None
    assert bol('Light of Terra, Book 4 (Other Saga, Book 1)', D('4')) is None
    assert bol('The Duchy of Terra, Book 4 (Duchy of Terra, Book 4)', D('4')) is None
    assert bol('A Novel (The Duchy of Terra, Book 4)', D('4')) is None
    assert bol('A LitRPG Adventure (The Duchy of Terra, Book 4)', D('4')) is None
    assert bol('Light of Terra, Book 4', D('4')) is None
    assert bol('Light of Terra, Book 4 (The Duchy of Terra, Book 1)', S(('The Duchy of Terra', None))) is None
    # the real book step: a recent import (the recent-book label drop must not take the label in front)
    A.SERIES_BOOKS.clear()
    for n, t, sub in (('4', 'Darkness Beyond', 'Light of Terra, Book 4 (The Duchy of Terra, Book 1)'),
                      ('6', 'Imperium Defiant', 'Light of Terra, Book 6 (The Duchy of Terra, Book 3)')):
        p = _product(f'B0TERRA00{n}', t, sub, 'The Duchy of Terra', n, author='Glynn Stewart')
        c = run_book(t, sub, 'The Duchy of Terra', n, p, author='Glynn Stewart', recent=True)
        assert last(c, 'subtitle') == sub.split(' (')[0], c
        for recent in (True, False):  # stable: the label stays on the next run (Audible still carries the bracket form)
            c = run_book(t, sub.split(' (')[0], 'The Duchy of Terra', n, p, author='Glynn Stewart', recent=recent)
            assert last(c, 'subtitle') is None, (recent, c)
        c = run_book(t, sub, 'The Duchy of Terra', n, p, author='Glynn Stewart')
        assert last(c, 'subtitle') == sub.split(' (')[0], c
    # Shadow of Terra form (no bracket, another number) stays as before
    p = _product('B0TERRA008', 'Shadows of the Fall', 'Shadow of Terra, Book 2 (The Duchy of Terra, Book 8)', 'The Duchy of Terra', '8', author='Glynn Stewart')
    c = run_book('Shadows of the Fall', 'Shadow of Terra, Book 2', 'The Duchy of Terra', '8', p, author='Glynn Stewart', recent=True)
    assert last(c, 'subtitle') is None, c
    # a locked subtitle stays
    c = run_book('Darkness Beyond', 'Light of Terra, Book 4 (The Duchy of Terra, Book 1)', 'The Duchy of Terra', '4',
                 _product('B0TERRA004', 'Darkness Beyond', 'Light of Terra, Book 4 (The Duchy of Terra, Book 1)', 'The Duchy of Terra', '4'),
                 author='Glynn Stewart', tags=['lock_subtitle'])
    assert last(c, 'subtitle') is None, c
