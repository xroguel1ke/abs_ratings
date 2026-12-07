"""Round 101 (run fl1-r6-20261207, 2026-12-07): F588 - F586 (an empty subtitle takes Audible's genre tagline the series' other volumes
carry) was simulated offline for 32 library books, but the live ONLY_ITEMS run applied it only where the tagline is no marketing tail
('A LitRPG Progression Fantasy', Battlemaster). 19 books ('The Primal Hunter 7', 'Mage Tank 3', 'Beware of Chicken 2' ...) logged
'No metadata updates necessary': F586 set 'A LitRPG Adventure', then the F170 marketing drop for a subtitle this run adds
(marketing_subtitle) took it back and the log line with it. The offline simulation re-implemented F586 without that later step.
Fix: F170 keeps a genre tagline the series' other volumes carry; the F586 decision is one function (genre_tagline586) used by the
book step and the audit / impact tool. Real book step (process_queue, DRY_RUN) against a fake ABS + in-memory Audible product; the
siblings come from listing items through note_listing_item, as in a live single-book run. Fails on 1545ddf, passes with the patch."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L101'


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


def _product(asin, title, sub, series, num, minutes=900, author='Zogarth', narrator='Travis Baldree'):
    p = {'asin': asin, 'title': title, 'authors': [{'name': author}], 'narrators': [{'name': narrator}], 'runtime_length_min': minutes,
         'language': 'english', 'publisher_name': 'Podium Audio', 'release_date': '2023-11-21', 'rating': {},
         'series': [{'title': series, 'sequence': num, 'asin': 'S' + asin}]}
    if sub: p['subtitle'] = sub
    return p


def _siblings(series, subs, author='Zogarth'):
    """The listing (minified items) of the series' other volumes -> SERIES_BOOKS through note_listing_item, like run_libraries."""
    A.SERIES_BOOKS.clear()
    for i, s in subs:
        A.note_listing_item(LIB, {'id': f'sib-{series}-{i}', 'relPath': f'{author}/{series}/{i:02d} - {series} {i}', 'media': {'duration': 54000, 'metadata': {
            'title': f'{series} {i}', 'subtitle': s, 'authorName': author, 'seriesName': f'{series} #{i}', 'language': 'English', 'asin': f'B0SIB{i:05d}'}}})


_N = [0]


def run_book(title, sub, series, num, product, author='Zogarth', narrator='Travis Baldree', new=False):
    """One library book through process_queue (DRY_RUN). Returns [(source, updates)] of every abs_update call."""
    _N[0] += 1; iid = f"r101-{_N[0]}"
    md = {'title': title, 'subtitle': sub, 'authors': [{'name': author}], 'narrators': [narrator], 'asin': product['asin'], 'genres': [],
          'publisher': 'Podium Audio', 'publishedYear': '2023', 'description': '', 'isbn': None, 'language': 'English', 'explicit': False,
          'abridged': False, 'series': [{'id': 's1', 'name': series, 'sequence': num}]}
    item = {'id': iid, 'libraryId': LIB, 'relPath': f'{author}/{series}/{num} - {title} {{{narrator}}}', 'path': '/books/x', 'mediaType': 'book', 'tags': [],
            'addedAt': (time.time() - (3600 if new else 400 * 86400)) * 1000,
            'media': {'metadata': md, 'duration': product['runtime_length_min'] * 60, 'tags': [], 'audioFiles': [], 'chapters': [], 'coverPath': None}}
    calls, orig = [], A.abs_update
    saved = (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
             requests.sessions.Session.request)

    def rec(iid_, key, title_, updates, old_meta, source, *a, **k):
        calls.append((source, dict(updates or {})))
        return orig(iid_, key, title_, updates, old_meta, source, *a, **k)
    try:
        A.abs_session, A.DRY_RUN, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.HARDCOVER_ENABLED = _FakeABS({iid: item}), True, False, True, False
        A.aud_prefetch = lambda items: None; A.hc_prefetch = lambda keys: None
        requests.sessions.Session.request = _offline
        A.abs_update = rec
        A.AUD_PREFETCH[(HOST, product['asin'])] = product
        A.process_queue([{'id': iid, '_lib': LIB, 'media': item['media']}], {}, {}, {})
    finally:
        A.abs_update = orig
        (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
         requests.sessions.Session.request) = saved
    return calls


def last(calls, field):
    vals = [u[field] for _, u in calls if field in u]
    return vals[-1] if vals else None


PH = [(i, 'A LitRPG Adventure') for i in (1, 2, 3, 4, 8, 9, 10, 11, 12, 13, 14)] + [(5, ''), (6, ''), (15, '')]


def test_f588_primal_hunter_7_tagline_in_audibles_title():
    """The live case: Audible 'The Primal Hunter 7 - A LitRPG Adventure' + subtitle 'Book Seven', 11 of 14 siblings carry the tagline."""
    _siblings('The Primal Hunter', PH)
    p = _product('B0CLNJQQD7', 'The Primal Hunter 7 - A LitRPG Adventure', 'Book Seven', 'The Primal Hunter', '7', minutes=1069)
    c = run_book('The Primal Hunter 7', None, 'The Primal Hunter', '7', p)
    assert last(c, 'subtitle') == 'A LitRPG Adventure', c
    assert last(c, 'title') in (None, 'The Primal Hunter 7'), c
    # the next run: the subtitle is there now - nothing changes (no ping-pong with the marketing drop)
    c = run_book('The Primal Hunter 7', 'A LitRPG Adventure', 'The Primal Hunter', '7', p)
    assert last(c, 'subtitle') is None, c


def test_f588_tagline_in_audibles_subtitle_field():
    """Mage Tank 3 / Primal Hunter 15 / Defiance of the Fall 17: the marketing-word tagline in Audible's subtitle field."""
    _siblings('Mage Tank', [(1, 'A LitRPG Adventure'), (2, 'A LitRPG Adventure')], author='Cornman')
    p = _product('B0MAGE0003', 'Mage Tank 3', 'A LitRPG Adventure', 'Mage Tank', '3', author='Cornman', narrator='Jeff Hays')
    c = run_book('Mage Tank 3', None, 'Mage Tank', '3', p, author='Cornman', narrator='Jeff Hays')
    assert last(c, 'subtitle') == 'A LitRPG Adventure', c
    # 'A Xianxia Cultivation Novel' (Beware of Chicken 2) is a marketing tail too
    _siblings('Beware of Chicken', [(1, 'A Xianxia Cultivation Novel'), (4, 'A Xianxia Cultivation Novel')], author='Casualfarmer')
    p = _product('B0BOC00002', 'Beware of Chicken 2: A Xianxia Cultivation Novel', 'Book 2', 'Beware of Chicken', '2', author='Casualfarmer', narrator='Mark Boyett')
    c = run_book('Beware of Chicken 2', None, 'Beware of Chicken', '2', p, author='Casualfarmer', narrator='Mark Boyett')
    assert last(c, 'subtitle') == 'A Xianxia Cultivation Novel', c


def test_f588_guards_unchanged():
    # siblings without the tagline (1 of 3): the marketing tail stays out, as before
    _siblings('Mage Tank', [(1, 'A LitRPG Adventure'), (2, ''), (4, '')], author='Cornman')
    p = _product('B0MAGE0003', 'Mage Tank 3', 'A LitRPG Adventure', 'Mage Tank', '3', author='Cornman', narrator='Jeff Hays')
    c = run_book('Mage Tank 3', None, 'Mage Tank', '3', p, author='Cornman', narrator='Jeff Hays')
    assert not last(c, 'subtitle'), c
    # a NEW import without sibling support: F170 still drops the marketing tail
    c = run_book('Mage Tank 3', None, 'Mage Tank', '3', p, author='Cornman', narrator='Jeff Hays', new=True)
    assert not last(c, 'subtitle'), c
    # the non-marketing tagline (Battlemaster 'A LitRPG Progression Fantasy') as before
    _siblings('Battlemaster', [(1, 'A LitRPG Progression Fantasy'), (2, 'A LitRPG Progression Fantasy')], author='X Author')
    p = _product('B0CR4KVCDQ', 'Battlemaster 3', 'A LitRPG Progression Fantasy', 'Battlemaster', '3', author='X Author', narrator='Y Reader')
    c = run_book('Battlemaster 3', None, 'Battlemaster', '3', p, author='X Author', narrator='Y Reader')
    assert last(c, 'subtitle') == 'A LitRPG Progression Fantasy', c


def test_f588_one_decision_for_book_step_and_audit():
    _siblings('The Primal Hunter', PH)
    key = f'{LIB}_ph7'
    ser = [{'name': 'The Primal Hunter', 'sequence': '7'}]
    assert A.genre_tagline586(LIB, key, ser, 'The Primal Hunter 7', 'The Primal Hunter 7 - A LitRPG Adventure', 'Book Seven', 'English') == 'A LitRPG Adventure'
    assert A.genre_tagline586(LIB, key, ser, 'Another Title', 'The Primal Hunter 7 - A LitRPG Adventure', 'Book Seven', 'English') is None
    assert A.genre_tagline586(LIB, key, ser, 'The Primal Hunter 7', 'The Primal Hunter 7', 'A Progression Fantasy', 'English') is None
    assert A.genre_tagline586(LIB, key, ser, 'The Primal Hunter 7', 'The Primal Hunter 7', 'A Novel', 'English') is None
    src = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert src.count('genre_tagline586(lib_id, key, ser_now') == 1 and 'keep586_' in src
    aud = open(os.path.join(os.path.dirname(__file__), '..', 'tools', 'field_audit_titles.py'), encoding='utf-8').read()
    assert 'A.genre_tagline586' in aud


def test_f588_audit_reads_same_recording_like_the_book_step():
    """The audit flags what the book step writes: Beware of Chicken 3 (file 13 min off Audible's) is no F586 case."""
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
    import field_audit_titles as F
    base = {'aud_series': [], 'aud_domain': 'com', 'tags': set(), 'language': 'English', 'narrators': ['Travis Baldree'], 'aud_narr': ['Travis Baldree']}
    sib = [{**base, 'key': f'L_b{i}', 'title': f'Beware of Chicken {i}', 'subtitle': 'A Xianxia Cultivation Novel', 'aud_title': f'Beware of Chicken {i}', 'aud_sub': '',
            'duration': 60000, 'aud_rt': 60000, 'series': [{'id': 'bc', 'name': 'Beware of Chicken', 'sequence': str(i)}]} for i in (1, 4, 5)]
    mk = lambda k, i, dur: {**base, 'key': k, 'title': f'Beware of Chicken {i}', 'subtitle': '', 'aud_title': f'Beware of Chicken {i}: A Xianxia Cultivation Novel',
                            'aud_sub': f'Book {i}', 'duration': dur, 'aud_rt': 71160, 'series': [{'id': 'bc', 'name': 'Beware of Chicken', 'sequence': str(i)}]}
    books = sib + [mk('L_b2', 2, 71100), mk('L_b3', 3, 70373)]
    for bk in books: bk['folder'] = bk['title']
    F.audit(books)
    fl = lambda k: {f['flag'] for f in next(b for b in books if b['key'] == k)['flags']}
    assert 'sub_missing_genre_tagline' in fl('L_b2')
    assert 'sub_missing_genre_tagline' not in fl('L_b3')  # 13 min off: not the same recording, the book step leaves it too
