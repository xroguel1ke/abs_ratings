"""Round 106 (field loop titles round 12, 2026-12-07): F608 a pack whose own series entry has NO number - an own-series RANGE label in the
subtitle goes ('Die Chroniken von Waldsee Trilogie 1-3' on 'Die Chroniken von Waldsee' without a number; also '..., Band 1-3', 'Bände 1
bis 3', '<series> Saga, Books 1 to 3'); a range naming another series, a bare 'Books 1-3' and a reversed range stay. F609 the genre words'
own spelling inside a genre tagline ('A litRPG Saga' -> 'A LitRPG Saga', 'A LitRPG/Gamelit Adventure' -> 'A LitRPG/GameLit Adventure').
Real book step (process_queue, DRY_RUN) as in r105. Fails on f3dfcab, passes with the patch."""
import json, os, sqlite3, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A
import abs_series as B

HOST = 'api.audible.com'
LIB = 'L106'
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


def run_book(title, sub, series, num, product, author='A. Writer', narrator='Some Reader', minutes=None):
    """One library book through process_queue (DRY_RUN). Returns [(source, updates)] of every abs_update call."""
    _N[0] += 1; iid = f"r106-{_N[0]}"
    md = {'title': title, 'subtitle': sub, 'authors': [{'name': author}], 'narrators': [narrator], 'asin': product['asin'], 'genres': [],
          'publisher': 'Podium Audio', 'publishedYear': '2023', 'description': '', 'isbn': None, 'language': 'English', 'explicit': False,
          'abridged': False, 'series': [{'id': 's1', 'name': series, 'sequence': num}]}
    item = {'id': iid, 'libraryId': LIB, 'relPath': f'{author}/{series}/{num} - {title} {{{narrator}}}', 'path': '/books/x', 'mediaType': 'book', 'tags': [],
            'addedAt': (time.time() - 400 * 86400) * 1000,
            'media': {'metadata': md, 'duration': (minutes or product['runtime_length_min']) * 60, 'tags': [], 'audioFiles': [], 'chapters': [], 'coverPath': None}}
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



def test_f608_own_range_label_on_pack_without_number():
    W = 'Die Chroniken von Waldsee'
    A.SERIES_BOOKS.clear()
    t = 'Dämonenblut / Nachtfeuer / Perlmond'
    p = _product('B0WALD0001', t, 'Die Chroniken von Waldsee Trilogie 1-3', W, None, minutes=2400, author='Ein Autor')
    p['language'] = 'german'
    c = run_book(t, 'Die Chroniken von Waldsee Trilogie 1-3', W, None, p, author='Ein Autor')
    assert last(c, 'subtitle') == '', c
    assert last(c, 'title') is None, c
    c = run_book(t, '', W, None, p, author='Ein Autor')
    assert not last(c, 'subtitle'), c  # stable: the label does not come back
    cl = lambda sub, *ser: B.clean_series_label_subtitle(sub, S(*ser), 'German')
    for sub in ('Die Chroniken von Waldsee Trilogie 1-3', 'Die Chroniken von Waldsee, Band 1-3', 'Die Chroniken von Waldsee: Bände 1 bis 3',
                'Die Chroniken von Waldsee 1-3', 'Die Chroniken von Waldsee Reihe, Teil 1-3'):
        assert cl(sub, (W, None)) == '', sub
        assert cl(sub, (W, '')) == '', sub
    assert B.clean_series_label_subtitle('Stormlight Saga, Books 1 to 3', S(('Stormlight', None)), 'English') == ''
    assert B.clean_series_label_subtitle('The Waldsee Trilogy 1-3', S(('The Waldsee Trilogy', None)), 'English') == ''
    # stays: another series' name, no name, a reversed range, a numbered entry with another number (F577's case)
    assert cl('Die Chroniken von Narnia Trilogie 1-3', (W, None)) == 'Die Chroniken von Narnia Trilogie 1-3'
    assert cl('Books 1-3', (W, None)) == 'Books 1-3'
    assert cl('Die Chroniken von Waldsee Trilogie 3-1', (W, None)) == 'Die Chroniken von Waldsee Trilogie 3-1'
    assert cl('Die Chroniken von Waldsee Trilogie 1-3', (W, '2')) == 'Die Chroniken von Waldsee Trilogie 1-3'
    assert cl('Die Chroniken von Narnia Trilogie 1-3', (W, None), ('Die Chroniken von Narnia', '1')) == 'Die Chroniken von Narnia Trilogie 1-3'
    assert B.own_range_label608('Die Chroniken von Waldsee Trilogie 1-3', S((W, '1-3'))) is False  # F577 decides a numbered entry


def test_f609_tagline_genre_word_spelling():
    tc = B.tagline_case609
    assert tc('A litRPG Saga') == 'A LitRPG Saga'
    assert tc('A LitRPG/Gamelit Adventure') == 'A LitRPG/GameLit Adventure'
    assert tc('A LITRPG Adventure') == 'A LitRPG Adventure'
    assert tc('A gamelit Comedy Adventure') == 'A GameLit Comedy Adventure'
    for same in ('A LitRPG Adventure', 'A GameLit/LitRPG Adventure', 'litRPG Saga', 'The litrpg Club', 'Litrpgs and more', None, ''):
        assert tc(same) == same, same  # only taglines ('A / An ...'), already right or no tagline
    A.SERIES_BOOKS.clear()
    p = _product('B0BEAST001', 'Mark of the Founder: A litRPG Saga', 'Beastborne, Book 1', 'Beastborne', '1')
    c = run_book('Mark of the Founder', 'A litRPG Saga', 'Beastborne', '1', p)
    assert last(c, 'subtitle') == 'A LitRPG Saga', c
    c = run_book('Mark of the Founder', 'A LitRPG Saga', 'Beastborne', '1', p)
    assert last(c, 'subtitle') is None, c  # stable
    p = _product('B0DCC00001', 'Dungeon Crawler Carl', 'A LitRPG/Gamelit Adventure', 'Dungeon Crawler Carl', '1')
    c = run_book('Dungeon Crawler Carl', 'A LitRPG/Gamelit Adventure', 'Dungeon Crawler Carl', '1', p)
    assert last(c, 'subtitle') == 'A LitRPG/GameLit Adventure', c
    # F586 fill: the series' tagline in another spelling is written in the genre words' own spelling
    _siblings('Rogue Dungeon', [(1, 'Rogue Dungeon', 'A litRPG Adventure', 'Rogue Dungeon', 'A litRPG Adventure'),
                                (2, 'Civil War', 'A litRPG Adventure', 'Civil War', 'A litRPG Adventure')])
    p = _product('B0ROGUE005', 'Dungeon Duel', 'A litRPG Adventure', 'Rogue Dungeon', '5')
    c = run_book('Dungeon Duel', '', 'Rogue Dungeon', '5', p)
    assert last(c, 'subtitle') == 'A LitRPG Adventure', c
