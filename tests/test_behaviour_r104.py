"""Round 104 (field loop titles round 10, 2026-12-07): F598 Audible's '<universe>: <own series>, Book N' with a universe of SEVERAL words
('Forgotten Realms: War of the Spider Queen, Book 2' on "R.A. Salvatore's War of the Spider Queen" #2) is the own label -> no subtitle;
F578 only took a one-word universe ('Warformed: Stormweaver, Book 2'), and the series name with the author's possessive in front was no
own name of the label. Sub-series labels of another series stay (Drizzt: 'Forgotten Realms: Transitions, Book 1' on Legend of Drizzt #20,
'Legend of Drizzt: Paths of Darkness, Book 2'), real subtitles in front of the own label stay ('Dragonlady of Pern', 'The Epic Novel of
Modern Hong Kong'), F594 (sub-series label fill) unchanged. Real book step (process_queue, DRY_RUN) as in r103. Fails on 2d08a3f, passes
with the patch."""
import json, os, sqlite3, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A
import abs_series as B

HOST = 'api.audible.com'
LIB = 'L104'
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
    _N[0] += 1; iid = f"r104-{_N[0]}"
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


WSQ = "R.A. Salvatore's War of the Spider Queen"
WSQ_T = ['Dissolution', 'Insurrection', 'Condemnation', 'Extinction', 'Annihilation', 'Resurrection']


def _wsq(cur):
    _siblings(WSQ, [(i, t, '' if i in (1, cur) else f'Forgotten Realms: War of the Spider Queen, Book {i}', t,
                     f'Forgotten Realms: War of the Spider Queen, Book {i}') for i, t in enumerate(WSQ_T, 1) if i != cur], author='R. A. Salvatore')


def test_f598_multiword_universe_before_own_series_label_goes():
    for n in (2, 6):
        _wsq(n)
        sub = f'Forgotten Realms: War of the Spider Queen, Book {n}'
        p = _product(f'B00WSQ000{n}', WSQ_T[n - 1], sub, WSQ, str(n), author='R. A. Salvatore')
        c = run_book(WSQ_T[n - 1], sub, WSQ, str(n), p, author='R. A. Salvatore')
        assert last(c, 'subtitle') == '', c
        # the next run: nothing brings it back (no F594 sub-series fill, Audible's subtitle is the own label)
        c = run_book(WSQ_T[n - 1], '', WSQ, str(n), p, author='R. A. Salvatore')
        assert not last(c, 'subtitle'), c


def test_f598_drizzt_subseries_labels_stay():
    vols = [(21, 'The Pirate King', 'Forgotten Realms: Transitions, Book 2'), (22, 'The Ghost King', 'Forgotten Realms: Transitions, Book 3'),
            (11, 'The Silent Blade', 'Legend of Drizzt: Paths of Darkness, Book 1'), (13, 'Sea of Swords', 'Legend of Drizzt: Paths of Darkness, Book 3'),
            (15, 'Promise of the Witch-King', 'Forgotten Realms: The Sellswords, Book 2')]
    _siblings('Legend of Drizzt', [(i, t, s, t, s) for i, t, s in vols], author='R. A. Salvatore')
    for t, sub, num in (('The Orc King', 'Forgotten Realms: Transitions, Book 1', '20'), ('The Spine of the World', 'Legend of Drizzt: Paths of Darkness, Book 2', '12'),
                        ('Servant of the Shard', 'Forgotten Realms: The Sellswords, Book 1', '14')):
        p = _product(f'B0DRZ000{num}', t, sub, 'Legend of Drizzt', num, author='R. A. Salvatore')
        c = run_book(t, sub, 'Legend of Drizzt', num, p, author='R. A. Salvatore')
        assert last(c, 'subtitle') is None, (t, c)


def test_f598_rule_and_guards():
    cl = lambda sub, *ser: B.clean_series_label_subtitle(sub, S(*ser), 'English')
    assert cl('Forgotten Realms: War of the Spider Queen, Book 2', (WSQ, '2')) == ''
    assert cl('Star Wars: Thrawn, Book 2', ('Thrawn', '2')) == ''
    assert cl('Dungeons & Dragons: Dragonlance Chronicles, Book 1', ('Dragonlance Chronicles', '1')) == ''
    assert cl("Warhammer 40,000: Gaunt's Ghosts, Book 5", ("Gaunt's Ghosts", '5')) == ''
    assert cl('Warformed: Stormweaver, Book 2', ('Stormweaver Series', '2')) == ''  # F578 as before
    # not the own number / not the own series / a sub-series of the ABS series: stays
    assert cl('Forgotten Realms: War of the Spider Queen, Book 3', (WSQ, '2')) == 'Forgotten Realms: War of the Spider Queen, Book 3'
    assert cl('Forgotten Realms: Transitions, Book 1', ('Legend of Drizzt', '20')) == 'Forgotten Realms: Transitions, Book 1'
    assert cl('Forgotten Realms: The Sellswords, Book 1', ('Legend of Drizzt', '14')) == 'Forgotten Realms: The Sellswords, Book 1'
    assert cl('Legend of Drizzt: Paths of Darkness, Book 2', ('Legend of Drizzt', '12')) == 'Legend of Drizzt: Paths of Darkness, Book 2'
    # a real subtitle in front of the own label: the subtitle (F568 as before)
    assert cl('Dragonlady of Pern: Dragonriders of Pern, Book 7', ('Pern', '7')) == 'Dragonlady of Pern'
    assert cl('The Epic Novel of Modern Hong Kong: The Asian Saga, Book 5', ('The Asian Saga', '5')) == 'The Epic Novel of Modern Hong Kong'
    assert cl('Dragonlady: Of Pern - Book 7', ('Pern', '7')) == 'Dragonlady: Of Pern - Book 7'  # no ', Book N' form
    u = lambda sub, *ser: B.universe_own_label598(sub, S(*ser))
    assert not u('Book 2: War of the Spider Queen, Book 2', (WSQ, '2'))
    assert not u('Forgotten Realms: Spider Queen, Book 2', (WSQ, '2'))  # only the full name without the possessive
    assert not u("Forgotten Realms: Ghosts, Book 5", ("Gaunt's Ghosts", '5'))  # one-word possessive is part of the name
    assert not u('Forgotten Realms: War of the Spider Queen 2', (WSQ, '2'))  # no label word
    assert not u('Warrior Cats, Staffel 9: Wolken im Wandel, Band 2', ('Wolken im Wandel', '2'))  # a label in the head (synthetic batch 27)
    assert u('Forgotten Realms: The Avatar, Book 1', ('The Avatar Series', '1'))  # was 'Forgotten Realms' (synthetic batch 29)
