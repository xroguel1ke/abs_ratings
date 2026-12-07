"""Round 102 (field loop titles round 8, confirmation round 6, 2026-12-07): F589 - F586 filled an empty subtitle with Audible's genre
tagline only when the series' OTHER library volumes already carry it, so a series where Audible has a tagline on (nearly) every volume
but no library volume carries one stayed empty for good (Dungeon Tour Guide, Dungeon Crafting 'A Dungeon Core Novel', Wraithwood
Botanist 'A LitRPG Apocalypse Adventure', The Ten Realms). Now also when Audible carries a genre tagline on most (>= half) of the series'
other volumes - each volume takes its OWN Audible tagline (own-series label in brackets cut, one spelling per series) and the F170
marketing drop keeps it (F588 lesson). F590: 'System Origin: A LitRPG Adventure (System Universe Book 9)' - the tail read skips a
bracketed own-series label. F591: 'Shift Omnibus Edition' -> 'Shift' (Omnibus / Special / Anniversary Edition at the title end).
Real book step (process_queue, DRY_RUN) as in r101. Fails on dc902b3, passes with the patch."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L102'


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
    _N[0] += 1; iid = f"r102-{_N[0]}"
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


def _siblings_aud(series, vols, author='Zogarth'):
    """Siblings with their Audible product in SOURCE_STATE: vols = [(num, library subtitle, Audible title, Audible subtitle)]."""
    _siblings(series, [(i, s) for i, s, _, _ in vols], author=author)
    for i, _, at, asub in vols:
        A.SOURCE_STATE[f'{LIB}_sib-{series}-{i}'] = {'aud': {'title_raw': at, 'subtitle_raw': asub}}


def test_f589_dungeon_tour_guide_tagline_in_audibles_title():
    """No library volume carries it, Audible has 'Dungeon Tour Guide N: A LitRPG Adventure' + 'Dungeon Tour Guide, Book N' on all."""
    _siblings_aud('Dungeon Tour Guide', [(1, '', 'Dungeon Tour Guide: A LitRPG Adventure', 'Dungeon Tour Guide, Book 1'),
                                         (3, '', 'Dungeon Tour Guide 3: A LitRPG Adventure', 'Dungeon Tour Guide, Book 3')], author='Bee Arbour')
    p = _product('B0DTG00002', 'Dungeon Tour Guide 2: A LitRPG Adventure', 'Dungeon Tour Guide, Book 2', 'Dungeon Tour Guide', '2', author='Bee Arbour')
    c = run_book('Dungeon Tour Guide 2', None, 'Dungeon Tour Guide', '2', p, author='Bee Arbour')
    assert last(c, 'subtitle') == 'A LitRPG Adventure', c
    assert last(c, 'title') in (None, 'Dungeon Tour Guide 2'), c
    c = run_book('Dungeon Tour Guide 2', 'A LitRPG Adventure', 'Dungeon Tour Guide', '2', p, author='Bee Arbour')
    assert last(c, 'subtitle') is None, c  # the next run: no ping-pong with the F170 marketing drop


def test_f589_bracketed_own_label_and_own_tagline_per_volume():
    """The Ten Realms: 1-3 'A Military Portal Fantasy LitRPG Series', 5-10 'A LitRPG Fantasy Series (The Ten Realms, Book N)' - each
    volume takes its own; 'series' in lower case takes the series' spelling."""
    vols = [(1, '', 'The Two Week Curse', 'A Military Portal Fantasy LitRPG Series'), (2, '', 'The Second Realm', 'A Military Portal Fantasy LitRPG Series'),
            (5, '', 'The Fifth Realm', 'A LitRPG Fantasy Series (The Ten Realms, Book 5)'), (6, '', 'Sixth Realm Part 1', 'A LitRPG Fantasy Series (The Ten Realms, Book 6)'),
            (11, '', 'The Ninth Realm', 'The Ten Realms, Book 11')]
    _siblings_aud('The Ten Realms', vols, author='Michael Chatfield')
    p = _product('B0TENR0003', 'The Third Realm', 'A Military Portal Fantasy LitRPG Series', 'The Ten Realms', '3', author='Michael Chatfield')
    c = run_book('The Third Realm', None, 'The Ten Realms', '3', p, author='Michael Chatfield')
    assert last(c, 'subtitle') == 'A Military Portal Fantasy LitRPG Series', c
    p = _product('B0TENR0009', 'The Seventh Realm, Part 2', 'A LitRPG Fantasy series (The Ten Realms, Book 9)', 'The Ten Realms', '9', author='Michael Chatfield')
    c = run_book('The Seventh Realm, Part 2', None, 'The Ten Realms', '9', p, author='Michael Chatfield')
    assert last(c, 'subtitle') == 'A LitRPG Fantasy Series', c
    # a volume whose Audible has no tagline stays empty
    p = _product('B0TENR0012', 'The Tenth Realm', 'The Ten Realms, Book 12', 'The Ten Realms', '12', author='Michael Chatfield')
    c = run_book('The Tenth Realm', None, 'The Ten Realms', '12', p, author='Michael Chatfield')
    assert not last(c, 'subtitle'), c


def test_f589_guards():
    ser = [{'name': 'Wraithwood Botanist', 'sequence': '3'}]
    # Audible's tagline on only 1 of 3 other volumes, no library volume carries it: nothing
    _siblings_aud('Wraithwood Botanist', [(1, '', 'Wraithwood Botanist', ''), (2, '', 'Wraithwood Botanist 2', 'A LitRPG Apocalypse Adventure'),
                                          (4, '', 'Wraithwood Botanist 4', '')], author='Vale')
    assert A.genre_tagline586(LIB, 'k3', ser, 'Wraithwood Botanist 3', 'Wraithwood Botanist 3', 'A LitRPG Apocalypse Adventure', 'English') is None
    _siblings_aud('Wraithwood Botanist', [(1, '', 'Wraithwood Botanist', 'A LitRPG Apocalypse Adventure'), (2, 'A LitRPG Apocalypse Adventure',
                                          'Wraithwood Botanist 2', 'A LitRPG Apocalypse Adventure'), (4, '', 'Wraithwood Botanist 4', 'A LitRPG Apocalypse Adventure')], author='Vale')
    assert A.genre_tagline586(LIB, 'k3', ser, 'Wraithwood Botanist 3', 'Wraithwood Botanist 3', 'A LitRPG Apocalypse Adventure', 'English') == 'A LitRPG Apocalypse Adventure'
    # an own-series tagline is none ('A Wraithwood Botanist Novel'), a kind-of-book line neither
    assert A.genre_tagline586(LIB, 'k3', ser, 'Wraithwood Botanist 3', 'Wraithwood Botanist 3', 'A Wraithwood Botanist Novel', 'English') is None
    assert A.genre_tagline586(LIB, 'k3', ser, 'Wraithwood Botanist 3', 'Wraithwood Botanist 3', 'A Novel', 'English') is None
    # the title tail only when the rest is the book's title
    assert A.genre_tagline586(LIB, 'k3', ser, 'Other Title', 'Wraithwood Botanist 3: A LitRPG Apocalypse Adventure', 'Wraithwood Botanist, Book 3', 'English') is None


def test_f590_tagline_before_bracketed_own_label():
    ser = [{'name': 'System Universe Series', 'sequence': '9'}]
    assert A.title_tagline579('System Origin: A LitRPG Adventure (System Universe Book 9)', ser) == ('System Origin', 'A LitRPG Adventure')
    assert A.title_tagline579('System Origin: A LitRPG Adventure (Another Saga Book 9)', ser) is None  # another series' label: as before
    assert A.own_label_bracket589('A LitRPG Progression Saga (The Fantasy World of Nordan)', [{'name': 'The Fantasy World of Nordan'}]) == 'A LitRPG Progression Saga'
    assert A.own_label_bracket589('A LitRPG Adventure (Book of the Dead 5)', [{'name': 'Book of the Dead'}]) == 'A LitRPG Adventure'
    assert A.own_label_bracket589('We Are Legion (We Are Bob)', [{'name': 'Bobiverse'}]) is None
    _siblings_aud('System Universe Series', [(i, 'A LitRPG Adventure', f'Vol {i}', 'A LitRPG Adventure') for i in (1, 2, 3, 4, 6, 7, 8)] + [(5, '', 'Vol 5', '')],
                  author='Alex Knight')
    p = _product('B0SYSU0009', 'System Origin: A LitRPG Adventure (System Universe Book 9)', None, 'System Universe Series', '9', author='Alex Knight')
    c = run_book('System Origin', None, 'System Universe Series', '9', p, author='Alex Knight')
    assert last(c, 'subtitle') == 'A LitRPG Adventure', c


def test_f591_edition_marker_without_brackets():
    assert A.title_edition580('Shift Omnibus Edition') == 'Shift'
    assert A.title_edition580('Mistborn: Special Edition') == 'Mistborn'
    assert A.title_edition580('What If? 10th Anniversary Edition') == 'What If?'
    assert A.title_edition580('Vainqueur the Dragon III: World Tour Edition') is None
    assert A.title_edition580('Human Evolution, 2nd Edition') is None
    assert A.title_edition580('Omnibus Edition') is None  # nothing left


def test_f589_audit_uses_the_same_decision():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
    import field_audit_titles as F
    base = {'aud_series': [], 'aud_domain': 'com', 'tags': set(), 'language': 'English', 'narrators': ['Jeff Hays'], 'aud_narr': ['Jeff Hays'],
            'duration': 40000, 'aud_rt': 40000}
    mk = lambda i, at, asub: {**base, 'key': f'L_c{i}', 'title': f"The Crafter's {i}", 'subtitle': '', 'aud_title': at, 'aud_sub': asub,
                              'series': [{'id': 'dc', 'name': 'Dungeon Crafting Series', 'sequence': str(i)}]}
    books = [mk(1, "The Crafter's 1: A Dungeon Core Novel", 'Dungeon Crafting, Book 1'), mk(3, "The Crafter's 3: A Dungeon Core Novel", 'Dungeon Crafting, Book 3'),
             mk(5, "The Crafter's 5", 'A Dungeon Core Novel (Dungeon Crafting, Book 5)'), mk(7, "The Crafter's 7", 'Dungeon Crafting, Book 7')]
    for bk in books: bk['folder'] = bk['title']
    F.audit(books)
    fl = lambda k: {f['flag'] for f in next(b for b in books if b['key'] == k)['flags']}
    assert all('sub_missing_genre_tagline' in fl(f'L_c{i}') for i in (1, 3, 5))
    assert 'sub_missing_genre_tagline' not in fl('L_c7')  # no tagline on Audible
