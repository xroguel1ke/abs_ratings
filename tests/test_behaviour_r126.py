"""Round 126 (field loop publisher / language round 1, 2026-12-08): F624 publisher repairs in the book step. (1) a foreign-market edition's
publisher on an English book the old word list missed ('Hayabusa' on Lonely Castle in the Mirror, 'Panini España' on Spice and Wolf 7) ->
Audible's same recording; (2) a print placeholder ('Independently Published', Casual Farming 3) -> Audible's same recording; (3) a format tag
('Oakhill Publishing (CD)', The Inheritance) -> Audible's same recording, else the tag is cut. Controls: a UK imprint next to Audible's US
house stays, lock_publisher, a German book with a German house, another recording, Audible's own foreign value. Real book step
(process_queue, DRY_RUN) as in r116. Fails on a6da28c, passes with the patch."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L126'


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


_N = [0]


def run_book(title, publisher, aud_pub, narrators=('Sarah Skaer',), minutes=750, abs_minutes=None, language='English',
             aud_lang='english', tags=None, author='A. Writer'):
    """One library book through process_queue (DRY_RUN) -> the publisher written (None = untouched)."""
    _N[0] += 1; iid = f"r126-{_N[0]}"; asin = f'B0R126{_N[0]:04d}'
    product = {'asin': asin, 'title': title, 'authors': [{'name': author}], 'narrators': [{'name': n} for n in narrators],
               'runtime_length_min': minutes, 'language': aud_lang, 'publisher_name': aud_pub, 'release_date': '2019-01-01', 'rating': {}, 'series': []}
    A.note_listing_item(LIB, {'id': iid, 'relPath': f'{author}/{title}', 'media': {'duration': 1, 'metadata': {
        'title': title, 'authorName': author, 'narratorName': ', '.join(narrators), 'language': language, 'asin': asin}}})
    md = {'title': title, 'subtitle': None, 'authors': [{'name': author}], 'narrators': list(narrators), 'asin': asin, 'genres': [],
          'publisher': publisher, 'publishedYear': '2019', 'description': '', 'isbn': None, 'language': language, 'explicit': False,
          'abridged': False, 'series': []}
    item = {'id': iid, 'libraryId': LIB, 'relPath': f'{author}/{title}', 'path': '/books/x', 'mediaType': 'book', 'tags': list(tags or []),
            'addedAt': (time.time() - 400 * 86400) * 1000,
            'media': {'metadata': md, 'duration': (abs_minutes or minutes) * 60, 'tags': list(tags or []), 'audioFiles': [], 'chapters': [], 'coverPath': None}}
    calls, orig = [], A.abs_update
    saved = (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
             requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep)

    def rec(iid_, key, title_, updates, old_meta, source, *a, **k):
        calls.append((source, dict(updates or {})))
        return orig(iid_, key, title_, updates, old_meta, source, *a, **k)
    try:
        A.abs_session, A.DRY_RUN, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.HARDCOVER_ENABLED = _FakeABS({iid: item}), True, False, True, False
        A.aud_prefetch = lambda items: None; A.hc_prefetch = lambda keys: None
        A.throttle = lambda *a, **k: None; A.BASE_SLEEP = 0; time.sleep = lambda *a, **k: None
        requests.sessions.Session.request = _offline
        A.abs_update = rec
        A.AUD_PREFETCH[(A.AUDIBLE_API_HOSTS.get('www.audible.de' if aud_lang == 'german' else 'www.audible.com', HOST), asin)] = product
        A.process_queue([{'id': iid, '_lib': LIB, 'media': item['media']}], {}, {}, {})
    finally:
        A.abs_update = orig
        (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
         requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep) = saved
    vals = [u['publisher'] for _, u in calls if 'publisher' in u]
    return vals[-1] if vals else None


def test_f624_patterns():
    for p in ('Hayabusa', 'Panini España', 'Panini Manga', 'Ediciones B', 'Editora Arqueiro', 'Uitgeverij Luitingh', 'Norstedts Förlag',
              "J'ai Lu", 'S. Fischer Verlag', 'Marvel Comics Group'):
        assert A.FOREIGN_EDITION_PUB_RE.search(p), p
    for p in ('Tantor Audio', 'Yen Audio', 'Gollancz', 'Egmont UK', 'Hodderscape', 'Penguin Audio', 'Orbit', 'Spanish Fly Press'):
        assert not A.FOREIGN_EDITION_PUB_RE.search(p), p
    for p in ('Independently Published', 'independently published', 'CreateSpace Independent Publishing Platform', 'Self-published',
              'Kindle Direct Publishing'):
        assert A.PRINT_PLACEHOLDER_PUB_RE.search(p), p
    for p in ('Wolfe Locke', 'Independent Audiobooks Ltd', 'Self Publishing Partners Audio', 'Podium Audio'):
        assert not A.PRINT_PLACEHOLDER_PUB_RE.search(p), p
    for p, cut in (('Oakhill Publishing (CD)', 'Oakhill Publishing'), ('BBC Audio (MP3)', 'BBC Audio'), ('Bolinda (Audio)', 'Bolinda'),
                   ('Isis [Audio CD]', 'Isis'), ('Naxos (Audiobook)', 'Naxos')):
        assert A.PUB_FORMAT_TAG_RE.sub('', p).strip() == cut, p
    for p in ('CD Projekt', 'Audio Factory (UK)', 'Brilliance Audio', 'Recorded Books (2019)'):
        assert not A.PUB_FORMAT_TAG_RE.search(p), p


def test_f624_the_four_real_cases():
    assert run_book('Lonely Castle in the Mirror', 'Hayabusa', 'Tantor Audio') == 'Tantor Audio'
    assert run_book('Spice and Wolf, Vol. 7', 'Panini España', 'Yen Audio', narrators=('J. Michael Tatum', 'Brina Palencia'), minutes=335) == 'Yen Audio'
    assert run_book('Casual Farming 3', 'Independently Published', 'Wolfe Locke', narrators=('Ashlinn Romagnoli',), minutes=648) == 'Wolfe Locke'
    assert run_book('The Inheritance', 'Oakhill Publishing (CD)', 'HarperCollins', narrators=('Saskia Butler',), minutes=692) == 'HarperCollins'


def test_f624_controls():
    # a merely different house stays (UK imprint vs Audible's US one)
    assert run_book('Blackwing', 'Orion', 'Penguin Audio') is None
    assert run_book('Baptism of Fire', 'Gollancz', 'Orbit') is None
    # lock_publisher
    assert run_book('Locked Castle', 'Hayabusa', 'Tantor Audio', tags=['lock_publisher']) is None
    assert run_book('Locked Farm', 'Independently Published', 'Wolfe Locke', tags=['lock_publisher']) is None
    assert run_book('Locked Tag', 'Oakhill Publishing (CD)', 'HarperCollins', tags=['lock_publisher']) is None
    # a German book with a German house stays (also next to another Audible house)
    assert run_book('Der Spiegel im Schloss', 'Hayabusa', 'Hörbuch Hamburg', language='German', aud_lang='german') is None
    assert run_book('Die Furcht des Weisen', 'Carlsen', 'Der Hörverlag', language='German', aud_lang='german') is None
    # another recording (runtime off by 30 min): the foreign house and the placeholder stay, the format tag is only cut
    assert run_book('Other Castle', 'Panini España', 'Yen Audio', abs_minutes=780) is None
    assert run_book('Other Farm', 'Independently Published', 'Wolfe Locke', abs_minutes=780) is None
    assert run_book('Other Inheritance', 'Oakhill Publishing (CD)', 'HarperCollins', abs_minutes=780) == 'Oakhill Publishing'
    # Audible's value is itself foreign / a placeholder: nothing taken
    assert run_book('Foreign Audible', 'Panini España', 'Editorial Planeta') is None
    assert run_book('Placeholder Audible', 'Independently Published', 'CreateSpace Independent Publishing Platform') is None
    # a placeholder on a German book is repaired from the same recording too
    assert run_book('Selbstverlag', 'Independently Published', 'Wolfe Locke', language='German', aud_lang='german') == 'Wolfe Locke'
