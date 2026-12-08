"""Round 128 (field loop description round 1, 2026-12-08): F625 description repairs in the book step. (1) an EMPTY text stayed empty when
the runtime differs from the book's own ASIN ('First Meetings' 5 h 15 vs 6 h 20, 'The Great Cleric: Volume 5' 20 h vs 6 h): the summary of
the same title / author / narrator now fills it when Hardcover has none; (2) a series stub ('X presents book seven in the Y series...')
is replaced by that summary too, and kept when there is no real text; (3) a leftover internal note / bare reading credit ('Read by Robbie
McNab (1999) - not the Audible edition; wanted B01IRUA5VI John Lee stays searched', The Naked God) is no description: replaced by a
source, else emptied. Controls: a real short Audible text without a better source stays, an own real text with another runtime stays,
lock_description, a shared Audible blurb (F89), another narrator. Real book step (process_queue, DRY_RUN) as in r126."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L128'
LONG = ('<p>When the ship falls out of the sky over the old harbour town, a young pilot and her stubborn mechanic have to decide whom to '
        'trust. The council wants the wreck, the smugglers want the pilot, and the thing that came down with the ship wants something '
        'nobody has dared to name yet. A story of loyalty, salvage and the price of a second chance.</p>')
NOTE = 'Read by Robbie McNab (1999) - not the Audible edition; wanted B01IRUA5VI John Lee stays searched'
STUB = 'Kirill Klevanski presents book seven in the Dragon Heart series...'
def L(tag): return LONG.replace('<p>When', f'<p>{tag}: when', 1)  # one text per book (identical texts trip F89 between the test books)


SHORT = '<p>A quiet village, a missing bell and one very stubborn goat: a cosy mystery for long winter evenings.</p>'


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


def run_book(title, desc, summary, narrators=('Dillon Sickels',), aud_narrators=None, minutes=360, abs_minutes=None, tags=None,
             author='A. Writer', aud_title=None, asin=None):
    """One library book through process_queue (DRY_RUN) -> the description written (None = untouched)."""
    _N[0] += 1; iid = f"r128-{_N[0]}"; asin = asin or f'B0R128{_N[0]:04d}'
    product = {'asin': asin, 'title': aud_title or title, 'authors': [{'name': author}],
               'narrators': [{'name': n} for n in (aud_narrators or narrators)], 'runtime_length_min': minutes, 'language': 'english',
               'release_date': '2019-01-01', 'rating': {}, 'series': []}
    if summary is not None: product['publisher_summary'] = summary
    A.note_listing_item(LIB, {'id': iid, 'relPath': f'{author}/{title}', 'media': {'duration': 1, 'metadata': {
        'title': title, 'authorName': author, 'narratorName': ', '.join(narrators), 'language': 'English', 'asin': asin}}})
    md = {'title': title, 'subtitle': None, 'authors': [{'name': author}], 'narrators': list(narrators), 'asin': asin, 'genres': [],
          'publisher': 'Podium Audio', 'publishedYear': '2019', 'description': desc, 'isbn': None, 'language': 'English', 'explicit': False,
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
        A.AUD_PREFETCH[(A.AUDIBLE_API_HOSTS.get('www.audible.com', HOST), asin)] = product
        A.process_queue([{'id': iid, '_lib': LIB, 'media': item['media']}], {}, {}, {})
    finally:
        A.abs_update = orig
        (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
         requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep) = saved
    vals = [u['description'] for _, u in calls if 'description' in u]
    return vals[-1] if vals else None


def _has(desc, text): return A._sum_norm(text) in A._sum_norm(desc or '')


def test_f625_patterns():
    for t in (NOTE, 'Read by Stephen Fry', 'Narrated by Kate Reading and Michael Kramer.', 'Gelesen von Rufus Beck (2001)',
              'Performed by Ray Porter'):
        assert A.description_junk(t), t
    for t in ('Read by Stephen Fry, the story of a boy who finds a door in the hedge and a world behind it.',
              'Wanted: one hero. The kingdom of Avel needs a champion, and the only one who answered is a baker.',
              'The audiobook of The Light Fantastic is read by Nigel Planer.', SHORT, STUB, LONG):
        assert not A.description_junk(t), t
    for t in (STUB, 'S. M. Gaither presents Book 5 in the Shadows and Crowns series...', 'Book 3 of the Expanse series.',
              'The fifth book in the Cradle saga.'):
        assert A.description_stub(t), t
    for t in (SHORT, LONG, NOTE, 'Book one of the series that started it all: Ender, a boy in battle school, must save the world from the '
              'Formics, while his siblings play politics on Earth and the adults lie to him at every turn of the way.', ''):
        assert not A.description_stub(t), t


def test_f625_empty_runtime_differs_is_filled():
    # First Meetings (5 h 15 vs 6 h 20) / The Great Cleric: Volume 5 (20 h vs 6 h): same ASIN, title, author, narrator
    assert _has(run_book('First Meetings', '', L('First Meetings'), abs_minutes=315, minutes=380), L('First Meetings'))
    assert _has(run_book('The Great Cleric: Volume 5', '', L('Cleric'), abs_minutes=1202, minutes=359), L('Cleric'))


def test_f625_stub_and_note_replaced_by_summary_when_runtime_differs():
    assert _has(run_book('Land of Stubs', STUB, L('Stubs'), abs_minutes=700, minutes=865), L('Stubs'))
    d = run_book('Night Note', NOTE, L('Night'), abs_minutes=700, minutes=865)
    assert _has(d, L('Night')) and 'B01IRUA5VI' not in d


def test_f625_note_emptied_without_source():
    # The Naked God: no usable Audible text, no Hardcover -> the note goes
    d = run_book('The Naked Note', NOTE, None)
    assert d is not None and 'B01IRUA5VI' not in d and 'Read by' not in d


def test_f625_stub_stays_without_real_text():
    # Land of Demons / The Queen of the Dawn: Audible's own summary is the same stub - nothing better, it stays
    assert run_book('Land of Demons', STUB, STUB) is None
    assert run_book('Queen of Stubs', STUB, STUB, abs_minutes=700, minutes=865) is None


def test_f625_controls():
    # a real short description from Audible (< 200) with no better source stays
    assert run_book('Goat Bell', SHORT, SHORT) is None
    assert run_book('Goat Bell Two', SHORT, None) is None
    # an own real text is never replaced by the other-runtime product
    assert run_book('Own Text', SHORT, L('Own'), abs_minutes=700, minutes=865) is None
    # lock_description
    assert run_book('Locked Empty', '', L('Locked'), abs_minutes=315, minutes=380, tags=['lock_description']) is None
    assert run_book('Locked Note', NOTE, None, tags=['lock_description']) is None
    # another narrator / another title: not the same book
    assert run_book('Other Narrator', '', L('Narr'), abs_minutes=315, minutes=380, aud_narrators=('John Lee',)) is None
    assert run_book('Other Title', '', L('Title'), abs_minutes=315, minutes=380, aud_title='A Completely Different Story') is None


def test_f625_f89_shared_blurb(monkeypatch):
    # Audible's summary of this ASIN is another library book's: an empty text is not filled from it, an own long text stays
    other = 'B0R128OTHR'
    monkeypatch.setattr(A, 'SUMMARY_INDEX', {other: ['Some Other Volume', A._sum_norm(LONG)[:800]]}); A._SUM_HEAD.clear()
    monkeypatch.setattr(A, 'RESULTS', {'L_o': {'asin': other}, 'L_m': {'asin': 'B0R128SHRD'}, 'L_v': {'asin': 'B0R128SHRV'}})
    assert run_book('Shared Blurb', '', LONG, abs_minutes=315, minutes=380, asin='B0R128SHRD') is None
    own = '<p>' + 'An own long description of this very volume, written for the library and kept by the F89 rule. ' * 4 + '</p>'
    assert run_book('Shared Verified', own, LONG, asin='B0R128SHRV') is None
