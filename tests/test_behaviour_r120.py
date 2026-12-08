"""Round 120 (field loop authors round 1, 2026-12-08): F621 - three author gaps no helper fixed.
(a) one letter off from Audible's author of the SAME product (same ASIN) while the author folder is spelled like Audible ('Birth of the
Witch': ABS 'Nora Roberst', Audible + folder 'Nora Roberts'); (b) only the accents differ, the folder agrees with Audible ('The Quantum
Garden': 'Derek Kunsken' / 'Derek Künsken'); (c) main_author_first also matches Audible's first author without a middle initial ('Celestial
Citadel': ABS 'Eden Hudson, James A. Hunter', Audible 'James Hunter, Eden Hudson' -> James A. Hunter first, library spelling kept).
Controls: two people one letter apart with a folder that does not name Audible's form, locks, another ASIN, accents only on the ABS side.
Real book step (process_queue, DRY_RUN) as in r118. Fails on 7330afa, passes with the patch."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L120'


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


def _product(asin, title, authors, minutes=600):
    return {'asin': asin, 'title': title, 'authors': [{'name': a} for a in authors], 'narrators': [{'name': 'Ann Reader'}], 'runtime_length_min': minutes,
            'language': 'english', 'publisher_name': 'Some Audio', 'release_date': '2019-01-01', 'rating': {}, 'series': []}


_N = [0]


def run_book(title, authors, folder, product, abs_asin=None, tags=None):
    """One library book through process_queue (DRY_RUN). Returns [(source, updates)] of every abs_update / abs_author_order call."""
    _N[0] += 1; iid = f"r120-{_N[0]}"
    asin = abs_asin or product['asin']
    A.note_listing_item(LIB, {'id': iid, 'relPath': f'{folder}/{title}', 'media': {'duration': 1, 'metadata': {
        'title': title, 'authorName': ', '.join(authors), 'narratorName': 'Ann Reader', 'language': 'English', 'asin': asin}}})
    md = {'title': title, 'subtitle': None, 'authors': [{'name': a} for a in authors], 'narrators': ['Ann Reader'], 'asin': asin, 'genres': [],
          'publisher': 'Some Audio', 'publishedYear': '2019', 'description': '', 'isbn': None, 'language': 'English', 'explicit': False,
          'abridged': False, 'series': []}
    item = {'id': iid, 'libraryId': LIB, 'relPath': f'{folder}/{title}', 'path': '/books/x', 'mediaType': 'book', 'tags': list(tags or []),
            'addedAt': (time.time() - 400 * 86400) * 1000,
            'media': {'metadata': md, 'duration': product['runtime_length_min'] * 60, 'tags': list(tags or []), 'audioFiles': [], 'chapters': [], 'coverPath': None}}
    calls, orig, orig_ord = [], A.abs_update, A.abs_author_order
    saved = (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
             requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep)

    def rec(iid_, key, title_, updates, old_meta, source, *a, **k):
        calls.append((source, dict(updates or {})))
        return orig(iid_, key, title_, updates, old_meta, source, *a, **k)

    def rec_ord(iid_, key, title_, cur, new, source):
        r_ = orig_ord(iid_, key, title_, cur, new, source)
        if r_: calls.append((source, {'authors': [{'name': n} for n in new]}))
        return r_
    try:
        A.abs_session, A.DRY_RUN, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.HARDCOVER_ENABLED = _FakeABS({iid: item}), True, False, True, False
        A.aud_prefetch = lambda items: None; A.hc_prefetch = lambda keys: None
        A.throttle = lambda *a, **k: None; A.BASE_SLEEP = 0; time.sleep = lambda *a, **k: None
        requests.sessions.Session.request = _offline
        A.abs_update, A.abs_author_order = rec, rec_ord
        A.AUD_PREFETCH[(HOST, product['asin'])] = product
        if asin != product['asin']: A.AUD_PREFETCH[(HOST, asin)] = product
        A.process_queue([{'id': iid, '_lib': LIB, 'media': item['media']}], {}, {}, {})
    finally:
        A.abs_update, A.abs_author_order = orig, orig_ord
        (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
         requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep) = saved
    return calls


def auth(calls):
    vals = [[x['name'] for x in u['authors']] for _, u in calls if 'authors' in u]
    return vals[-1] if vals else None


def test_f621_unit_rules():
    f = A.audible_author_spelling
    assert f(['Nora Roberst'], ['Nora Roberts'], 'Nora Roberts') == ['Nora Roberts']           # (a) two neighbours swapped
    assert f(['Ann Smitth', 'Bob Jones'], ['Bob Jones', 'Ann Smith'], 'Ann Smith') == ['Ann Smith', 'Bob Jones']  # (a) one letter extra, order kept
    assert f(['Derek Kunsken'], ['Derek Künsken'], 'Derek Künsken') == ['Derek Künsken']       # (b) accents
    # controls
    assert f(['Ann Smith'], ['Ann Smyth'], 'Ann Smith') is None            # two people one letter apart: the folder names the ABS form
    assert f(['Ann Smith'], ['Ann Smyth'], 'Other Author') is None         # folder names neither
    assert f(['Ann Smith'], ['Ann Smyth'], '') is None                     # no folder
    assert f(['Derek Kunsken'], ['Derek Kunsken'], 'Derek Künsken') is None  # Audible itself without accents: the folder alone decides nothing
    assert f(['Domagoj Kurmaić'], ['Domagoj Kurmaic'], 'Domagoj Kurmaic') is None  # accents only on the ABS side: never dropped
    assert f(['Ann Smith'], ['Ann Smith'], 'Ann Smith') is None            # already the same
    assert f(['Ian Banks'], ['Ivan Banks'], 'Ivan Banks') is None          # one letter off in a short word (< 4 letters)
    assert f(['Nora Roberts'], ['Cora Roberts'], 'Cora Roberts') is None   # another first letter: another person
    assert f(['Jon Smith'], ['Jon Smith Jones'], 'Jon Smith Jones') is None  # another word count
    assert f(['Ann Smith', 'Ann Smitth'], ['Ann Smitt'], 'Ann Smitt') is None  # two ABS names near Audible's: unclear
    g = A.main_author_first
    assert g(['Eden Hudson', 'James A. Hunter'], ['James Hunter', 'eden Hudson']) == ['James A. Hunter', 'Eden Hudson']  # (c)
    assert g(['Eden Hudson', 'J. A. Hunter'], ['James Hunter', 'Eden Hudson']) is None        # initials only: no key
    assert g(['Eden Hudson', 'James Hunter', 'James A. Hunter'], ['James Hunter', 'Eden Hudson']) == ['James Hunter', 'Eden Hudson', 'James A. Hunter']
    assert g(['Eden Hudson', 'James Hunters'], ['James Hunter', 'Eden Hudson']) is None        # no spelling tolerance in the order rule
    assert A.mid_initial_key('James A. Hunter') == A.mid_initial_key('James Hunter') == 'jameshunter'
    assert A.mid_initial_key('Robert A Heinlein') != A.mid_initial_key('Robert Anson Heinlein')


def test_f621_real_step_fixes():
    c = run_book('Birth of the Witch', ['Nora Roberst'], 'Nora Roberts', _product('B0R1200001', 'Birth of the Witch', ['Nora Roberts']))
    assert auth(c) == ['Nora Roberts'], c
    c = run_book('The Quantum Garden', ['Derek Kunsken'], 'Derek Künsken', _product('B0R1200002', 'The Quantum Garden', ['Derek Künsken']))
    assert auth(c) == ['Derek Künsken'], c
    c = run_book('Celestial Citadel', ['Eden Hudson', 'James A. Hunter'], 'James A. Hunter',
                 _product('B0R1200003', 'Celestial Citadel', ['James Hunter', 'eden Hudson']))
    assert auth(c) == ['James A. Hunter', 'Eden Hudson'], c


def test_f621_real_step_controls():
    # two different people one letter apart: the folder names the ABS author, not Audible's
    c = run_book('Some Book', ['Ann Smith'], 'Ann Smith', _product('B0R1200004', 'Some Book', ['Ann Smyth']))
    assert 'Ann Smith' in (auth(c) or ['Ann Smith']), c  # never renamed (the co-author step may ADD Audible's name, as before)
    # locks
    for tag in ('lock_authors', 'lock_metadata'):
        c = run_book('Birth of the Witch', ['Nora Roberst'], 'Nora Roberts', _product('B0R1200005', 'Birth of the Witch', ['Nora Roberts']), tags=[tag])
        assert auth(c) is None, (tag, c)
        c = run_book('Celestial Citadel', ['Eden Hudson', 'James A. Hunter'], 'James A. Hunter',
                     _product('B0R1200006', 'Celestial Citadel', ['James Hunter', 'Eden Hudson']), tags=[tag])
        assert auth(c) is None, (tag, c)
    # another ASIN: Audible's product is not the book's own
    c = run_book('The Quantum Garden', ['Derek Kunsken'], 'Derek Künsken', _product('B0R1200007', 'The Quantum Garden', ['Derek Künsken']),
                 abs_asin='B0R1200008')
    assert not any(n == ['Derek Künsken'] for n in [auth([x]) for x in c]), c
    # accents only in ABS: stay
    c = run_book('Mother of Learning', ['Domagoj Kurmaić'], 'Domagoj Kurmaić', _product('B0R1200009', 'Mother of Learning', ['Domagoj Kurmaic']))
    assert auth(c) is None, c


def test_f621_audit_tool_names_the_helper():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
    import field_audit_authors as F
    rob = F.make_book('L_1', 'Birth of the Witch', 'Nora Roberts/Birth of the Witch', ['Nora Roberst'], ['Nora Roberts'])
    kun = F.make_book('L_2', 'The Quantum Garden', 'Derek Künsken/x', ['Derek Kunsken'], ['Derek Künsken'])
    two = F.make_book('L_3', 'Some Book', 'Ann Smith/x', ['Ann Smith'], ['Ann Smyth'])
    F.audit([rob, kun, two], {'decisions': {}, 'links': {}, 'roles': [], 'drops': {}})
    h = lambda bk: {f['flag']: f['helper'] for f in bk['flags']}
    assert h(rob).get('vs_audible:typo') == 'book_step:author_spelling'
    assert h(kun).get('vs_audible:accent_missing_folder_agrees') == 'book_step:author_spelling'
    assert 'book_step:author_spelling' not in h(two).values()
