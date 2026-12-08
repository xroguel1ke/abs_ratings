"""Round 118 (field loop narrators NC4, 2026-12-08): F620 narr_list_fix (f) - Audible's SAME recording lists a full-cast placeholder
('Full Cast' / 'A Full Cast' / 'full cast' / 'the full cast') and ABS names only people of that list, without any full-cast entry:
'Full Cast' (the library form) joins in Audible's position (Redwall 'Martin the Warrior', 'The Bellmaker', 'Outcast of Redwall':
ABS ['Brian Jacques'], Audible ['Brian Jacques', 'Full Cast'] / 'A Full Cast' / 'full cast'). Controls: another recording, locks,
5+ named narrators (user 2026-11-17: they ARE the full cast), Audible's own 'the Full Cast Family', ABS already holding 'Full Cast' in
any case, an ABS name Audible does not list. Real book step (process_queue, DRY_RUN) as in r117. Fails on 2d575a2, passes with the patch."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L118'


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


def _product(asin, title, narrators, minutes=900, author='A. Writer'):
    return {'asin': asin, 'title': title, 'authors': [{'name': author}], 'narrators': [{'name': n} for n in narrators], 'runtime_length_min': minutes,
            'language': 'english', 'publisher_name': 'Some Audio', 'release_date': '2019-01-01', 'rating': {}, 'series': []}


def _library(*names_n):
    """(name, books) -> listing of other library books crediting that narrator (NARR_SPELL)."""
    A.NARR_SPELL.clear()
    i = 0
    for name, n in names_n:
        for _ in range(n):
            i += 1
            A.note_listing_item(LIB, {'id': f'sib-{i}', 'relPath': f'Other/Book {i}', 'media': {'duration': 36000, 'metadata': {
                'title': f'Other Book {i}', 'authorName': 'Some Author', 'narratorName': name, 'language': 'English', 'asin': f'B0SIB{i:05d}'}}})


_N = [0]


def run_book(title, narrators, product, author='A. Writer', minutes=None, tags=None):
    """One library book through process_queue (DRY_RUN). Returns [(source, updates)] of every abs_update call."""
    _N[0] += 1; iid = f"r118-{_N[0]}"
    # the book itself is in the listing too (as in a live run)
    A.note_listing_item(LIB, {'id': iid, 'relPath': f'{author}/{title}', 'media': {'duration': 1, 'metadata': {
        'title': title, 'authorName': author, 'narratorName': ', '.join(narrators), 'language': 'English', 'asin': product['asin']}}})
    md = {'title': title, 'subtitle': None, 'authors': [{'name': author}], 'narrators': list(narrators), 'asin': product['asin'], 'genres': [],
          'publisher': 'Some Audio', 'publishedYear': '2019', 'description': '', 'isbn': None, 'language': 'English', 'explicit': False,
          'abridged': False, 'series': []}
    item = {'id': iid, 'libraryId': LIB, 'relPath': f'{author}/{title}', 'path': '/books/x', 'mediaType': 'book', 'tags': list(tags or []),
            'addedAt': (time.time() - 400 * 86400) * 1000,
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
        A.throttle = lambda *a, **k: None; A.BASE_SLEEP = 0; time.sleep = lambda *a, **k: None
        requests.sessions.Session.request = _offline
        A.abs_update = rec
        A.AUD_PREFETCH[(HOST, product['asin'])] = product
        A.process_queue([{'id': iid, '_lib': LIB, 'media': item['media']}], {}, {}, {})
    finally:
        A.abs_update = orig
        (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
         requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep) = saved
    return calls


def narr(calls):
    vals = [u['narrators'] for _, u in calls if 'narrators' in u]
    return vals[-1] if vals else None


def _lib_redwall():
    _library(('Brian Jacques', 13), ('Full Cast', 40))


def test_f620_unit_rules():
    f = A.narr_list_fix
    _lib_redwall()
    for fc in ('Full Cast', 'A Full Cast', 'full cast', 'the full cast', 'FULL CAST'):
        assert f(['Brian Jacques'], ['Brian Jacques', fc], ['Brian Jacques'], True)[0] == ['Brian Jacques', 'Full Cast'], fc
    # Audible's position: the placeholder first
    assert f(['Ann Reader', 'Bob Voice'], ['A Full Cast', 'Ann Reader', 'Bob Voice'], [], True)[0] == ['Full Cast', 'Ann Reader', 'Bob Voice']
    assert f(['Ann Reader', 'Bob Voice'], ['Ann Reader', 'full cast', 'Bob Voice'], [], True)[0] == ['Ann Reader', 'Full Cast', 'Bob Voice']
    # another recording
    assert f(['Brian Jacques'], ['Brian Jacques', 'Full Cast'], ['Brian Jacques'], False)[0] == ['Brian Jacques']
    # 'the Full Cast Family' is Audible's literal, no placeholder for this rule
    assert f(['Ann Reader'], ['Ann Reader', 'the Full Cast Family'], [], True)[0] == ['Ann Reader']
    # ABS already holds a full-cast entry (any case / form)
    for have in ('Full Cast', 'full cast', 'A Full Cast', 'the Full Cast Family'):
        assert f(['Brian Jacques', have], ['Brian Jacques', 'Full Cast'], [], True)[0] == ['Brian Jacques', have], have
    # 5+ named narrators: they are the full cast (user 2026-11-17)
    five = ['Ann A', 'Bob B', 'Cat C', 'Dan D', 'Eve E']
    assert f(five, five + ['Full Cast'], [], True)[0] == five
    assert f(five[:3], five + ['Full Cast'], [], True)[0] == five[:3]
    # an ABS name Audible does not list
    assert f(['Brian Jacques', 'Other Reader'], ['Brian Jacques', 'Full Cast'], [], True)[0] == ['Brian Jacques', 'Other Reader']
    # Audible names only the placeholder / ABS empty: nothing
    assert f([], ['Full Cast'], [], True)[0] == []
    assert f(['Various'], ['Brian Jacques', 'Full Cast'], [], True)[0] == ['Various']


def test_f620_redwall_real_step():
    for title, asin, fc, mins in (('Martin the Warrior', 'B0RW000006', ['Brian Jacques', 'Full Cast'], 450),
                                  ('The Bellmaker', 'B0RW000007', ['Brian Jacques', 'A Full Cast'], 420),
                                  ('Outcast of Redwall', 'B0RW000008', ['Brian Jacques', 'full cast'], 480)):
        _lib_redwall()
        p = _product(asin, title, fc, minutes=mins, author='Brian Jacques')
        c = run_book(title, ['Brian Jacques'], p, author='Brian Jacques', minutes=mins)
        assert narr(c) == ['Brian Jacques', 'Full Cast'], (title, c)


def test_f620_controls_real_step():
    # another recording (runtime 30 min off)
    _lib_redwall()
    p = _product('B0RW000006', 'Martin the Warrior', ['Brian Jacques', 'Full Cast'], minutes=450, author='Brian Jacques')
    c = run_book('Martin the Warrior', ['Brian Jacques'], p, author='Brian Jacques', minutes=420)
    assert narr(c) is None, c
    # ABS already holds 'Full Cast'
    _lib_redwall()
    c = run_book('Martin the Warrior', ['Brian Jacques', 'Full Cast'], p, author='Brian Jacques')
    assert narr(c) is None, c
    # 5+ named narrators
    five = ['Ann Alpha', 'Bob Beta', 'Cat Gamma', 'Dan Delta', 'Eve Epsilon']
    _library(*((n, 3) for n in five))
    p = _product('B0CAST0005', 'Big Cast', five + ['full cast'], minutes=600)
    c = run_book('Big Cast', five, p)
    assert narr(c) is None, c
    # Audible's 'the Full Cast Family'
    _library(('Ann Alpha', 3), ('the Full Cast Family', 2))
    p = _product('B0FAMILY01', 'Family Show', ['Ann Alpha', 'the Full Cast Family'], minutes=300)
    c = run_book('Family Show', ['Ann Alpha'], p)
    assert narr(c) is None, c


def test_f620_locks_respected():
    for lock in ('lock_narrators', 'lock_metadata', 'lock_all'):
        _lib_redwall()
        p = _product('B0RW000007', 'The Bellmaker', ['Brian Jacques', 'A Full Cast'], minutes=420, author='Brian Jacques')
        c = run_book('The Bellmaker', ['Brian Jacques'], p, author='Brian Jacques', tags=[lock])
        assert narr(c) is None, (lock, c)
