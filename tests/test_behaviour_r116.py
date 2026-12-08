"""Round 116 (field loop narrators round 1, 2026-12-08): F618 narr_list_fix - per-name narrator cleanup in the book step:
(a) a name the same recording on Audible spells one letter off takes the library's dominant form whatever the list lengths (Illuminae
'Jonathan' -> 'Johnathan McClain', Audible 11 names), (b) two spellings of one person in one list keep the dominant one (Shadow of the
Fox 'Joy Osmanksi' + 'Joy Osmanski'), (c) 'Various' next to real names goes also when ABS equals Audible (The Starless Sea), (d) the book's
AUTHOR goes when Audible's same recording names other narrators without him (Sharp Ends 'Steven Pacey, Joe Abercrombie').
Controls: author-narrated books, a real second narrator, locks, another recording, Full Cast. Real book step (process_queue, DRY_RUN)
as in r108. Fails on 83685e6, passes with the patch."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L116'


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
    _N[0] += 1; iid = f"r116-{_N[0]}"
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


ILLUM_AUD = ['Olivia Taylor Dudley', 'Lincoln Hoppe', 'Johnathan McClain', 'Kimberly Farr', 'Donnabella Mortel', 'Matthew Frow']


def test_f618_unit_rules():
    _library(('Johnathan McClain', 30), ('Joy Osmanski', 2), ('Mark Smith', 5), ('Karin Andersen', 4))
    f = A.narr_list_fix
    # (b) the rare twin goes ('Joy Osmanski' 2 + this book = 3)
    A.NARR_SPELL[A.narr_fold('Joy Osmanski')]['Joy Osmanski'] += 1; A.NARR_SPELL.setdefault(A.narr_fold('Joy Osmanksi'), __import__('collections').Counter())['Joy Osmanksi'] += 1
    assert f(['Ann Reader', 'Joy Osmanksi', 'Joy Osmanski'])[0] == ['Ann Reader', 'Joy Osmanski']
    # ... not for a short differing word ('Mark' / 'Mary': two people) or without a dominant form
    assert f(['Mary Smith', 'Mark Smith'])[0] == ['Mary Smith', 'Mark Smith']
    assert f(['Karen Andersen', 'Karin Andersen'])[0] == ['Karen Andersen', 'Karin Andersen']  # 5-letter word: two people
    # (a) Audible's same recording, list lengths differ
    assert f(['Olivia Taylor Dudley', 'Jonathan McClain'], ILLUM_AUD, ['Amie Kaufman'], True)[0] == ['Olivia Taylor Dudley', 'Johnathan McClain']
    assert f(['Olivia Taylor Dudley', 'Jonathan McClain'], ILLUM_AUD, ['Amie Kaufman'], False)[0] == ['Olivia Taylor Dudley', 'Jonathan McClain']  # other recording
    # (c) / Full Cast stays
    assert f(['Dominic Hoffman', 'Various'])[0] == ['Dominic Hoffman']
    assert f(['Dominic Hoffman', 'Various Narrators'])[0] == ['Dominic Hoffman']
    assert f(['Various'])[0] == ['Various']  # alone: F431 / abs_update decide, not this rule
    assert f(['Full Cast', 'Philip Pullman'])[0] == ['Full Cast', 'Philip Pullman']
    assert f(['Full Cast'])[0] == ['Full Cast']
    # (d)
    assert f(['Steven Pacey', 'Joe Abercrombie'], ['Steven Pacey'], ['Joe Abercrombie'], True)[0] == ['Steven Pacey']
    assert f(['Steven Pacey', 'Joe Abercrombie'], ['Steven Pacey'], ['Joe Abercrombie'], False)[0] == ['Steven Pacey', 'Joe Abercrombie']
    assert f(['Neil Gaiman', 'Ann Reader'], ['Neil Gaiman', 'Ann Reader'], ['Neil Gaiman'], True)[0] == ['Neil Gaiman', 'Ann Reader']
    assert f(['Joe Abercrombie'], ['Steven Pacey'], ['Joe Abercrombie'], True)[0] == ['Joe Abercrombie']  # nobody else stays
    assert f(['Kate Reading', 'Joe Abercrombie'], ['Steven Pacey'], ['Joe Abercrombie'], True)[0] == ['Kate Reading', 'Joe Abercrombie']  # no shared narrator


def test_f618_illuminae_audible_spelling_any_length():
    _library(('Johnathan McClain', 30))
    p = _product('B0ILLUM001', 'Illuminae', ILLUM_AUD, minutes=701, author='Amie Kaufman')
    c = run_book('Illuminae', ['Olivia Taylor Dudley', 'Lincoln Hoppe', 'Jonathan McClain'], p, author='Amie Kaufman')
    assert narr(c) == ['Olivia Taylor Dudley', 'Lincoln Hoppe', 'Johnathan McClain'], c
    # library form NOT dominant (ABS form 3x, Audible's form 1x): stays
    _library(('Jonathan McClain', 3), ('Johnathan McClain', 1))
    c = run_book('Illuminae', ['Olivia Taylor Dudley', 'Lincoln Hoppe', 'Jonathan McClain'], p, author='Amie Kaufman')
    assert narr(c) is None, c
    # another recording (runtime 5 h off): stays
    _library(('Johnathan McClain', 30))
    c = run_book('Illuminae', ['Olivia Taylor Dudley', 'Lincoln Hoppe', 'Jonathan McClain'], p, author='Amie Kaufman', minutes=401)
    assert narr(c) is None, c


def test_f618_twin_spellings_in_one_list():
    _library(('Joy Osmanski', 2))
    p = _product('B0SHADOW01', 'Shadow of the Fox', ['Joy Osmanksi', 'Joy Osmanski', 'Emily Woo Zeller', 'Brian Nishii'], minutes=885, author='Julie Kagawa')
    c = run_book('Shadow of the Fox', ['Brian Nishii', 'Emily Woo Zeller', 'Joy Osmanksi', 'Joy Osmanski'], p, author='Julie Kagawa')
    assert narr(c) == ['Brian Nishii', 'Emily Woo Zeller', 'Joy Osmanski'], c


def test_f618_various_next_to_names_when_abs_equals_audible():
    _library()
    p = _product('B0STARLES1', 'The Starless Sea', ['Dominic Hoffman', 'Various'], minutes=1118, author='Erin Morgenstern')
    c = run_book('The Starless Sea', ['Dominic Hoffman', 'Various'], p, author='Erin Morgenstern')
    assert narr(c) == ['Dominic Hoffman'], c


def test_f618_author_in_narrators_and_controls():
    _library()
    p = _product('B0SHARP001', 'Sharp Ends', ['Steven Pacey'], minutes=710, author='Joe Abercrombie')
    c = run_book('Sharp Ends', ['Steven Pacey', 'Joe Abercrombie'], p, author='Joe Abercrombie')
    assert narr(c) == ['Steven Pacey'], c
    # a real second narrator (no author) stays
    c = run_book('Sharp Ends', ['Steven Pacey', 'Kate Reading'], p, author='Joe Abercrombie')
    assert narr(c) is None, c
    # author-narrated: Audible lists the author too
    p2 = _product('B0GAIMAN01', 'Norse Mythology', ['Neil Gaiman', 'Ann Reader'], minutes=390, author='Neil Gaiman')
    c = run_book('Norse Mythology', ['Neil Gaiman', 'Ann Reader'], p2, author='Neil Gaiman')
    assert narr(c) is None, c
    # another recording: stays
    c = run_book('Sharp Ends', ['Steven Pacey', 'Joe Abercrombie'], p, author='Joe Abercrombie', minutes=500)
    assert narr(c) is None, c


def test_f618_locks_respected():
    _library(('Johnathan McClain', 30), ('Joy Osmanski', 2))
    cases = [('Sharp Ends', ['Steven Pacey', 'Joe Abercrombie'], _product('B0SHARP001', 'Sharp Ends', ['Steven Pacey'], 710, 'Joe Abercrombie'), 'Joe Abercrombie'),
             ('The Starless Sea', ['Dominic Hoffman', 'Various'], _product('B0STARLES1', 'The Starless Sea', ['Dominic Hoffman', 'Various'], 1118, 'Erin Morgenstern'), 'Erin Morgenstern'),
             ('Illuminae', ['Olivia Taylor Dudley', 'Jonathan McClain'], _product('B0ILLUM001', 'Illuminae', ILLUM_AUD, 701, 'Amie Kaufman'), 'Amie Kaufman'),
             ('Shadow of the Fox', ['Brian Nishii', 'Joy Osmanksi', 'Joy Osmanski'],
              _product('B0SHADOW01', 'Shadow of the Fox', ['Joy Osmanksi', 'Joy Osmanski', 'Brian Nishii'], 885, 'Julie Kagawa'), 'Julie Kagawa')]
    for lock in ('lock_narrators', 'lock_metadata', 'lock_all'):
        for t, n, p, a in cases:
            c = run_book(t, n, p, author=a, tags=[lock])
            assert narr(c) is None, (lock, t, c)


def test_f618_full_cast_unchanged():
    _library()
    p = _product('B0FULLC001', 'His Dark Materials', ['Full Cast', 'Philip Pullman'], minutes=600, author='Philip Pullman')
    c = run_book('His Dark Materials', ['Full Cast', 'Philip Pullman'], p, author='Philip Pullman')
    assert narr(c) is None, c
    p = _product('B0FULLC002', 'A Cast Book', ['Full Cast'], minutes=600)
    c = run_book('A Cast Book', ['Full Cast'], p)
    assert narr(c) is None, c
