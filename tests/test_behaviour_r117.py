"""Round 117 (field loop narrators NC2, 2026-12-08): F619 narr_list_fix (e) - a narrator Audible's SAME recording names with middle
names / initials takes Audible's form when the library has it at least as often as the ABS form (Stain + Jackson 'Laurie Winkel' ->
'Laurie Catherine Winkel'; A Reaper at the Gates 'Katherine McEwan' -> 'Katharine Lee McEwan', first word one letter off).
Controls: ABS already equals Audible ('Will Watt' / 'Justin James'), a different middle name (two people), two Audible candidates,
the ABS form more common, another recording, a duplicate in the list, Full Cast, locks. Real book step (process_queue, DRY_RUN) as in
r116. Fails on 078b57d, passes with the patch."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L117'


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
    _N[0] += 1; iid = f"r117-{_N[0]}"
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



STAIN_AUD = ['Jeff Hays', 'Annie Ellicott', 'Dorrie Sacks', 'Laurie Catherine Winkel', 'Justin James', 'Will Watt', 'Gary Furlong',
             'Soundbooth Theater', 'full cast']
STAIN_ABS = ['Jeff Hays', 'Annie Ellicott', 'Dorrie Sacks', 'Laurie Winkel', 'Justin James', 'Will Watt', 'Gary Furlong',
             'Soundbooth Theater', 'Full Cast']
REAPER_AUD = ['Fiona Hardingham', 'Katharine Lee McEwan', 'Steve West', 'Maxwell Caulfield']
REAPER_ABS = ['Fiona Hardingham', 'Katherine McEwan', 'Maxwell Caulfield', 'Steve West']


def _lib_stain():
    _library(('Laurie Catherine Winkel', 9), ('Laurie Winkel', 1), ('Will M. Watt', 4), ('Will Watt', 4), ('Justin Thomas James', 4),
             ('Justin James', 1), ('Jeff Hays', 20))


def test_f619_short_of_helper():
    s = A._narr_short_of
    assert s('Laurie Winkel', 'Laurie Catherine Winkel')
    assert s('Katherine McEwan', 'Katharine Lee McEwan')  # 9 letters, one off
    assert s('Will Watt', 'Will M. Watt') and s('John Smith', 'John R. R. Smith') and s('John R. Smith', 'John R. R. Smith')
    assert not s('John A. Smith', 'John B. Smith')  # another middle: two people
    assert not s('John A. Smith', 'John B. C. Smith')
    assert not s('Karen Smith', 'Karin Lee Smith')  # short first word one letter off: two people
    assert not s('Katherine McEwan', 'Kathleen Lee McEwan')  # two letters off
    assert not s('Laurie Catherine Winkel', 'Laurie Winkel')  # ABS longer: not this rule
    assert not s('Laurie Winkel', 'Laurie Catherine Winkler') and not s('Winkel', 'Laurie Winkel') and not s('Laurie Winkel', 'Laurie Winkel')


def test_f619_unit_rules():
    f = A.narr_list_fix
    _lib_stain()
    assert f(STAIN_ABS, STAIN_AUD, ['J. Author'], True)[0] == [n if n != 'Laurie Winkel' else 'Laurie Catherine Winkel' for n in STAIN_ABS]
    assert f(STAIN_ABS, STAIN_AUD, ['J. Author'], False)[0] == STAIN_ABS  # another recording
    # ABS equals Audible per book: 'Will Watt' / 'Justin James' stay although the library also has the long forms
    assert f(['Will Watt', 'Justin James'], ['Will Watt', 'Justin James'], [], True)[0] == ['Will Watt', 'Justin James']
    # ABS form more common than Audible's: stays
    _library(('Laurie Winkel', 5), ('Laurie Catherine Winkel', 2))
    assert f(['Jeff Hays', 'Laurie Winkel'], ['Jeff Hays', 'Laurie Catherine Winkel'], [], True)[0] == ['Jeff Hays', 'Laurie Winkel']
    # equally common: Audible's form
    _library(('Laurie Winkel', 2), ('Laurie Catherine Winkel', 2))
    assert f(['Jeff Hays', 'Laurie Winkel'], ['Jeff Hays', 'Laurie Catherine Winkel'], [], True)[0] == ['Jeff Hays', 'Laurie Catherine Winkel']
    # Audible's form unknown to the library: stays
    _library(('Laurie Winkel', 1))
    assert f(['Jeff Hays', 'Laurie Winkel'], ['Jeff Hays', 'Laurie Catherine Winkel'], [], True)[0] == ['Jeff Hays', 'Laurie Winkel']
    _library(('John A. Smith', 3), ('John B. Smith', 3), ('John Smith', 1))
    # a different middle: two people
    assert f(['Ann Reader', 'John A. Smith'], ['Ann Reader', 'John B. Smith'], [], True)[0] == ['Ann Reader', 'John A. Smith']
    # two Audible candidates: unclear which person
    assert f(['Ann Reader', 'John Smith'], ['Ann Reader', 'John A. Smith', 'John B. Smith'], [], True)[0] == ['Ann Reader', 'John Smith']
    # the long form already in the list: no duplicate
    assert f(['John A. Smith', 'John Smith'], ['John A. Smith', 'Ann Reader'], [], True)[0] == ['John A. Smith', 'John Smith']
    # Full Cast / placeholders never
    assert f(['Full Cast', 'Ann Reader'], ['Full Cast Ensemble', 'Ann Reader'], [], True)[0] == ['Full Cast', 'Ann Reader']


def test_f619_stain_and_jackson_real_step():
    _lib_stain()
    p = _product('B0BTR3Z6XG', 'Stain', STAIN_AUD, minutes=994, author='Jeff Hays')
    c = run_book('Stain', STAIN_ABS, p, author='Jeff Hays')
    assert narr(c) == [n if n != 'Laurie Winkel' else 'Laurie Catherine Winkel' for n in STAIN_ABS], c
    # another recording (runtime 30 min off): stays
    _lib_stain()
    c = run_book('Stain', STAIN_ABS, p, author='Jeff Hays', minutes=964)
    assert narr(c) is None, c


def test_f619_reaper_real_step():
    _library(('Katharine Lee McEwan', 2), ('Fiona Hardingham', 3), ('Steve West', 5))
    p = _product('B075H2HJS7', 'A Reaper at the Gates', REAPER_AUD, minutes=928, author='Sabaa Tahir')
    c = run_book('A Reaper at the Gates', REAPER_ABS, p, author='Sabaa Tahir', minutes=929)
    assert narr(c) == ['Fiona Hardingham', 'Katharine Lee McEwan', 'Maxwell Caulfield', 'Steve West'], c


def test_f619_controls_real_step():
    # ABS equals Audible: nothing
    _lib_stain()
    p = _product('B099LV6Z9D', 'Mortimer', ['Jeff Hays', 'Annie Ellicott', 'Justin James', 'Will Watt'], minutes=738, author='Jeff Hays')
    c = run_book('Mortimer', ['Jeff Hays', 'Annie Ellicott', 'Justin James', 'Will Watt'], p, author='Jeff Hays')
    assert narr(c) is None, c
    # another person with the same first + last name (different middle) on Audible
    _library(('John A. Smith', 3), ('John B. Smith', 3))
    p = _product('B0SMITH001', 'Two Smiths', ['Ann Reader', 'John B. Smith'], minutes=600)
    c = run_book('Two Smiths', ['Ann Reader', 'John A. Smith'], p)
    assert narr(c) is None, c


def test_f619_locks_respected():
    for lock in ('lock_narrators', 'lock_metadata', 'lock_all'):
        _library(('Katharine Lee McEwan', 2), ('Fiona Hardingham', 3))
        p = _product('B075H2HJS7', 'A Reaper at the Gates', REAPER_AUD, minutes=928, author='Sabaa Tahir')
        c = run_book('A Reaper at the Gates', REAPER_ABS, p, author='Sabaa Tahir', tags=[lock])
        assert narr(c) is None, (lock, c)
