"""Round 114 (F617, new-book path = loop rules, 2026-12-08): the first run on a fresh import proposed values the title / subtitle field loop
had removed from the library. (a) Audible's F558 tagline of its other series of the recording ('A Texas Reckoners Novel', Lux), (b) a
label with the book's own number ('Book Six', 'Eisenhorn: Warhammer 40,000 Book 4', Silverborn's long 'The Mystery of Morrigan Crow Book
4: ...') are no new-book subtitle (own_label617 in new_book_subtitle); sub-series labels of another Audible series stay. (c) Audible's title
that only drops the article ('Sixth Realm Part 1' for 'The Sixth Realm, Part 1') is no new title. (d) A pure label title keeps its volume
name subtitle when Audible's subtitle is only the label (Black Summoner: Volume 2 + 'The False Champions'). (e) F170 keeps the book's own
Audible genre tagline (Beastborne 1 'A litRPG Saga'). Real book step (process_queue, DRY_RUN) as in r108."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L114'
S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]
AS = lambda *p: [{'name': n, 'part': q} for n, q in p]  # Audible's meta_raw series form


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


def _product(asin, title, sub, series, minutes=900, author='A. Writer', narrator='Some Reader'):
    """series = [(name, number)] - Audible's series of the recording."""
    p = {'asin': asin, 'title': title, 'authors': [{'name': author}], 'narrators': [{'name': narrator}], 'runtime_length_min': minutes,
         'language': 'english', 'publisher_name': 'Podium Audio', 'release_date': '2023-11-21', 'rating': {},
         'series': [{'title': n, 'sequence': q, 'asin': f'S{asin}{i}'} for i, (n, q) in enumerate(series)]}
    if sub: p['subtitle'] = sub
    return p


_N = [0]


def run_book(title, sub, series, num, product, author='A. Writer', narrator='Some Reader', recent=True, tags=None):
    """One library book through process_queue (DRY_RUN); recent + no history = the NEW-BOOK path. Returns [(source, updates)]."""
    _N[0] += 1; iid = f"r114-{_N[0]}"
    md = {'title': title, 'subtitle': sub, 'authors': [{'name': author}], 'narrators': [narrator], 'asin': product['asin'], 'genres': [],
          'publisher': 'Podium Audio', 'publishedYear': '2023', 'description': '', 'isbn': None, 'language': 'English', 'explicit': False,
          'abridged': False, 'series': [{'id': 's1', 'name': series, 'sequence': num}]}
    item = {'id': iid, 'libraryId': LIB, 'relPath': f'{author}/{series}/{num} - {title} {{{narrator}}}', 'path': '/books/x', 'mediaType': 'book',
            'tags': list(tags or []), 'addedAt': (time.time() - (2 if recent else 400) * 86400) * 1000,
            'media': {'metadata': md, 'duration': product['runtime_length_min'] * 60, 'tags': list(tags or []), 'audioFiles': [], 'chapters': [], 'coverPath': None}}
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


def last(calls, field):
    vals = [u[field] for _, u in calls if field in u]
    return vals[-1] if vals else None


def test_f617_own_label_helper():
    f = A.own_label617
    # (a) F558 tagline of Audible's other series of this recording
    assert f('A Texas Reckoners Novel', S(('Reckoners', '4')), AS(('Reckoners', '4'), ('Texas Reckoners series', '1')))
    # (b) own number: bare label (Audible's entry of the same series in another reading order), after the own name, in a long line
    assert f('Book Six', S(("Ranger's Apprentice (chronological order)", '7')),
             AS(("Ranger's Apprentice (published order)", '6'), ("Ranger's Apprentice (chronological order)", '7')))
    assert f('Eisenhorn: Warhammer 40,000 Book 4', S(('Eisenhorn', '4')), AS(('Eisenhorn', '4')))
    assert f("The Mystery of Morrigan Crow Book 4: Step boldly into this fantastical children's series", S(('Nevermoor', '4')), AS(('Nevermoor', '4')))
    # stays: sub-series labels of another Audible series (F373), another number, taglines, real subtitles, a volume name after the label
    assert not f('Shadow of Terra, Book 2', S(('The Duchy of Terra', '8')), AS(('The Duchy of Terra', '8'), ('Shadow of Terra', '2')))
    assert not f('Legend of Drizzt: Dark Elf Trilogy, Book 1', S(('Legend of Drizzt', '1')), AS(('Legend of Drizzt', '1'), ('Dark Elf Trilogy', '1')))
    assert not f('Book Six', S(("Ranger's Apprentice (chronological order)", '7')), AS(("Ranger's Apprentice (chronological order)", '7')))
    assert not f('A LitRPG Adventure', S(('The Primal Hunter', '7')), AS(('The Primal Hunter', '7')))
    assert not f('The Archer of Beast Woods', S(('The Faraway Paladin', '2')), AS(('The Faraway Paladin', '2')))
    assert not f('Volume 3: The Lord of the Rust Mountains', S(('The Faraway Paladin', '3')), AS(('The Faraway Paladin', '3')))
    assert not f('A Cozy Guide to Annoying the Cults, Outsmarting the Fish, and Alienating Oneself', S(('Heretical Fishing', '1')), AS(('Heretical Fishing', '1')))
    assert not f('Stormweaver Saga Book 4', S(('Other Series', '2')), AS(('Other Series', '2')))  # no own number


def test_f617_new_book_subtitle():
    nbs = A.new_book_subtitle
    assert nbs('A Texas Reckoners Novel', S(('Reckoners', '4')), AS(('Reckoners', '4'), ('Texas Reckoners series', '1')), 'English', 'Lux') == ''
    assert nbs('Eisenhorn: Warhammer 40,000 Book 4', S(('Eisenhorn', '4')), AS(('Eisenhorn', '4')), 'English', 'The Magos') == ''
    assert nbs('A LitRPG Adventure', S(('The Primal Hunter', '7')), AS(('The Primal Hunter', '7')), 'English', 'The Primal Hunter 7') == 'A LitRPG Adventure'
    assert nbs('Shadow of Terra, Book 2', S(('The Duchy of Terra', '8')), AS(('The Duchy of Terra', '8'), ('Shadow of Terra', '2')), 'English', 'X') == 'Shadow of Terra, Book 2'


def test_f617_new_book_subtitle_real_step():
    p = _product('B0979GG9T2', 'Lux', 'A Texas Reckoners Novel', [('Reckoners', '4'), ('Texas Reckoners series', '1')], minutes=834,
                 author='Brandon Sanderson', narrator='MacLeod Andrews')
    assert last(run_book('Lux', None, 'Reckoners', '4', p, author='Brandon Sanderson', narrator='MacLeod Andrews'), 'subtitle') is None
    p = _product('B0SIEGE006', 'The Siege of Macindaw', 'Book Six', [("Ranger's Apprentice (published order)", '6'), ("Ranger's Apprentice (chronological order)", '7')], minutes=554)
    assert last(run_book('The Siege of Macindaw', None, "Ranger's Apprentice (chronological order)", '7', p), 'subtitle') is None
    p = _product('B0MAGOS004', 'The Magos', 'Eisenhorn: Warhammer 40,000 Book 4', [('Eisenhorn', '4')], minutes=1204)
    assert last(run_book('The Magos', None, 'Eisenhorn', '4', p), 'subtitle') is None
    p = _product('B0SILVER04', 'Silverborn', "The Mystery of Morrigan Crow Book 4: Step boldly into this fantastical children's series", [('Nevermoor', '4')], minutes=1093)
    assert last(run_book('Silverborn', None, 'Nevermoor', '4', p), 'subtitle') is None
    # control: a real Audible subtitle of a new book is still taken
    p = _product('B0REALSUB1', 'The Hidden Gate', 'A Tale of Two Cities Reborn', [('Gatekeepers', '2')], minutes=700)
    assert last(run_book('The Hidden Gate', None, 'Gatekeepers', '2', p), 'subtitle') == 'A Tale of Two Cities Reborn'


def test_f617_new_book_title_keeps_article():
    A.SERIES_BOOKS.clear()
    for t_, at_, n_ in (('The Sixth Realm, Part 1', 'Sixth Realm Part 1', '6'), ('The Sixth Realm, Part 2', 'Sixth Realm, Part 2', '7'),
                        ('The Seventh Realm, Part 1', 'Seventh Realm Part 1', '8')):
        p = _product(f'B0TENR000{n_}', at_, None, [('The Ten Realms', n_)], minutes=813, author='Michael Chatfield', narrator='Neil Hellegers')
        c = run_book(t_, None, 'The Ten Realms', n_, p, author='Michael Chatfield', narrator='Neil Hellegers')
        assert last(c, 'title') is None, c
    # control: file junk / file-name case still takes Audible's title
    p = _product('B0GUARDS01', 'Guards! Guards!', None, [('Discworld', '8')], minutes=660)
    assert last(run_book('GUARDS! GUARDS!', None, 'Discworld', '8', p), 'title') == 'Guards! Guards!'


def test_f617_label_title_keeps_volume_name():
    A.SERIES_BOOKS.clear()
    p = _product('B0BLACKS02', 'Black Summoner: Volume 2', 'Black Summoner, Volume 2', [('Black Summoner', '2')], minutes=406)
    c = run_book('Black Summoner: Volume 2', 'The False Champions', 'Black Summoner', '2', p)
    assert last(c, 'subtitle') is None, c
    p = _product('B0FARAWA02', 'The Faraway Paladin: Volume 2', 'The Faraway Paladin, Volume 2', [('The Faraway Paladin', '2')], minutes=439)
    c = run_book('The Faraway Paladin: Volume 2', 'The Archer of Beast Woods', 'The Faraway Paladin', '2', p)
    assert last(c, 'subtitle') is None, c


def test_f617_own_audible_tagline_kept():
    A.SERIES_BOOKS.clear()
    p = _product('B0BEAST001', 'Mark of the Founder: A litRPG Saga', 'Beastborne, Book 1', [('Beastborne', '1')], minutes=1773)
    c = run_book('Mark of the Founder', 'A litRPG Saga', 'Beastborne', '1', p)
    assert last(c, 'subtitle') in (None, 'A LitRPG Saga'), c  # kept (F609 may give the genre word its own spelling)
    # F170 unchanged: an empty subtitle does not take Audible's marketing tail without the series' volumes (no siblings)
    p = _product('B0SECOND02', 'The Second Realm', 'A Military Portal Fantasy LitRPG Series', [('The Ten Realms', '2')], minutes=900)
    c = run_book('The Second Realm', None, 'The Ten Realms', '2', p)
    assert not last(c, 'subtitle'), c
