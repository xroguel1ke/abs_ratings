"""Round 105 (field loop titles round 11, confirmation round 10, 2026-12-07): F599 a narrator tail without brackets in the title (' - Gesprochen
von Rufus Beck') goes and a subtitle 'Harry Potter N' on 'Harry Potter - Gesprochen von Rufus Beck' #N is the own label; F600 own-series
sequel taglines ("The sequel to 'The Book of the New Sun'") and taglines naming the series without 'World' / 'Universe' ('A First Law
Novel'); F601 the title is only the series name and the volume name is the subtitle (Infinity Blade 2); F602 a subtitle repeating the
title before ': '; F604 broken quoting from Audible; F605 '<name>: <subtitle>' split like the series' other volumes (Nevermoor 3); F606
the series field's spelling in a label title (A Practical Guide to Evil II); F607 Audible's bare sub-series label fills an empty subtitle
like another volume of that sub-series (Thomas Covenant 8). Real book step (process_queue, DRY_RUN) as in r104. Fails on b7b3984, passes
with the patch."""
import json, os, sqlite3, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A
import abs_series as B

HOST = 'api.audible.com'
LIB = 'L105'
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
    _N[0] += 1; iid = f"r105-{_N[0]}"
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


def test_f599_narrator_tail_and_own_label_subtitle():
    HP = 'Harry Potter - Gesprochen von Rufus Beck'
    _siblings(HP, [(2, 'Harry Potter und die Kammer des Schreckens - Gesprochen von Rufus Beck', 'Harry Potter 2',
                    'Harry Potter und die Kammer des Schreckens - Gesprochen von Rufus Beck', 'Harry Potter 2')], author='J.K. Rowling')
    t = 'Harry Potter und der Stein der Weisen - Gesprochen von Rufus Beck'
    p = _product('B01M02FJ7A', t, 'Harry Potter 1', HP, '1', author='J.K. Rowling', narrator='Rufus Beck')
    c = run_book(t, 'Harry Potter 1', HP, '1', p, author='J.K. Rowling', narrator='Rufus Beck')
    assert last(c, 'title') == 'Harry Potter und der Stein der Weisen', c
    assert last(c, 'subtitle') == '', c
    c = run_book('Harry Potter und der Stein der Weisen', '', HP, '1', p, author='J.K. Rowling', narrator='Rufus Beck')
    assert last(c, 'title') is None and not last(c, 'subtitle'), c  # stable: Audible's title / subtitle do not come back
    e = A.title_edition580
    assert e('Der Hobbit - Gelesen von Gert Heidenreich') == 'Der Hobbit'
    assert e('The Hobbit - Narrated by Andy Serkis') == 'The Hobbit'
    assert e('Read by Moonlight') is None and e('The Hobbit') is None  # no tail / only the marker
    cl = lambda sub, *ser: B.clean_series_label_subtitle(sub, S(*ser), 'English')
    assert cl('Harry Potter 1', ('Harry Potter (Narrated by Stephen Fry)', '1')) == ''
    assert cl('Harry Potter 2', (HP, '1')) == 'Harry Potter 2'  # another number stays here (F570 decides)


def test_f600_sequel_and_base_name_taglines():
    cl = lambda sub, *ser: B.clean_series_label_subtitle(sub, S(*ser), 'English')
    assert cl("The sequel to 'The Book of the New Sun'", ('The Book of the New Sun', '5')) == ''
    assert cl('A sequel to The Hunger Games', ('The Hunger Games', '4')) == ''
    assert cl('A First Law Novel', ('First Law World', '5')) == ''
    assert cl('A Halo Novel', ('Halo Universe', '3')) == ''
    # decided keeps / not the own series / collections
    assert cl('A Companion to Seraphina', ('Seraphina Series', '2')) == 'A Companion to Seraphina'
    assert cl('A Three-Body Problem Novel', ("The Remembrance of Earth's Past", '4')) == 'A Three-Body Problem Novel'
    assert cl("The sequel to 'The Hobbit'", ('The Lord of the Rings', '1')) == "The sequel to 'The Hobbit'"
    assert cl('Stories from the World of The First Law', ('First Law World', '7')) == 'Stories from the World of The First Law'
    p = _product('B07DM7756K', 'The Urth of the New Sun', "The sequel to 'The Book of the New Sun'", 'The Book of the New Sun', '5', author='Gene Wolfe')
    _siblings('The Book of the New Sun', [(1, 'The Shadow of the Torturer', '', 'The Shadow of the Torturer', '')], author='Gene Wolfe')
    c = run_book('The Urth of the New Sun', "The sequel to 'The Book of the New Sun'", 'The Book of the New Sun', '5', p, author='Gene Wolfe')
    assert last(c, 'subtitle') == '', c


def test_f601_series_name_title_takes_the_volume_name():
    _siblings('Infinity Blade', [(1, 'Awakening', '', 'Infinity Blade: Awakening', '')], author='Brandon Sanderson')
    p = _product('B0798QRTTK', 'Infinity Blade', 'Redemption', 'Infinity Blade', '2', author='Brandon Sanderson')
    c = run_book('Infinity Blade', 'Redemption', 'Infinity Blade', '2', p, author='Brandon Sanderson')
    assert last(c, 'title') == 'Redemption' and last(c, 'subtitle') == '', c
    c = run_book('Redemption', '', 'Infinity Blade', '2', p, author='Brandon Sanderson')
    assert last(c, 'title') is None and not last(c, 'subtitle'), c  # stable: no F565 / new-book refill
    # siblings with the series name in the title ('Black Summoner: Volume 1') or a tagline subtitle: stays
    _siblings('Black Summoner', [(1, 'Black Summoner: Volume 1', 'Contract', 'Black Summoner: Volume 1', 'Contract')])
    assert A.series_name_title601(LIB, 'k', S(('Black Summoner', '2')), 'Black Summoner', 'The False Champions') is None
    _siblings('Ink & Sigil', [(2, 'Paper & Blood', '', 'Paper & Blood', '')])
    assert A.series_name_title601(LIB, 'k', S(('Ink & Sigil', '1')), 'Ink & Sigil', 'From the World of the Iron Druid Chronicles') is None


def test_f602_subtitle_repeating_the_title():
    p = _product('B0D3G9F94G', 'I Had That Same Dream Again', 'I Had That Same Dream Again: The Complete Manga Collection', 'I Had That Same Dream Again', '1',
                 author='Yoru Sumino')
    A.SERIES_BOOKS.clear()
    c = run_book('I Had That Same Dream Again', 'I Had That Same Dream Again: The Complete Manga Collection', 'I Had That Same Dream Again', '1', p, author='Yoru Sumino')
    assert last(c, 'subtitle') == 'The Complete Manga Collection', c
    c = run_book('I Had That Same Dream Again', 'The Complete Manga Collection', 'I Had That Same Dream Again', '1', p, author='Yoru Sumino')
    assert last(c, 'subtitle') is None, c


def test_f604_broken_quotes():
    q = B.fix_quotes604
    assert q('Includes \'Duel"" and ""Throttle""') == "Includes 'Duel' and 'Throttle'"
    assert q('Includes "Duel\' and "Throttle"') == 'Includes "Duel" and "Throttle"'
    for ok in ("Ender's Game", 'The "Best" of', "Rock 'n' Roll", "The Witches' Sabbath", None, ''):
        assert q(ok) == ok


def test_f605_split_like_the_series():
    _siblings('Nevermoor', [(1, 'The Trials of Morrigan Crow', '', 'The Trials of Morrigan Crow', ''),
                            (2, 'Wundersmith', 'The Calling of Morrigan Crow', 'Wundersmith', 'The Calling of Morrigan Crow')], author='Jessica Townsend')
    p = _product('1549124161', 'Hollowpox: The Hunt for Morrigan Crow', None, 'Nevermoor', '3', author='Jessica Townsend')
    c = run_book('Hollowpox: The Hunt for Morrigan Crow', None, 'Nevermoor', '3', p, author='Jessica Townsend')
    assert last(c, 'title') == 'Hollowpox' and last(c, 'subtitle') == 'The Hunt for Morrigan Crow', c
    c = run_book('Hollowpox', 'The Hunt for Morrigan Crow', 'Nevermoor', '3', p, author='Jessica Townsend')
    assert last(c, 'title') is None and last(c, 'subtitle') is None, c
    # Clariel: the sibling's subtitle has another pattern - stays (subtitle loop 2026-11-15); a sibling keeping '<name>: <sub>' - stays
    _siblings('Abhorsen', [(2, 'Lirael', 'Daughter of the Clayr', 'Lirael', 'Daughter of the Clayr')])
    assert A.split_title605(LIB, 'k', S(('Abhorsen', '4')), 'Clariel: The Lost Abhorsen', '') is None
    _siblings('Nevermoor', [(2, 'Wundersmith', 'The Calling of Morrigan Crow', '', ''), (4, 'Silverborn: The Mystery of Morrigan Crow', '', '', '')])
    assert A.split_title605(LIB, 'k', S(('Nevermoor', '3')), 'Hollowpox: The Hunt for Morrigan Crow', '') is None


def test_f606_series_spelling_in_label_title():
    _siblings('A Practical Guide to Evil', [(1, 'A Practical Guide to Evil I', '', 'A Practical Guide to Evil I', 'A Practical Guide to Evil, Book 1')], author='ErraticErrata')
    p = _product('B0GZLVK361', 'A Practical Guide To Evil II', None, 'A Practical Guide to Evil', '2', author='ErraticErrata')
    c = run_book('A Practical Guide To Evil II', None, 'A Practical Guide to Evil', '2', p, author='ErraticErrata')
    assert last(c, 'title') == 'A Practical Guide to Evil II', c
    c = run_book('A Practical Guide to Evil II', None, 'A Practical Guide to Evil', '2', p, author='ErraticErrata')
    assert last(c, 'title') is None, c
    f = lambda t, num: A.title_case606(LIB, 'k', S(('A Practical Guide to Evil', num)), t)
    assert f('A Practical Guide To Evil III', '2') is None  # another number
    assert f('A Practical Guide To Evil: Book 2', '2') is None  # no bare label title


def test_f607_bare_subseries_label_fill():
    TC = 'The Chronicles of Thomas Covenant'
    LC = 'Last Chronicles of Thomas Covenant'
    _siblings(TC, [(9, 'Against All Things Ending', 'The Last Chronicles of Thomas Covenant, Book 3', 'Against All Things Ending', 'The Last Chronicles of Thomas Covenant, Book 3'),
                   (10, 'The Last Dark', '', 'The Last Dark', '')], author='Stephen R. Donaldson')
    p = _product('B097YXJ3FV', 'Fatal Revenant', 'The Last Chronicles of Thomas Covenant, Book 2', TC, '8', author='Stephen R. Donaldson', minutes=1961)
    p['series'] = [{'title': LC, 'sequence': '2', 'asin': 'SLC'}, {'title': TC, 'sequence': '8', 'asin': 'STC'}]
    c = run_book('Fatal Revenant', None, TC, '8', p, author='Stephen R. Donaldson', minutes=1983)  # 22 min off: the label names the work (F594)
    assert last(c, 'subtitle') == 'The Last Chronicles of Thomas Covenant, Book 2', c
    c = run_book('Fatal Revenant', 'The Last Chronicles of Thomas Covenant, Book 2', TC, '8', p, author='Stephen R. Donaldson', minutes=1983)
    assert last(c, 'subtitle') is None, c
    f = lambda sub, aser: A.subseries_label607(LIB, 'k', S((TC, '8')), sub, aser)
    ok_ser = [{'name': LC, 'part': '2'}, {'name': TC, 'part': '8'}]
    assert f('The Last Chronicles of Thomas Convenant', ok_ser) is None  # no number (#7 on Audible)
    assert f('The Last Chronicles of Thomas Covenant, Book 2', [{'name': LC, 'part': '2'}, {'name': TC, 'part': '7'}]) is None  # another volume
    assert f('The Last Chronicles of Thomas Covenant, Book 2', [{'name': LC, 'part': '3'}, {'name': TC, 'part': '8'}]) is None
    _siblings(TC, [(10, 'The Last Dark', '', 'The Last Dark', '')])
    assert f('The Last Chronicles of Thomas Covenant, Book 2', ok_ser) is None  # no library volume carries the sub-series label
