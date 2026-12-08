"""Round 124 (field loop 'year' round 1, 2026-12-08): F623 - Hardcover's earlier first release was thrown away when ONE of its two year
checks failed, so the book kept Audible's release of this recording (audit p123, 'vs_hc:skipped_differs' / 'late_outlier_audio_year').
Recorded inputs (results.json / run logs of the last runs, hardcover_cache.json slugs): Die Furcht des Weisen 1 2012 / The Wise Man's
Fear 2011 (title 0.38, tied by cache), Brennende Spiegel 2020 / The Burning White, Part 1 2019, Artemis Fowl 2004 / 2001, How to Break a
Dragon's Heart 2013 / 2009, Escape 2016 / 1995, Monolith 2024 / 2023 (title check), Secrets of the Deep 2024 / 2016 (edition check:
editions 2016, 2023; Gryphon Chronicles 4 = 2014, 6 = 2019).
Controls: a Hardcover year after Audible's release, another work (low match / no series confirmation), the neighbours that disagree
(Mission of Honor 2001 between 2005 and 2012, BuyMort, Make Me King, The Last Shadow without a next volume), both checks failed, the year
in ABS not the recording's (Perfect Blue 2018, Extinction 2004), lock_year / lock_metadata / lock_all.
Real book step (process_queue, DRY_RUN) as in r120. Fails on 6921e2f, passes with the patch."""
import json, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'
LIB = 'L124'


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


def _list(iid, title, author, series, year, lang='English'):
    """The book as the minified library listing gives it (note_listing_item -> SERIES_BOOKS with its year)."""
    A.note_listing_item(LIB, {'id': iid, 'relPath': f'{author}/{series[0]}/{title}' if series else f'{author}/{title}', 'media': {'duration': 1, 'metadata': {
        'title': title, 'authorName': author, 'narratorName': 'Ann Reader', 'language': lang, 'asin': None, 'publishedYear': year,
        'seriesName': f'{series[0]} #{series[1]}' if series else None}}})


def _product(asin, title, author, release, series=None, lang='english', minutes=600):
    return {'asin': asin, 'title': title, 'authors': [{'name': author}], 'narrators': [{'name': 'Ann Reader'}], 'runtime_length_min': minutes,
            'language': lang, 'publisher_name': 'Some Audio', 'release_date': release, 'rating': {},
            'series': [{'title': series[0], 'sequence': series[1], 'asin': 'S124'}] if series else []}


def _hc(title, author, year, eds, series=None, source='search', hid=124):
    return {'id': hid, 'slug': f'hc-{hid}', 'url': f'https://hardcover.app/books/hc-{hid}', 'source': source, 'title': title, 'alts': [],
            'authors': [author], 'val': 4.0, 'count': 50, 'series': [(series[0], int(series[1]))] if series else [], 'genre_votes': None,
            'year': year, 'edition_years': eds, 'contributions': []}


def run_book(title, author, year, product, hc, series=None, lang='English', tags=None, neighbours=(), hc_editions=None, fresh=True):
    """One library book through process_queue (DRY_RUN), Hardcover's result given. neighbours = [(title, number, year)] of the same series
    in the library listing. hc_editions = the editions Hardcover would list for the language check (hc_query). Returns [(source, updates)]."""
    _N[0] += 1; iid = f"r124-{_N[0]}"
    sname = (f'{series[0]} {_N[0]}' if fresh else series[0]) if series else None  # a fresh series per test: no neighbours from another test
    for i_, (t_, q_, y_) in enumerate(neighbours): _list(f'{iid}-n{i_}', t_, author, (sname, q_), y_, lang)
    _list(iid, title, author, (sname, series[1]) if series else None, year, lang)
    if series:
        product = dict(product, series=[{'title': sname, 'sequence': series[1], 'asin': 'S124'}])
        hc = dict(hc, series=[(sname, n_) for _, n_ in hc['series']]) if hc.get('series') else hc
    md = {'title': title, 'subtitle': None, 'authors': [{'name': author}], 'narrators': ['Ann Reader'], 'asin': product['asin'], 'genres': [],
          'publisher': 'Some Audio', 'publishedYear': year, 'description': '', 'isbn': None, 'language': lang, 'explicit': False,
          'abridged': False, 'series': [{'id': 's124', 'name': sname, 'sequence': series[1]}] if series else []}
    item = {'id': iid, 'libraryId': LIB, 'relPath': f'{author}/{title}', 'path': '/books/x', 'mediaType': 'book', 'tags': list(tags or []),
            'addedAt': (time.time() - 400 * 86400) * 1000,
            'media': {'metadata': md, 'duration': product['runtime_length_min'] * 60, 'tags': list(tags or []), 'audioFiles': [], 'chapters': [], 'coverPath': None}}
    calls, orig = [], A.abs_update
    saved = (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
             A.get_hardcover_data, A.hc_query, requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep)

    def rec(iid_, key, title_, updates, old_meta, source, *a, **k):
        calls.append((source, dict(updates or {})))
        return orig(iid_, key, title_, updates, old_meta, source, *a, **k)
    try:
        A.abs_session, A.DRY_RUN, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.HARDCOVER_ENABLED = _FakeABS({iid: item}), True, False, True, True
        A.aud_prefetch = lambda items: None; A.hc_prefetch = lambda keys: None
        A.get_hardcover_data = lambda *a, **k: (dict(hc), 'found')
        A.hc_query = lambda q, v=None, *a, **k: {'editions': list(hc_editions or [])} if 'editions(' in q else None
        A.throttle = lambda *a, **k: None; A.BASE_SLEEP = 0; time.sleep = lambda *a, **k: None
        requests.sessions.Session.request = _offline
        A.abs_update = rec
        A.AUD_PREFETCH[(HOST, product['asin'])] = product
        A.process_queue([{'id': iid, '_lib': LIB, 'media': item['media']}], {}, {}, {})
    finally:
        A.abs_update = orig
        (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
         A.get_hardcover_data, A.hc_query, requests.sessions.Session.request, A.throttle, A.BASE_SLEEP, time.sleep) = saved
    return calls


def years(calls): return [u['publishedYear'] for s, u in calls if s == 'book_year' and 'publishedYear' in u]


R = A.hc_year_relaxed


# ------------------------------------------------------------------------------------------------- unit: the recorded log values
def test_f623_recorded_title_check_cases_taken():
    # (hy, ABS year, Audible release year, hy_ok, plausible, cross-check line, editions, neighbours, Hardcover title, ABS title)
    assert R('2011', '2012', 2012, False, True, "title 0.38, author ✓, tied by cache", [], (2007, None), "The Wise Man's Fear", 'Die Furcht des Weisen 1')
    assert R('2019', '2020', 2020, False, True, "title 0.28, author ✓, tied by cache", [], (2015, 2020), 'The Burning White, Part 1', 'Brennende Spiegel')
    assert R('2001', '2004', 2004, False, True, "title 0.68, author ✓, same series and number, title words contained", [], (None, 2002),
             'Artemis Fowl', 'Artemis Fowl')
    assert R('2009', '2013', 2013, False, True, "title 0.64, author ✓, same series and number, title words contained", [], (2008, 2011),
             "How to Break a Dragon's Heart: How to Train Your Dragon, Book 8", "How to Break a Dragon's Heart")
    assert R('1995', '2016', 2016, False, True, "title 1.15, author ✓, same series and number", [], (1986, None), 'Escape: The Love Story from Whirlwind', 'Escape')
    assert R('2023', '2024', 2024, False, True, "title 0.44, author ✓, same series and number", [], (2021, None), 'Monolith: A Cultivation Fantasy Epic', 'Monolith')


def test_f623_recorded_edition_check_cases():
    ok = R('2016', '2024', 2024, True, False, "title 1.15, author ✓, same series and number", [2016, 2023], (2014, 2019), 'Secrets of the Deep', 'Secrets Of The Deep')
    assert ok and 'edition check waived' in ok
    cc = "title 1.15, author ✓, same series and number"
    assert R('2001', '2010', 2010, True, False, cc, [2001, 2010], (2005, 2012), '', '') is None        # Mission of Honor: before #11 (2005)
    assert R('2016', '2024', 2024, True, False, cc, [2016, 2024], (2023, 2025), '', '') is None        # BuyMort
    assert R('2000', '2020', 2020, True, False, cc, [2000, 2019], (2014, 2021), '', '') is None        # Make Me King
    assert R('2008', '2021', 2021, True, False, cc, [2008, 2021], (2007, None), '', '') is None        # The Last Shadow: no next volume
    assert R('2014', '2022', 2022, True, False, cc, [2014, 2022], (2022, 2022), '', '') is None        # Hunger (Unbound 2 / 4 = 2022)
    assert R('2002', '2025', 2025, True, False, cc, [2002, 2025], (None, None), '', '') is None        # Daughter of Chaos: no neighbours
    assert R('2017', '2023', 2023, True, False, cc, [2023], (2016, 2024), '', '') is None              # Dragonslayer: no edition of 2017
    assert R('2001', '2012', 2012, True, False, 'title 1.15, author ✓', [2001, 2012, 2013], (None, 2015), '', '') is None  # The Rook
    assert R('2016', '2024', 2024, True, False, 'title 1.15, author ✓', [2016, 2023], (2014, 2019), '', '') is None  # no series confirmation


def test_f623_controls_never_later_than_audible_and_same_work():
    cc = "title 0.64, author ✓, same series and number, title words contained"
    # Hardcover later than Audible's release of this recording / not earlier than the ABS year
    assert R('2014', '2013', 2013, False, True, cc, [], (None, None)) is None
    assert R('2013', '2013', 2013, False, True, cc, [], (None, None)) is None
    # the ABS year is not this recording's release (Perfect Blue 2018 / 2024, Extinction 2004 / 2013): never touched here
    assert R('1991', '2018', 2024, False, True, "title 1.15, author ✓, same series and number", [], (None, None)) is None
    assert R('1997', '2004', 2013, True, False, "title 1.15, author ✓", [1997, 2004, 2010], (2003, 2004)) is None
    # another work: no author match / no confirmation of the work (The Shawshank Redemption 0.74, King Noir) / a collection
    assert R('2009', '2013', 2013, False, True, "title 0.64, author ✗, same series and number", [], (None, None)) is None
    assert R('2009', '2013', 2013, False, True, "title 0.64, author ?, same series and number", [], (None, None)) is None
    assert R('1982', '2024', 2024, False, True, 'title 0.74, author ✓', [], (None, None)) is None
    assert R('2025', '2026', 2026, False, True, 'title 1.15, author ✓', [], (None, None)) is None
    assert R('2001', '2004', 2004, False, True, cc, [], (None, None), 'The Collected Stories', 'Artemis Fowl') is None
    # both checks failed / both passed (the normal path decides) / no valid year
    assert R('2009', '2013', 2013, False, False, cc, [2009], (2008, 2011)) is None
    assert R('2009', '2013', 2013, True, True, cc, [2009], (2008, 2011)) is None
    for bad in (('24', '2024', 2024), ('2009', '', 2013), ('2009', '2013', None), ('x', '2013', 2013)):
        assert R(bad[0], bad[1], bad[2], False, True, cc, [], (None, None)) is None
    # neighbours that disagree
    assert R('2009', '2013', 2013, False, True, cc, [], (2011, 2014)) is None
    assert R('2009', '2013', 2013, False, True, cc, [], (2004, 2007)) is None
    assert R('2009', '2013', 2013, False, True, cc, [], (2010, 2012))  # prev - 1 still fits


def test_f623_series_neighbour_years_from_the_listing():
    _list('nb-1', 'Book One', 'Ann Author', ('Nb Saga', '1'), '2008')
    _list('nb-2', 'Book Two', 'Ann Author', ('Nb Saga', '2'), '2010')
    _list('nb-25', 'Novella', 'Ann Author', ('Nb Saga', '2.5'), '2020')    # a novella / prequel: written later, never a neighbour
    _list('nb-3', 'Book Three', 'Ann Author', ('Nb Saga', '3'), '2013')
    _list('nb-5', 'Book Five', 'Ann Author', ('Nb Saga', '5'), ' 2016 junk')  # no clean year: skipped
    _list('nb-6', 'Book Six', 'Ann Author', ('Nb Saga', '6'), '2019')
    nb = lambda key, q: A.series_neighbour_years(LIB, f'{LIB}_{key}', [{'name': 'Nb Saga', 'sequence': q}])
    assert nb('nb-3', '3') == (2010, 2019)
    assert nb('nb-x', '2.1') == (2010, 2013)
    assert nb('nb-1', '1') == (None, 2010)
    assert nb('nb-6', '6') == (2013, None)
    assert nb('nb-x', '1-2') == (None, None) and A.series_neighbour_years(LIB, 'k', []) == (None, None)
    _list('nb-o', 'Other One', 'Ann Author', ('Nb Other', '1'), '2011')
    both = A.series_neighbour_years(LIB, f'{LIB}_nb-x', [{'name': 'Nb Saga', 'sequence': '4'}, {'name': 'Nb Other', 'sequence': '2'}])
    assert both == (2013, 2019)  # the strictest bounds of both series
    assert next(b for b in A.SERIES_BOOKS[(LIB, 'nb saga')] if b['key'] == f'{LIB}_nb-1')['year'] == '2008'


# ------------------------------------------------------------------------------------------------- the real book step
ESC = ('Escape: The Love Story from Whirlwind', 'James Clavell')


def _escape(**kw):
    """Escape (The Asian Saga #7): ABS 2016 = Audible's release 2016-03-15, Hardcover's 'Escape: The Love Story from Whirlwind' 1995 - the
    title check fails on the ABS title 'Escape', the cross-check ties it by series and number."""
    p = _product('B0R124ESC1', 'Escape', ESC[1], kw.pop('release', '2016-03-15'), series=('The Asian Saga', '7'))
    hc = _hc(ESC[0], ESC[1], kw.pop('hy', 1995), [1994, 1995, 1995, 2016], series=('The Asian Saga', '7'), hid=7)
    return run_book('Escape', ESC[1], kw.pop('year', '2016'), p, hc, series=('The Asian Saga', '7'),
                    neighbours=kw.pop('neighbours', [('Whirlwind', '6', '1986')]), **kw)


def test_f623_real_step_title_check_case_taken():
    hc = _hc(ESC[0], ESC[1], 1995, [1995], hid=7)
    assert not A.hc_year_title_ok(hc, 'Escape', 'Escape', 'title 1.15, author ✓, same series and number')  # the failing check of the log
    assert years(_escape()) == ['1995']


def test_f623_real_step_translation_taken():
    p = _product('B0R124FDW1', 'Die Furcht des Weisen 1', 'Patrick Rothfuss', '2012-12-13', series=('Die Königsmörder-Chronik', '2.1'), lang='german')
    hc = _hc("The Wise Man's Fear", 'Patrick Rothfuss', 2011, [2011, 2011, 2011, 2012], source='cache', hid=21)
    c = run_book('Die Furcht des Weisen 1', 'Patrick Rothfuss', '2012', p, hc, series=('Die Königsmörder-Chronik', '2.1'), lang='German',
                 neighbours=[('Der Name des Windes', '1', '2007')])
    assert years(c) == ['2011'], c


def test_f623_real_step_title_cleaned_in_the_same_run():
    """How to Break a Dragon's Heart / Monolith / Artemis Fowl: the run cut the own series name off the title ('How to Train Your Dragon: How
    to Break a Dragon's Heart' -> 'How to Break a Dragon's Heart'), the year check still compared the OLD title (0.64)."""
    t0, t1 = "How to Train Your Dragon: How to Break a Dragon's Heart", "How to Break a Dragon's Heart"
    hc = _hc("How to Break a Dragon's Heart: How to Train Your Dragon, Book 8", 'Cressida Cowell', 2009, [2009, 2009, 2010], series=('How to Train Your Dragon', '8'), hid=8)
    assert not A.hc_year_title_ok(hc, t0, t0, 'title 0.64, author ✓') and A.hc_year_title_ok(hc, t1, t0, 'title 0.64, author ✓')
    p = _product('B0R124DRG1', t0, 'Cressida Cowell', '2013-12-10', series=('How to Train Your Dragon', '8'))
    c, logs = [], []
    import logging

    class _H(logging.Handler):
        def emit(self, r): logs.append(r.getMessage())
    h = _H(); lg = logging.getLogger(); old = lg.level; lg.addHandler(h); lg.setLevel(logging.INFO)
    # #7 in the library = 2012: the relaxed rule (F623 neighbours) would NOT take 2009 - only the normal check on the cleaned title does
    try: c = run_book(t0, 'Cressida Cowell', '2013', p, hc, series=('How to Train Your Dragon', '8'), neighbours=[('How to Seize a Dragon\'s Jewel', '7', '2012')],
                      fresh=False)
    finally: lg.removeHandler(h); lg.setLevel(old)
    assert [u['title'] for _, u in c if 'title' in u][-1:] == [t1], c
    assert years(c) == ['2009'], (c, [x for x in logs if 'ear' in x])
    assert any("-> '2009' (first release of the book, Hardcover)" in x for x in logs), [x for x in logs if 'ear' in x]


def test_f623_real_step_edition_check_case_taken_and_language_checked():
    p = _product('B0R124SOD1', 'Secrets of the Deep', 'Jeremy Bryan', '2024-01-26', series=('The Gryphon Chronicles', '5'))
    hc = _hc('Secrets of the Deep', 'Jeremy Bryan', 2016, [2016, 2023, 2023, 2023], series=('The Gryphon Chronicles', '5'), hid=5)
    nb = [('The Lost Heir', '4', '2014'), ('Rise of the Gryphon', '6', '2019')]
    eng = [{'release_date': '2016-05-01', 'language': {'language': 'English'}}]
    assert years(run_book('Secrets Of The Deep', 'Jeremy Bryan', '2024', p, hc, series=('The Gryphon Chronicles', '5'), neighbours=nb, hc_editions=eng)) == ['2016']
    # the one 2016 edition is only a translation: not taken (hc_year_language_ok, unchanged)
    pol = [{'release_date': '2016-05-01', 'language': {'language': 'Polish'}}]
    assert years(run_book('Secrets Of The Deep', 'Jeremy Bryan', '2024', p, hc, series=('The Gryphon Chronicles', '5'), neighbours=nb, hc_editions=pol)) == []
    # no next volume in the library: the stray early edition is not taken (The Last Shadow)
    assert years(run_book('Secrets Of The Deep', 'Jeremy Bryan', '2024', p, hc, series=('The Gryphon Chronicles', '5'), neighbours=nb[:1], hc_editions=eng)) == []
    # the neighbours disagree (Mission of Honor 2001 between 2005 and 2012)
    assert years(run_book('Secrets Of The Deep', 'Jeremy Bryan', '2024', p, hc, series=('The Gryphon Chronicles', '5'),
                          neighbours=[('The Lost Heir', '4', '2018'), ('Rise of the Gryphon', '6', '2019')], hc_editions=eng)) == []


def test_f623_real_step_controls():
    # Hardcover later than Audible's release of this recording: rejected
    assert years(_escape(hy=2017)) == []
    # the ABS year is earlier than Audible's release (not the recording's year): not this rule's case, and never later
    assert years(_escape(year='2015')) == []
    # neighbours that disagree (#6 = 2010): rejected
    assert years(_escape(neighbours=[('Whirlwind', '6', '2010')])) == []
    # another work by the author (other number of the same series): the cross-check drops Hardcover - no year
    p = _product('B0R124ESC2', 'Escape', ESC[1], '2016-03-15', series=('The Asian Saga', '7'))
    other = _hc('Tai-Pan', ESC[1], 1966, [1966, 1966, 1967], series=('The Asian Saga', '2'), hid=71)
    assert years(run_book('Escape', ESC[1], '2016', p, other, series=('The Asian Saga', '7'), neighbours=[('Whirlwind', '6', '1986')])) == []
    # a low title match without series / translation confirmation (The Shawshank Redemption, 0.74): rejected
    p2 = _product('B0R124SHR1', 'The Shawshank Redemption', 'Stephen King', '2024-03-05')
    hc2 = _hc('Rita Hayworth and Shawshank Redemption', 'Stephen King', 1982, [1982, 1982, 1982, 1995], hid=82)
    assert years(run_book('The Shawshank Redemption', 'Stephen King', '2024', p2, hc2)) == []


def test_f623_real_step_locks():
    assert years(_escape()) == ['1995']  # the same book without a lock is changed (the controls below are real)
    for t in ('lock_year', 'lock_metadata', 'lock_all'):
        assert years(_escape(tags=[t])) == [], t
