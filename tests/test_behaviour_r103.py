"""Round 103 (field loop titles round 9, confirmation round 8, 2026-12-07; user decisions as given by the loop):
F592 'Life Reset' is Audible's own name of New Era Online (its subtitle label 'New Era Online: Life Reset, Book 2') - a title prefix naming it
is the own series: 'Life Reset: Hobnobbing' -> 'Hobnobbing', 'Life Reset: EvP: (Environment vs. Player)' -> 'EvP: (Environment vs.
Player)' (a name + its bracketed expansion is one volume name). F593 '(Farmer Mage, Book 2)' after the tagline on Battle Mage Farmer #2
is the own label (own number). F594 the sub-series label Audible gives the volume ('The Spine of the World: Legend of Drizzt: Paths of
Darkness, Book 2', Homeland's subtitle) fills an empty subtitle in Drizzt's form, the F170 drop and the 'number of another volume' rule
keep it. F595 'Slow Living LitRPG' (no article) = the series' 'A Slow Living LitRPG'. F596 'A Short Story from the World of His Dark
Materials and The Book of Dust' = own-series tagline. F597 bare 'Vigor Mortis' #1 -> Audible's 'Vigor Mortis: Volume 1' like 2-4.
Audit: a stale Audible product (ASIN no longer the book's: Imaginary Friends) is ignored like the book step's F480.
Real book step (process_queue, DRY_RUN) as in r101 / r102. Fails on b6cfc9b, passes with the patch."""
import json, os, sqlite3, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A
import abs_series as B

HOST = 'api.audible.com'
LIB = 'L103'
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
    _N[0] += 1; iid = f"r103-{_N[0]}"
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


NEO = [(1, 'Life Reset', 'A LitRPG Novel', 'Life Reset: A LitRPG Novel', 'New Era Online, Book 1'),
       (4, 'Human Resource', '', 'Life Reset: Human Resource', 'New Era Online, Book 4'),
       (5, 'Conquest', '', 'Life Reset: Conquest', 'Life Reset - Neo, Book 5'),
       (6, 'Salvation', '', 'Life Reset: Salvation', 'New Era Online, Book 6')]


def test_f592_audibles_own_series_name_in_front():
    _siblings('New Era Online', NEO + [(2, 'Life Reset: EvP: (Environment vs. Player)', '', 'Life Reset: EvP: (Environment vs. Player)',
                                        'New Era Online: Life Reset, Book 2')], author='Shemer Kuznits')
    p = _product('B0FY3R9RP9', 'Life Reset: Hobnobbing', 'New Era Online: Life Reset, Book 3', 'New Era Online', '3', author='Shemer Kuznits')
    c = run_book('Life Reset: Hobnobbing', None, 'New Era Online', '3', p, author='Shemer Kuznits')
    assert last(c, 'title') == 'Hobnobbing', c
    assert not last(c, 'subtitle'), c
    c = run_book('Hobnobbing', None, 'New Era Online', '3', p, author='Shemer Kuznits')
    assert last(c, 'title') is None, c  # nothing brings the prefix back
    p = _product('B0FY3PSSBP', 'Life Reset: EvP: (Environment vs. Player)', 'New Era Online: Life Reset, Book 2', 'New Era Online', '2', author='Shemer Kuznits')
    c = run_book('Life Reset: EvP: (Environment vs. Player)', None, 'New Era Online', '2', p, author='Shemer Kuznits')
    assert last(c, 'title') == 'EvP: (Environment vs. Player)', c


def test_f592_alias_names_and_guards():
    A.SERIES_BOOKS.clear()
    al = lambda sub, ser: [x['name'] for x in A.aud_series_aliases592(LIB, 'k', ser, sub)]
    assert al('New Era Online: Life Reset, Book 2', S(('New Era Online', '2'))) == ['Life Reset']
    assert al('Life Reset - Neo, Book 5', S(('New Era Online', '5'))) == ['Life Reset - Neo']
    assert al('New Era Online, Book 4', S(('New Era Online', '4'))) == []  # the own name itself
    assert al('Legend of Drizzt: Paths of Darkness, Book 2', S(('Legend of Drizzt', '12'))) == []  # a sub-series number
    assert al('Forgotten Realms: The Sellswords, Book 1', S(('Legend of Drizzt', '1'))) == []  # head is no own series
    assert al('Star Wars: The Thrawn Trilogy, Book 2', S(('Star Wars - The Thrawn Trilogy - Legends', '2'))) == []
    # the siblings' Audible labels count (Conquest #5's 'Life Reset - Neo' alone would not name 'Life Reset')
    _siblings('New Era Online', NEO + [(3, 'Hobnobbing', '', 'Life Reset: Hobnobbing', 'New Era Online: Life Reset, Book 3')])
    assert 'Life Reset' in al('Life Reset - Neo, Book 5', S(('New Era Online', '5')))
    # a franchise prefix that is not the series stays (F574 as before); one-word / generic rests stay
    ser = S(('New Era Online', '5')) + A.aud_series_aliases592(LIB, 'k', S(('New Era Online', '5')), 'Life Reset - Neo, Book 5')
    assert A.own_prefix_title574('Life Reset: Conquest', ser) == 'Conquest'
    assert A.own_prefix_title574('Star Wars: Dark Force Rising', S(('Star Wars - The Thrawn Trilogy - Legends', '2'))) is None
    assert A.own_prefix_title574('Life Reset: Final', ser) is None
    # a name + bracketed expansion is one volume name; a rest split again by ': ' / ' - ' stays (regress 2026-12-07)
    assert A.own_prefix_title574('Life Reset: EvP: (Environment vs. Player)', ser) == 'EvP: (Environment vs. Player)'
    assert A.own_prefix_title574('Die Queen: Elizabeth II. - Als Monarchin', S(('Die Queen', None))) is None


def test_f593_bracketed_label_under_another_name_with_own_number():
    bmf = S(('Battle Mage Farmer', '2'))
    assert A.own_label_bracket589('A Fantasy LitRPG Adventure (Farmer Mage, Book 2)', bmf) == 'A Fantasy LitRPG Adventure'
    assert A.own_label_bracket589('A Fantasy LitRPG Adventure (Farmer Mage, Book 3)', bmf) is None  # another number: not ours
    assert A.own_label_bracket589('A Fantasy LitRPG Adventure (Another Saga, Book 2)', bmf) is None  # another series' label
    assert A.own_label_bracket589('We Are Legion (We Are Bob)', S(('Bobiverse', '1'))) is None
    vols = [(i, t, 'A Fantasy LitRPG Adventure', t, f'A Fantasy LitRPG Adventure (Battle Mage Farmer, Book {i})')
            for i, t in ((1, 'Domestication'), (3, 'Cultivation'), (4, 'Fermentation'), (5, 'Transformation'))]
    _siblings('Battle Mage Farmer', vols + [(6, 'Preservation', '', 'Preservation', 'Battle Mage Farmer, Book 6')], author='Rhett C. Bruno')
    p = _product('B0BMF00002', 'Germination', 'A Fantasy LitRPG Adventure (Farmer Mage, Book 2)', 'Battle Mage Farmer', '2', author='Rhett C. Bruno')
    c = run_book('Germination', None, 'Battle Mage Farmer', '2', p, author='Rhett C. Bruno')
    assert last(c, 'subtitle') == 'A Fantasy LitRPG Adventure', c


DRIZZT = [(2, 'Exile', 'Legend of Drizzt: Dark Elf Trilogy, Book 2'), (3, 'Sojourn', 'Legend of Drizzt: Dark Elf Trilogy, Book 3'),
          (4, 'The Crystal Shard', 'Legend of Drizzt: Icewind Dale Trilogy, Book 1'), (11, 'The Silent Blade', 'Legend of Drizzt: Paths of Darkness, Book 1'),
          (14, 'Servant of the Shard', 'Forgotten Realms: The Sellswords, Book 1'), (31, 'Archmage', 'Legend of Drizzt: Homecoming, Book I'),
          (34, 'Timeless', '')]


def _drizzt(extra=()):
    _siblings('Legend of Drizzt', [(i, t, s, t, s) for i, t, s in DRIZZT] + list(extra), author='R. A. Salvatore')


def test_f594_subseries_label_from_audibles_title_tail():
    _drizzt([(13, 'Sea of Swords', '', 'Sea of Swords: Legend of Drizzt: Paths of Darkness, Book 3', '')])
    p = _product('B0DRZ00012', 'The Spine of the World: Legend of Drizzt: Paths of Darkness, Book 2', None, 'Legend of Drizzt', '12', author='R. A. Salvatore')
    c = run_book('The Spine of the World', None, 'Legend of Drizzt', '12', p, author='R. A. Salvatore')
    assert last(c, 'subtitle') == 'Legend of Drizzt: Paths of Darkness, Book 2', c
    assert last(c, 'title') is None, c
    # the next run (same recording, no Audible subtitle): neither the 'number of another volume' rule nor F170 takes it back
    c = run_book('The Spine of the World', 'Legend of Drizzt: Paths of Darkness, Book 2', 'Legend of Drizzt', '12', p, author='R. A. Salvatore')
    assert last(c, 'subtitle') is None, c


def test_f594_subseries_label_from_audibles_subtitle_any_runtime():
    _drizzt()
    p = _product('B00BW5V1FU', 'Homeland', 'Legend of Drizzt: Dark Elf Trilogy, Book 1', 'Legend of Drizzt', '1', minutes=648, author='R. A. Salvatore')
    c = run_book('Homeland', None, 'Legend of Drizzt', '1', p, author='R. A. Salvatore', minutes=617)  # 31 min off like #2 / #3
    assert last(c, 'subtitle') == 'Legend of Drizzt: Dark Elf Trilogy, Book 1', c
    c = run_book('Homeland', 'Legend of Drizzt: Dark Elf Trilogy, Book 1', 'Legend of Drizzt', '1', p, author='R. A. Salvatore', minutes=617)
    assert last(c, 'subtitle') is None, c


def test_f594_guards():
    _drizzt()
    f = lambda sub, num, aser: A.subseries_label594(LIB, 'k', S(('Legend of Drizzt', num)), 'X', 'X', sub, aser)
    assert f('Legend of Drizzt: Homecoming, Book 2', '32', [{'name': 'Legend of Drizzt', 'part': '32'}]) == 'Legend of Drizzt: Homecoming, Book II'  # the style
    assert f('Legend of Drizzt: Paths of Darkness, Book 2', '12', [{'name': 'Legend of Drizzt', 'part': '13'}]) is None  # Audible: another volume
    assert f('Legend of Drizzt: Paths of Darkness, Book 2', '12', []) is None
    assert f('Forgotten Realms: The Sellswords, Book 2', '15', [{'name': 'Legend of Drizzt', 'part': '15'}]) is None  # not the series' form
    # a series whose volumes do not carry sub-series labels: nothing
    _siblings('Legend of Drizzt', [(i, t, '', t, s) for i, t, s in DRIZZT], author='R. A. Salvatore')
    assert f('Legend of Drizzt: Paths of Darkness, Book 2', '12', [{'name': 'Legend of Drizzt', 'part': '12'}]) is None


def test_f595_tagline_without_article():
    _siblings('Sowing Season', [(1, 'Casual Farming', '', 'Casual Farming', 'Slow Living LitRPG (Sowing Season, Book 1)'),
                                (3, 'Casual Farming 3', 'A Slow Living LitRPG', 'Casual Farming 3', 'A Slow Living LitRPG (Sowing Season)'),
                                (4, 'Casual Farming 4', '', 'Casual Farming 4', 'Sowing Season')], author='Aiden Thomas')
    p = _product('B0DYR3C5W7', 'Casual Farming 2: A Slow Living LitRPG', 'Sowing Season, Book 2', 'Sowing Season', '2', author='Aiden Thomas')
    c = run_book('Casual Farming 2', None, 'Sowing Season', '2', p, author='Aiden Thomas')
    assert last(c, 'subtitle') == 'A Slow Living LitRPG', c
    ser = S(('Sowing Season', '1'))
    assert A.genre_tagline586(LIB, 'k1', ser, 'Casual Farming', 'Casual Farming', 'Slow Living LitRPG (Sowing Season, Book 1)', 'English') == 'A Slow Living LitRPG'
    # only article-less spellings anywhere: never written without the article
    _siblings('Plain Season', [(i, f'Plain {i}', '', f'Plain {i}', 'Slow Living LitRPG') for i in (2, 3, 4)])
    assert A.genre_tagline586(LIB, 'k1', S(('Plain Season', '1')), 'Plain 1', 'Plain 1', 'Slow Living LitRPG', 'English') is None


def test_f596_short_story_from_the_world_of_own_series():
    hdm = S(('His Dark Materials', '0.6'))
    s = 'A Short Story from the World of His Dark Materials and The Book of Dust'
    assert B.series_tagline558(s, hdm)
    assert B.clean_series_label_subtitle(s, hdm) == ''
    assert not B.series_tagline558(s, S(('Discworld', '1')))
    assert not B.series_tagline558('A Short Story from the World of Narnia', hdm)
    assert B.series_tagline558('A Tale from the World of Redwall', S(('Redwall', '3')))


def test_f597_bare_series_name_takes_audibles_label():
    vols = [(i, f'Vigor Mortis: Volume {i}', '', f'Vigor Mortis: Volume {i}', f'Vigor Mortis, Book {i}') for i in (2, 3, 4)]
    _siblings('Vigor Mortis', vols, author='Natalie Maher')
    p = _product('B09HL9HBB7', 'Vigor Mortis: Volume 1', 'Vigor Mortis, Book 1', 'Vigor Mortis', '1', author='Natalie Maher')
    c = run_book('Vigor Mortis', None, 'Vigor Mortis', '1', p, author='Natalie Maher')
    assert last(c, 'title') == 'Vigor Mortis: Volume 1', c
    c = run_book('Vigor Mortis: Volume 1', None, 'Vigor Mortis', '1', p, author='Natalie Maher')
    assert last(c, 'title') is None, c  # stable
    ser = S(('Vigor Mortis', '1'))
    aser = [{'name': 'Vigor Mortis', 'part': '1'}]
    assert A.label_title597(LIB, 'k', ser, 'Vigor Mortis', 'Vigor Mortis', aser) is None  # Audible bare: stays
    assert A.label_title597(LIB, 'k', ser, 'Vigor Mortis', 'Vigor Mortis: Volume 1', [{'name': 'Vigor Mortis', 'part': '2'}]) is None
    _siblings('Vigor Mortis', [(i, f'Name {i}', '', f'Vigor Mortis: Volume {i}', '') for i in (2, 3, 4)])
    assert A.label_title597(LIB, 'k', ser, 'Vigor Mortis', 'Vigor Mortis: Volume 1', aser) is None  # the series is not in label form


def test_audit_groups_and_stale_audible_product():
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
    import field_audit_titles as F
    d = tempfile.mkdtemp()
    con = sqlite3.connect(os.path.join(d, 'db.sqlite'))
    con.executescript("""create table libraryItems (id text, libraryId text, mediaId text, mediaType text, relPath text, isMissing int);
        create table books (id text, title text, subtitle text, language text, tags text, asin text, duration real, narrators text);
        create table bookSeries (bookId text, seriesId text, sequence text); create table series (id text, name text);
        insert into libraryItems values ('i1', 'L', 'b1', 'book', 'Terry Brooks/Imaginary Friends', 0);
        insert into books values ('b1', 'Imaginary Friends', '', 'English', '[]', '', 3120, '["Edoardo Ballerini"]');""")
    con.commit()
    json.dump({'L_i1': {'aud': {'asin': 'B013GEZBJG', 'title_raw': 'Confessions of an Imaginary Friend', 'runtime_sec': 10920}}},
              open(os.path.join(d, 'source_state.json'), 'w'))
    books, _ = F.load_books(con, 'L', d)
    assert books[0]['aud_title'] == ''  # the ASIN went: the stored product is no longer the book's
    for g in ('sub_missing_subseries_label', 'title_bare_series_name'): assert F.JUDGEMENT[g][0] == 'error'
    base = {'aud_series': [], 'aud_domain': 'com', 'tags': set(), 'language': 'English', 'narrators': ['N'], 'aud_narr': ['N'], 'duration': 40000, 'aud_rt': 40000}
    mk = lambda i, t, sub, at, asub: {**base, 'key': f'L_v{i}', 'title': t, 'subtitle': sub, 'aud_title': at, 'aud_sub': asub, 'folder': t,
                                      'aud_series': [{'name': 'New Era Online', 'sequence': str(i)}], 'series': [{'id': 'ne', 'name': 'New Era Online', 'sequence': str(i)}]}
    books = [mk(2, 'Life Reset: Hobnobbing', '', 'Life Reset: Hobnobbing', 'New Era Online: Life Reset, Book 2'),
             mk(4, 'Human Resource', '', 'Life Reset: Human Resource', 'New Era Online, Book 4')]
    F.audit(books)
    assert any(f['flag'] == 'title_own_series_prefix' for f in books[0]['flags']), books[0]['flags']
    assert not any(f['flag'] == 'title_own_series_prefix' for f in books[1]['flags'])
