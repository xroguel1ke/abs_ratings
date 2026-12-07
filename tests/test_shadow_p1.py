"""Shadow test 2026-12-03 (P1, F410-F417): Audiobookshelf without audio file tags - a new import arrives with folder data only (path
'Author/Series/NN - Title {Narrator}', ABS title = the folder's title). Behaviour tests: one real book step (process_queue) per rule
against a fake ABS and an in-memory Audible product (no network: every outside request answers 404), plus the search for the volume
rules. Each test fails on f986295 and passes with the patch."""
import json, logging, os, sys, tempfile, time
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import requests
import abs_ratings as A

HOST = 'api.audible.com'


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


def _offline(search=None):
    """Every outside request answers at once (no network in tests): Audible catalog searches from `search`, the rest 404."""
    def req(self, method, url, **kw):
        r = requests.Response(); r.url = url
        if search is not None and url.endswith('/1.0/catalog/products') and 'asins' not in (kw.get('params') or {}):
            r.status_code, r._content = 200, json.dumps({'products': search}).encode()
        else: r.status_code, r._content = 404, b'{}'
        return r
    return req


def _product(asin, title, authors, narrators, minutes, sub=None, series=None, lang='english'):
    p = {'asin': asin, 'title': title, 'authors': [{'name': a} for a in authors], 'narrators': [{'name': n} for n in narrators],
         'runtime_length_min': minutes, 'language': lang, 'publisher_name': 'Podium Audio', 'release_date': '2024-01-01', 'rating': {},
         'series': [{'title': n, 'sequence': q, 'asin': sa} for n, q, sa in (series or [])]}
    if sub: p['subtitle'] = sub
    return p


_N = [0]


def run_book(rel, meta, product, new=True, hc=None, minutes=None):
    """One book through process_queue (DRY_RUN). Returns [(source, updates)] of every abs_update call."""
    _N[0] += 1; iid = f"p1-{_N[0]}"
    md = {'subtitle': None, 'genres': [], 'publisher': None, 'publishedYear': None, 'description': '', 'isbn': None, 'language': 'English',
          'explicit': False, 'abridged': False, 'series': [], 'narrators': [], **meta}
    item = {'id': iid, 'libraryId': 'L', 'relPath': rel, 'path': '/books/' + rel, 'mediaType': 'book', 'tags': [],
            'addedAt': (time.time() - 3600) * 1000 if new else (time.time() - 400 * 86400) * 1000,
            'media': {'metadata': md, 'duration': (minutes or product['runtime_length_min']) * 60, 'tags': [], 'audioFiles': [], 'chapters': [],
                      'coverPath': None}}
    calls, orig = [], A.abs_update
    saved = (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
             A.get_hardcover_data, requests.sessions.Session.request)

    def rec(iid_, key, title, updates, old_meta, source, *a, **k):
        calls.append((source, dict(updates or {})))
        return orig(iid_, key, title, updates, old_meta, source, *a, **k)
    try:
        A.abs_session, A.DRY_RUN, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY = _FakeABS({iid: item}), True, False, True
        A.HARDCOVER_ENABLED = hc is not None
        A.aud_prefetch = lambda items: None; A.hc_prefetch = lambda keys: None
        if hc is not None: A.get_hardcover_data = lambda *a, **k: (dict(hc), 'found')
        requests.sessions.Session.request = _offline()
        A.abs_update = rec
        A.AUD_PREFETCH[(HOST, product['asin'])] = product
        A.process_queue([{'id': iid, '_lib': 'L', 'media': item['media']}], {}, {}, {})
    finally:
        A.abs_update = orig
        (A.abs_session, A.DRY_RUN, A.HARDCOVER_ENABLED, A.GOODREADS_ENABLED, A.NEW_RULES_LIBRARY, A.aud_prefetch, A.hc_prefetch,
         A.get_hardcover_data, requests.sessions.Session.request) = saved
    return calls


def last(calls, field):
    vals = [u[field] for _, u in calls if field in u]
    return vals[-1] if vals else None


# ------------------------------------------------------------------------------------------------------------------- F410
def test_f410_folder_title_takes_audible_punctuation_new_book():
    p = _product('B0P1TL0001', 'A Thousand Li: The Fourth Wall', ['Tao Wong'], ['Travis Baldree'], 900, series=[('A Thousand Li', '12', 'S1')])
    c = run_book('Tao Wong/A Thousand Li/12 - A Thousand Li - The Fourth Wall {Travis Baldree}',
                 {'title': 'A Thousand Li - The Fourth Wall', 'authors': [{'name': 'Tao Wong'}], 'narrators': ['Travis Baldree'], 'asin': p['asin'],
                  'series': [{'id': 's1', 'name': 'A Thousand Li', 'sequence': '12'}]}, p)
    # F574 (user 2026-12-07): the punctuation step still runs, the last title step then drops the own series name in front
    assert last(c, 'title') == 'The Fourth Wall', c


def test_f410_library_path_and_guards():
    p = _product('B0P1TL0002', 'How Do You Live?', ['Genzaburo Yoshino'], ['Brian Nishii'], 400)
    c = run_book('Genzaburo Yoshino/How Do You Live {Brian Nishii}',
                 {'title': 'How Do You Live', 'authors': [{'name': 'Genzaburo Yoshino'}], 'narrators': ['Brian Nishii'], 'asin': p['asin']}, p, new=False)
    assert last(c, 'title') == 'How Do You Live?', c
    # glued: the folder held title + Audible's subtitle
    p = _product('B0P1TL0003', 'BuyMort: Grand Opening', ['Wayne Mitchell'], ['Wayne Mitchell'], 700, sub='How I Became the Accidental Warlord of Arizona')
    c = run_book('Wayne Mitchell/Shopocalypse Saga/01 - BuyMort - Grand Opening - How I Became the Accidental Warlord of Arizona {Wayne Mitchell}',
                 {'title': 'BuyMort - Grand Opening - How I Became the Accidental Warlord of Arizona', 'authors': [{'name': 'Wayne Mitchell'}],
                  'narrators': ['Wayne Mitchell'], 'asin': p['asin'], 'series': [{'id': 's2', 'name': 'Shopocalypse Saga', 'sequence': '1'}]}, p, new=False)
    assert last(c, 'title') == 'BuyMort: Grand Opening: How I Became the Accidental Warlord of Arizona', c
    # Audible's title = folder title + a genre tagline: the head in Audible's spelling
    assert A.folder_title_spelling('The Land - Predators', 'The Land: Predators: A LitRPG Saga', None, {'relPath': 'N/Chaos Seeds/07 - The Land - Predators {N P}'}) == 'The Land: Predators'
    # library guards: case / brackets / spelling of Audible are no folder artifacts (18 library books would have changed)
    for title, aud in (('Feet of Clay', 'Feet Of Clay'), ("Miss Percy's Definitive Guide to the Restoration of Dragons",
                                                          "Miss Percy's Definitive Guide (to the Restoration of Dragons)"), ('The Armour of Light', 'The Armor of Light')):
        assert A.folder_title_spelling(title, aud, None, {'relPath': f'A/S/01 - {title} {{N N}}'}) is None, title
    # a harmonized label form is the series task's ('X Volume 5' would become 'X: Volume 5' -> ping-pong)
    assert A.folder_title_spelling('Cinnamon Bun Volume 5', 'Cinnamon Bun: Volume 5', None, {'relPath': 'A/Cinnamon Bun/05 - Cinnamon Bun Volume 5 {R B}'},
                                   [{'name': 'Cinnamon Bun', 'sequence': '5'}]) is None
    assert A.folder_title_spelling('Cinnamon Bun - Volume 5', 'Cinnamon Bun: Volume 5', None, {'relPath': 'A/Cinnamon Bun/05 - Cinnamon Bun - Volume 5 {R B}'},
                                   [{'name': 'Cinnamon Bun', 'sequence': '5'}]) == 'Cinnamon Bun: Volume 5'
    assert A.folder_title_spelling('Mushoku Tensei - Jobless Reincarnation, Vol. 5', 'Mushoku Tensei: Jobless Reincarnation, Volume 5', None,
                                   {'relPath': 'A/M/05 - Mushoku Tensei - Jobless Reincarnation, Vol. 5 {X Y}'}) is None  # 'Vol.' vs 'Volume'


def test_f410_lock_title_respected():
    p = _product('B0P1TL0004', 'Quitters, Inc.', ['Stephen King'], ['Eric Roberts'], 60)
    meta = {'title': 'Quitters, Inc', 'authors': [{'name': 'Stephen King'}], 'narrators': ['Eric Roberts'], 'asin': p['asin']}
    c = run_book('Stephen King/Quitters, Inc {Eric Roberts}', meta, p, new=False)
    assert last(c, 'title') == 'Quitters, Inc.', c
    orig = A.item_tags
    A.item_tags = lambda it: ['lock_title']
    try: c = run_book('Stephen King/Quitters, Inc {Eric Roberts}', meta, dict(p, asin='B0P1TL0005'), new=False)
    finally: A.item_tags = orig
    assert last(c, 'title') is None, c


# ------------------------------------------------------------------------------------------------------------------- F411
def test_f411_tagline_after_dash_goes_to_subtitle():
    p = _product('B0P1TG0001', 'Coast On Fire', ['Tao Wong'], ['Nick Podehl'], 800)  # 'On': no folder spelling (F410), only the tagline rule
    c = run_book('Tao Wong/The System Apocalypse/05 - Coast on Fire - An Apocalyptic LitRPG {Nick Podehl}',
                 {'title': 'Coast on Fire - An Apocalyptic LitRPG', 'authors': [{'name': 'Tao Wong'}], 'narrators': ['Nick Podehl'], 'asin': p['asin'],
                  'series': [{'id': 's3', 'name': 'The System Apocalypse', 'sequence': '5'}]}, p, new=False)
    assert last(c, 'title') == 'Coast on Fire', c
    # a ' - ' inside the head stays as written ('Death - Genesis 12 - An Isekai LitRPG' -> 'Death - Genesis 12')
    p = _product('B0P1TG0002', 'Death Genesis 12', ['Nicholas Searcy'], ['Eric Michael Summerer'], 800)
    c = run_book('Nicholas Searcy/Death - Genesis/12 - Death - Genesis 12 - An Isekai LitRPG {Eric Michael Summerer}',
                 {'title': 'Death - Genesis 12 - An Isekai LitRPG', 'authors': [{'name': 'Nicholas Searcy'}], 'narrators': ['Eric Michael Summerer'],
                  'asin': p['asin'], 'series': [{'id': 's4', 'name': 'Death - Genesis', 'sequence': '12'}]}, p, new=False)
    assert last(c, 'title') == 'Death - Genesis 12', c


# ------------------------------------------------------------------------------------------------------------------- F412
def test_f412_folder_number_prefix_removed_without_audible():
    p = _product('B0P1FP0001', 'Some Other Product', ['Someone Else'], ['Nobody'], 30)  # Audible says nothing useful: the rule needs none
    c = run_book('TurtleMe/08.5 - Amongst the Fallen', {'title': '08.5 - Amongst the Fallen', 'authors': [{'name': 'TurtleMe'}], 'asin': p['asin']}, p, minutes=600)
    assert ('title_folder_prefix', {'title': 'Amongst the Fallen'}) in c, c
    # a range becomes the number of the folder series that has none
    p = _product('B0P1FP0002', 'Sir Hereward and Mister Fitz', ['Garth Nix'], ['David Tennant'], 600)
    c = run_book('Garth Nix/Sir Hereward and Mister Fitz/01-09 - Sir Hereward and Mister Fitz {David Tennant}',
                 {'title': '01-09 - Sir Hereward and Mister Fitz', 'authors': [{'name': 'Garth Nix'}], 'narrators': ['David Tennant'], 'asin': p['asin'],
                  'series': [{'id': 's5', 'name': 'Sir Hereward and Mister Fitz', 'sequence': None}]}, p)
    pre = [u for s, u in c if s == 'title_folder_prefix']
    assert pre and pre[0]['title'] == 'Sir Hereward and Mister Fitz' and pre[0]['series'] == [{'name': 'Sir Hereward and Mister Fitz', 'sequence': '1-9'}], c
    # the folder title of a range folder ('01-02 - ' is one prefix; f986295 left '02 - Mage Errant ...')
    assert A.folder_book_title({'relPath': "J/Mage Errant/01-02 - Mage Errant - Publisher's Pack {Ralph Lister}"}) == "Mage Errant - Publisher's Pack"
    # a 4-digit number is a title ('1636 - The Saxon Uprising', F248); the folder must start with the same prefix
    assert A.folder_prefix_title('1636 - The Saxon Uprising', {'relPath': 'E/1632/1636 - The Saxon Uprising {X Y}'}) is None
    assert A.folder_prefix_title('04 - Theft of Decks 4', {'relPath': 'L/05 - Theft of Decks 4 {V A}'}) is None


# ------------------------------------------------------------------------------------------------------------------- F413
def test_f413_own_label_tails_with_dash_and_book_n():
    p = _product('B0P1LT0001', 'The Last Star', ['Rick Yancey'], ['Phoebe Strole'], 600, sub='The Fifth Wave, Book 3')
    c = run_book('Rick Yancey/The 5th Wave/03 - The Last Star (Book 3) {Phoebe Strole}',
                 {'title': 'The Last Star (Book 3)', 'authors': [{'name': 'Rick Yancey'}], 'narrators': ['Phoebe Strole'], 'asin': p['asin'],
                  'series': [{'id': 's6', 'name': 'The 5th Wave', 'sequence': '3'}]}, p, new=False)
    assert last(c, 'title') == 'The Last Star', c
    ser = [{'name': 'The Godling Chronicles', 'sequence': '6'}]
    assert A.title_series_tail('The Reborn King, Book 6', ser, 'The Godling Chronicles: The Reborn King, Book 6') == 'The Reborn King'
    assert A.title_series_tail('His Dark Materials - The Amber Spyglass (Book 3)', [{'name': 'His Dark Materials', 'sequence': '3'}], 'The Amber Spyglass') == 'The Amber Spyglass'
    assert A.title_series_tail('Portal to Nova Roma - The Rhine, Book 3', [{'name': 'Portal to Nova Roma', 'sequence': '3'}], 'The Rhine') == 'The Rhine'
    assert A.title_series_tail("Dragon's Time - Dragonriders of Pern, Book 22", [{'name': 'Pern', 'sequence': '22'}], "Dragon's Time") == "Dragon's Time"
    # another number / light-novel 'Vol. N' / only the series name left: unchanged
    assert A.title_series_tail('The Reborn King, Book 5', ser, 'The Reborn King') is None
    assert A.title_series_tail('Ishura, Vol. 5', [{'name': 'Ishura', 'sequence': '5'}], 'Ishura') is None


# ------------------------------------------------------------------------------------------------------------------- F414 / F415
def _search(title, abs_series, folder_num, products, minutes, narr):
    saved = (requests.sessions.Session.request, A.throttle)
    try:
        requests.sessions.Session.request = _offline([{'asin': p['asin'], 'runtime_length_min': p['runtime_length_min']} for p in products])
        A.throttle = lambda *a, **k: None
        for p in products: A.AUD_PREFETCH[(HOST, p['asin'])] = p
        A.SEARCH_CTX.clear(); A.LAST_MATCH.clear()
        A.SEARCH_CTX['folder_num'] = folder_num
        return A.search_audible_api(title, [products[0]['authors'][0]['name']], minutes * 60, 'English', narrators=[narr], abs_series=abs_series,
                                    only_domain='www.audible.com')
    finally: requests.sessions.Session.request, A.throttle = saved


def test_f414_series_name_title_takes_folder_number():
    v1 = _product('B0P1KS0001', "Konosuba: God's Blessing on This Wonderful World!, Vol. 1", ['Natsume Akatsuki'], ['Arnie Pantoja'], 305,
                  series=[("Konosuba: God's Blessing on This Wonderful World! (light novel)", '1', 'SK')])
    # Vol. 1 has the runtime to the minute and the narrator (shadow: 267 vs 267 min) - the '4 independent signals' rule took it on f986295
    got = _search('Konosuba', [{'name': 'Konosuba', 'sequence': '12'}], '12', [v1], 305, 'Arnie Pantoja')
    assert got != v1['asin'], 'Vol. 1 taken for the folder 12 - Konosuba'
    v12 = _product('B0P1KS0012', "Konosuba: God's Blessing on This Wonderful World!, Vol. 12", ['Natsume Akatsuki'], ['Arnie Pantoja'], 305,
                   series=[("Konosuba: God's Blessing on This Wonderful World! (light novel)", '12', 'SK')])
    assert _search('Konosuba', [{'name': 'Konosuba', 'sequence': '12'}], '12', [v1, v12], 305, 'Arnie Pantoja') == v12['asin']
    # a real title keeps its freedom (Legend of Drizzt #13 'Sea of Swords' = Audible '...: Paths of Darkness, Book 3')
    assert A.own_volume_conflict('Sea of Swords', 'Sea of Swords: Legend of Drizzt: Paths of Darkness, Book 3', [{'name': 'Legend of Drizzt', 'sequence': '13'}], [], '13') is None
    assert A.own_volume_conflict('Apocalypse Bringer Mynoghra', 'Apocalypse Bringer Mynoghra: World Conquest Starts with the Civilization of Ruin, Vol. 8',
                                 [{'name': 'Apocalypse Bringer Mynoghra World Conquest Starts with the Civilization of Ruin', 'sequence': '5'}], [], '05')


def test_f415_folder_number_is_never_provably_wrong():
    fn = _product('B0P1FN0001', 'Fractal Noise', ['Christopher Paolini'], ['Jennifer Hale'], 600, series=[('Fractalverse', '2', 'SFV')])
    A._SERIES_SEQ[(HOST, 'SFV')] = [('B0P1FN0001', '2'), ('B0P1FN0000', '1')]
    A._ASIN_TITLE[(HOST, 'B0P1FN0001')], A._ASIN_TITLE[(HOST, 'B0P1FN0000')] = 'Fractal Noise', 'To Sleep in a Sea of Stars'
    got = _search('Fractal Noise', [{'name': 'Fractalverse', 'sequence': '0.5'}], '0.5', [fn], 600, 'Jennifer Hale')
    assert got == fn['asin']  # the same book (Audible's list proves it) ...
    assert (A.SEARCH_CTX.get('seq_fix') or {}).get(fn['asin']) == {}, A.SEARCH_CTX.get('seq_fix')  # ... but #0.5 is the folder's own number: kept


# ------------------------------------------------------------------------------------------------------------------- F416
def test_f416_subtitle_from_verified_hardcover_title():
    p = _product('B0P1HS0001', 'Babel', ['R. F. Kuang'], ['Chris Lew Kum Hoi'], 1300)
    hc = {'id': 1, 'slug': 'babel', 'url': 'https://hardcover.app/books/babel', 'source': 'search',
          'title': "Babel: Or the Necessity of Violence: An Arcane History of the Oxford Translators' Revolution", 'authors': ['R. F. Kuang'],
          'rating': 4.2, 'count': 900, 'series': [], 'genre_votes': None, 'year': None, 'edition_years': [], 'contributions': []}
    c = run_book('R. F. Kuang/Babel {Chris Lew Kum Hoi}', {'title': 'Babel', 'authors': [{'name': 'R. F. Kuang'}], 'narrators': ['Chris Lew Kum Hoi'],
                                                            'asin': p['asin']}, p, hc=hc)
    assert last(c, 'subtitle') == "Or the Necessity of Violence: An Arcane History of the Oxford Translators' Revolution", c
    # own series label / marketing tails never
    assert A.hc_title_tail('Mort: Discworld, Book 4', 'Mort', [{'name': 'Discworld', 'sequence': '4'}], 'English') is None
    assert A.hc_title_tail('Beware of Chicken 3: A Xianxia Cultivation Novel', 'Beware of Chicken 3', [], 'English') is None
    # a library book (no new-book rule) keeps its empty subtitle
    c = run_book('R. F. Kuang/Babel {Chris Lew Kum Hoi}', {'title': 'Babel', 'authors': [{'name': 'R. F. Kuang'}], 'narrators': ['Chris Lew Kum Hoi'],
                                                            'asin': 'B0P1HS0002'}, dict(p, asin='B0P1HS0002'), hc=hc, new=False)
    assert last(c, 'subtitle') is None, c


# ------------------------------------------------------------------------------------------------------------------- F417
def test_f417_dash_folder_form_never_the_series_form():
    from abs_series import harmonize_series_titles
    recs = [{'id': str(i), 'lib': 'L', 'title': f'Cinnamon Bun - Volume {i}', 'series': [{'name': 'Cinnamon Bun', 'sequence': str(i)}], 'tags': set()} for i in range(1, 5)]
    recs.append({'id': '5', 'lib': 'L', 'title': 'Cinnamon Bun: Volume 5', 'series': [{'name': 'Cinnamon Bun', 'sequence': '5'}], 'tags': set()})
    ch = []
    harmonize_series_titles({'abs_update': lambda iid, key, t, upd, old, src, *a, **k: ch.append(upd['title']) or True, 'dry_run': True}, recs)
    assert 'Cinnamon Bun - Volume 5' not in ch, ch


if __name__ == '__main__':
    logging.basicConfig(stream=sys.stderr, level=logging.WARNING)
    fails = 0
    for n, f in list(globals().items()):
        if n.startswith('test_') and callable(f):
            try: f(); print('PASS', n)
            except Exception as e: fails += 1; print('FAIL', n, type(e).__name__, str(e)[:400])
    print('failures:', fails)
    sys.exit(1 if fails else 0)


def test_review_fixes_in_source():
    """pre-deploy review of the merged shadow patches: our own (Hardcover) subtitle is no 'other edition' subtitle (no ping-pong with F416);
    F414 not for the same recording; F430 author is no solo reader; F412 meta only with a written title"""
    import os
    src = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "((LAST_WRITTEN.get(key) or {}).get('subtitle') or {}).get('ours') != listing_value('subtitle', cur_s)" in src
    assert "if not self_inconsistent and (ovc_ := own_volume_conflict(" in src
    assert "and not any(same_person_name(c_ppl_[0], a_) for a_ in (authors_list or []))" in src
    assert "if DRY_RUN or 'title' in wr_fp_: meta['title'] = title = fp_[0]" in src
