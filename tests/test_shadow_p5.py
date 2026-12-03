"""Shadow test 2026-12-03 (P5, F450-F457): the first 400 books of the folder-only shadow run (ABS without audio file tags - every book a
NEW import 'Author/Series/NN - Title {Narrator}'). Behaviour tests: one real book step (process_queue, DRY_RUN) per rule against a fake ABS
and an in-memory Audible product (no network), the series cleanup as a function. Each test fails on 1b11066 and passes with the patch."""
import logging, os, sys, tempfile
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()  # F361: tests set it unconditionally (the image sets /config)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A
from test_shadow_p1 import run_book, _product, last, _N

S = lambda n, q: {'name': n, 'sequence': q}
P = lambda n, q: {'name': n, 'part': q}
LAD = lambda *ls: [{'ladder': [{'name': x} for x in l.split(' > ')]} for l in ls]


class _Logs(logging.Handler):
    def __init__(self): super().__init__(); self.lines = []
    def emit(self, r): self.lines.append(r.getMessage())


def _with_logs(fn):
    h = _Logs(); lg = logging.getLogger(); old = lg.level; lg.addHandler(h); lg.setLevel(logging.INFO)
    try: return fn(), h.lines
    finally: lg.removeHandler(h); lg.setLevel(old)


def _next_key():
    return f"L_p1-{_N[0] + 1}"  # the key run_book gives the next book


# ------------------------------------------------------------------------------------------------------------------- F450
def _big_series(*names):
    """The folder series is a series of many library books (Casual Farming 1-8): series_cleanup ADDS no Audible series to it - so the
    label check of the same run cannot see Audible's series through the series field (the shadow run's case)."""
    for n in names: A.SERIES_FACTS[('L', n.lower())] = {'n': 5, 'authors': set(), 'folders': {n.lower()}, 'name': n, 'langs': {'English': 5}}


def test_f450_new_book_subtitle_with_audible_series():
    _big_series('Death', 'Casual Farming')
    try: _f450_books()
    finally: A.SERIES_FACTS.clear()


def _f450_books():
    # Mort in the folder series 'Death': Audible's subtitle is a label of Audible's 'Discworld' #4
    p = _product('B0P5SU0001', 'Mort', ['Terry Pratchett'], ['Sian Clifford'], 600, sub='Discworld, Book 4',
                 series=[('Discworld', '4', 'S1'), ('Discworld: Death', '1', 'S2')])
    c = run_book('Terry Pratchett/Death/01 - Mort {Sian Clifford}', {'title': 'Mort', 'authors': [{'name': 'Terry Pratchett'}], 'narrators': ['Sian Clifford'],
                                                                    'asin': p['asin'], 'series': [{'id': 'd1', 'name': 'Death', 'sequence': '1'}]}, p)
    assert last(c, 'subtitle') in (None, ''), c
    # a tagline keeps its text, the trailing label of Audible's series goes
    p = _product('B0P5SU0002', 'Casual Farming', ['Mike Caliban'], ['Kelly Vamvakas'], 600, sub='Slow Living LitRPG (Sowing Season, Book 1)',
                 series=[('Sowing Season', '1', 'S3')])
    c = run_book('Mike Caliban/Casual Farming/01 - Casual Farming {Kelly Vamvakas}', {'title': 'Casual Farming', 'authors': [{'name': 'Mike Caliban'}],
                 'narrators': ['Kelly Vamvakas'], 'asin': p['asin'], 'series': [{'id': 'd2', 'name': 'Casual Farming', 'sequence': '1'}]}, p)
    assert last(c, 'subtitle') == 'Slow Living LitRPG', c
    assert A.new_book_subtitle('(Discworld Novel 26)', [S('Death', '5')], [P('Discworld', '26'), P('Discworld: Death', '5')], 'English') == ''
    assert A.new_book_subtitle('Harry Potter 4', [S('Harry Potter (Rufus Beck)', '4')], [P('Harry Potter', '4')], 'German') == ''
    assert A.new_book_subtitle('The Titan Series, Book 1, 2', [S('The Titan', '1')], [P('Titan', '1-2')], 'English', 'Nova Terra: Titan and Greymane') == ''  # omnibus range of the own entry
    assert A.new_book_subtitle('Legend of the Arch Magus, Book 5, 6', [S('Legend of the Arch Magus', '')], [P('Legend of the Arch Magus', '5-6')], 'English',
                               "Legend of the Arch Magus: Publisher's Pack 3") == 'Legend of the Arch Magus, Book 5, 6'  # a pack keeps it (library, F80)
    # F373 / F374 unchanged: a sub-series label neither list holds stays; another number stays; a real subtitle stays
    assert A.new_book_subtitle('Shadow of Terra, Book 2', [S('The Duchy of Terra', '8')], [P('The Duchy of Terra', '8')], 'English') == 'Shadow of Terra, Book 2'
    assert A.new_book_subtitle('Discworld, Book 5', [S('Death', '1')], [P('Discworld', '4'), P('Discworld: Death', '1')], 'English') == 'Discworld, Book 5'
    # a sub-series label is its only mention (the library keeps these): Audible's sub-series with another number is no own label
    for sub, fs, aud in (('Forgotten Realms: Transitions, Book 2', [S('Legend of Drizzt', '21')], [P('Legend of Drizzt', '21'), P('Forgotten Realms - Transitions', '2')]),
                         ('Legend of Drizzt: Homecoming, Book II', [S('Legend of Drizzt', '32')], [P('Legend of Drizzt', '32'), P('Legend of Drizzt: Homecoming', '2')])):
        assert A.new_book_subtitle(sub, fs, aud, 'English') == sub, sub
    # the own label in other words: Germination = Battle Mage Farmer #2 (Audible lists the same), label '(Farmer Mage, Book 2)'
    assert A.new_book_subtitle('A Fantasy LitRPG Adventure (Farmer Mage, Book 2)', [S('Battle Mage Farmer', '2')], [P('Battle Mage Farmer', '2')], 'English') == 'A Fantasy LitRPG Adventure'
    assert A.new_book_subtitle('The Titan Series, Book 1, 2', [S('The Titan', '1')], [P('Titan', '1')], 'English') == 'The Titan Series, Book 1, 2'
    assert A.new_book_subtitle('Dabit Deus His Quoque Finem', [S('Tanya', '4')], [P('The Saga of Tanya the Evil', '4')], 'English') == 'Dabit Deus His Quoque Finem'


# ------------------------------------------------------------------------------------------------------------------- F451
def _identity_run(p, meta, rel):
    key = _next_key()
    A.OVERRIDES[key] = {'asin': p['asin'], 'identity': True}
    try: return run_book(rel, meta, p)
    finally: A.OVERRIDES.pop(key, None); A.IDENTITY_META.discard(key)


def test_f451_identity_switch_keeps_the_rebuilt_genres_and_subtitle_checks():
    # The Two Week Curse (2019): Audible's raw categories had 'Classics' and no LitRPG, its subtitle is a series marketing tail
    p = dict(_product('B0P5ID0001', 'The Two Week Curse', ['Michael Chatfield'], ['Tim Gerard Reynolds'], 700, sub='A Military Portal Fantasy LitRPG Series',
                      series=[('The Ten Realms', '1', 'S4')]), release_date='2019-01-01',
             category_ladders=LAD('Science Fiction & Fantasy > Fantasy > Sword & Sorcery', 'Literature & Fiction > Classics'))
    c = _identity_run(p, {'title': 'The Two Week Curse', 'authors': [{'name': 'Michael Chatfield'}], 'narrators': ['Tim Gerard Reynolds'], 'asin': p['asin'],
                          'series': [{'id': 'd3', 'name': 'Ten Realms', 'sequence': '1'}]},
                      'Michael Chatfield/Ten Realms/01 - The Two Week Curse {Tim Gerard Reynolds}')
    g = last(c, 'genres') or []
    assert 'Classics' not in g and 'LitRPG' in g and 'Fantasy' in g, c
    assert last(c, 'subtitle') in (None, ''), c
    # Tanya the Evil 10 (Yen Audio): Fantasy + Light Novel stay (Audible's leaf alone was 'Historical' / 'Action & Adventure')
    p = dict(_product('B0P5ID0002', 'The Saga of Tanya the Evil, Vol. 10', ['Carlo Zen'], ['Kevin T. Collins'], 600, sub='Viribus Unitis',
                      series=[('The Saga of Tanya the Evil', '10', 'S5')]), publisher_name='Yen Audio',
             category_ladders=LAD('Science Fiction & Fantasy > Fantasy > Historical', 'Literature & Fiction > Action & Adventure'))
    c = _identity_run(p, {'title': 'The Saga of Tanya the Evil, Vol. 10', 'authors': [{'name': 'Carlo Zen'}], 'narrators': ['Kevin T. Collins'],
                          'asin': p['asin'], 'series': [{'id': 'd4', 'name': 'The Saga of Tanya the Evil', 'sequence': '10'}]},
                      'Carlo Zen/The Saga of Tanya the Evil/10 - The Saga of Tanya the Evil, Vol. 10 {Kevin T. Collins}')
    g = last(c, 'genres') or []
    assert 'Light Novel' in g and 'Fantasy' in g, c
    assert last(c, 'subtitle') == 'Viribus Unitis', c
    assert A.identity_subtitle('A Military Portal Fantasy LitRPG Series', [S('The Ten Realms', '1')], 'English') == ''
    assert A.identity_subtitle('The Ten Realms, Book 1', [S('The Ten Realms', '1')], 'English') == ''


# ------------------------------------------------------------------------------------------------------------------- F452
def test_f452_folder_series_takes_audibles_longer_name():
    same = lambda a, b: a.strip().lower() == b.strip().lower()
    item = {'relPath': "Adrian Tchaikovsky/Expert System/01 - The Expert System's Brother {Shaun Grindell}"}
    out, notes = A.series_cleanup('L', item, [S('Expert System', '1')], [S("Expert System's Brother", '1')], ['Adrian Tchaikovsky'], set(), True, 'English')
    assert out == [S("Expert System's Brother", '1')], (out, notes)
    # guards: a real sub-series (not the folder, other words) is still ADDED next to it; another number; an edition variant
    item2 = {'relPath': 'Andrew Rowe/Soul Force Saga/01 - Chains of the Fallen {X Y}'}
    out, _ = A.series_cleanup('L', item2, [S('Chains of the Fallen', '1')], [S('Soul Force Saga', '1')], ['Andrew Rowe'], set(), True, 'English')
    assert S('Chains of the Fallen', '1') in out and len(out) == 2, out
    assert not A.folder_series_of('Expert System', S("Expert System's Brother", '2'), S('Expert System', '1'), 'expert system', same)
    assert not A.folder_series_of('The Witcher', S('The Witcher (Full-Cast Editions)', '1'), S('The Witcher', '1'), 'the witcher', same)
    assert not A.folder_series_of('Expert System', S("Expert System's Brother", '1'), S('Expert System', '1'), 'tchaikovsky', same)


# ------------------------------------------------------------------------------------------------------------------- F453
def test_f453_hardcover_series_of_the_english_work_not_on_a_german_book():
    p = _product('B0P5HC0001', 'Alice im Wunderland', ['Lewis Carroll'], ['Sophie Rois'], 160, lang='german')
    hc = {'id': 3, 'slug': 'alice', 'url': 'https://hardcover.app/books/alice', 'source': 'search', 'title': "Alice's Adventures in Wonderland",
          'alts': ['Alice im Wunderland'], 'authors': ['Lewis Carroll'], 'val': 4.0, 'count': 900, 'series': [("Alice's Adventures in Wonderland", 1)],
          'genre_votes': None, 'year': None, 'edition_years': [], 'contributions': []}
    c = run_book('Lewis Carroll/Alice im Wunderland {Sophie Rois}', {'title': 'Alice im Wunderland', 'authors': [{'name': 'Lewis Carroll'}], 'language': 'German',
                                                                     'narrators': ['Sophie Rois'], 'asin': p['asin']}, p, hc=hc)
    assert last(c, 'series') is None, c
    assert A.hc_series_foreign("Alice's Adventures in Wonderland", hc, 'Alice im Wunderland', None, 'German')
    assert not A.hc_series_foreign('The Stormlight Archive', {'title': 'The Way of Kings'}, 'The Way of Kings', None, 'English')
    assert not A.hc_series_foreign('Die Chroniken von Narnia', {'title': 'Der König von Narnia'}, 'Der König von Narnia', None, 'German')


# ------------------------------------------------------------------------------------------------------------------- F454 / F455
def test_f454_new_book_title_keeps_its_volume():
    p = _product('B0P5TI0001', 'Hell Mode', ['Hamuo'], ['Diontae Black'], 700, series=[('Hell Mode', '1', 'S6')])
    c = run_book('Hamuo/Hell Mode/01 - Hell Mode - Volume 1 {Diontae Black}', {'title': 'Hell Mode - Volume 1', 'authors': [{'name': 'Hamuo'}],
                 'narrators': ['Diontae Black'], 'asin': p['asin'], 'series': [{'id': 'd5', 'name': 'Hell Mode', 'sequence': '1'}]}, p)
    assert last(c, 'title') != 'Hell Mode', c
    assert A.title_drops_volume('Hell Mode - Volume 1', 'Hell Mode', [S('Hell Mode', '1')])
    assert not A.title_drops_volume('Nevermoor', 'Nevermoor', [S('Nevermoor', '1')]) and not A.title_drops_volume('Mort', 'Mort', [S('Death', '1')])


def test_f455_audibles_appended_series_label_is_no_title():
    p = _product('B0P5TI0002', 'Sea of Swords: Legend of Drizzt: Paths of Darkness, Book 3', ['R.A. Salvatore'], ['Victor Bevine'], 700,
                 series=[('Legend of Drizzt', '13', 'S7')])
    c = run_book('R.A. Salvatore/Legend of Drizzt/13 - Sea of Swords {Victor Bevine}', {'title': 'Sea of Swords', 'authors': [{'name': 'R.A. Salvatore'}],
                 'narrators': ['Victor Bevine'], 'asin': p['asin'], 'series': [{'id': 'd6', 'name': 'Legend of Drizzt', 'sequence': '13'}]}, p)
    assert last(c, 'title') in (None, 'Sea of Swords'), c
    assert A.audible_title_label_cut('The Godling Chronicles: The Reborn King, Book 6', [S('The Godling Chronicles', '6')]) == 'The Godling Chronicles: The Reborn King, Book 6'
    assert A.audible_title_label_cut('Volume 4: My Quiet Blacksmith Life in Another World, Book 4', [S('My Quiet Blacksmith Life in Another World', '4')]).startswith('Volume 4:')
    assert A.audible_title_label_cut('Mistborn: The Final Empire', [S('Mistborn', '1')]) == 'Mistborn: The Final Empire'


# ------------------------------------------------------------------------------------------------------------------- F456 / F457
def _tanya_hc(year, eds):
    return {'id': 4, 'slug': 'tanya-4', 'url': 'https://hardcover.app/books/tanya-4', 'source': 'search',
            'title': 'The Saga of Tanya the Evil (Light Novel), Vol. 4: Dabit Deus His Quoque Finem', 'alts': ['The Saga of Tanya the Evil, Vol. 4'],
            'authors': ['Carlo Zen'], 'val': 3.8, 'count': 10, 'series': [('The Saga of Tanya the Evil', 4)], 'genre_votes': None,
            'year': year, 'edition_years': eds, 'contributions': []}


def test_f457_light_novel_original_year_before_the_translations():
    p = dict(_product('B0P5YR0001', 'The Saga of Tanya the Evil, Vol. 4', ['Carlo Zen'], ['Kevin T. Collins'], 600, sub='Dabit Deus His Quoque Finem',
                      series=[('The Saga of Tanya the Evil', '4', 'S8')]), publisher_name='Yen Audio', release_date='2022-07-05')
    meta = {'title': 'The Saga of Tanya the Evil, Vol. 4', 'authors': [{'name': 'Carlo Zen'}], 'narrators': ['Kevin T. Collins'], 'asin': p['asin'],
            'series': [{'id': 'd7', 'name': 'The Saga of Tanya the Evil', 'sequence': '4'}]}
    c = run_book('Carlo Zen/The Saga of Tanya the Evil/04 - The Saga of Tanya the Evil, Vol. 4 {Kevin T. Collins}', meta, p, hc=_tanya_hc(2015, [2018, 2018, 2019, 2021]))
    assert ('book_year', {'publishedYear': '2015'}) in c, c
    assert A.hc_year_plausible(2015, [2018, 2019], True) and not A.hc_year_plausible(2015, [2018, 2019])
    assert not A.hc_year_plausible(1937, [1954, 1954, 1960], False)  # Fellowship unchanged
    assert not A.hc_year_plausible(2000, [2018, 2019], True)  # more than 10 years before every edition


def test_f456_every_year_skip_is_logged():
    p = dict(_product('B0P5YR0002', 'Of Shadow and Sea', ['Angela J. Ford'], ['Kat Rose'], 600), release_date='2020-03-01')
    meta = {'title': 'Of Shadow and Sea', 'authors': [{'name': 'Angela J. Ford'}], 'narrators': ['Kat Rose'], 'asin': p['asin']}
    hc = {'id': 6, 'slug': 'of-shadow-and-sea', 'url': 'https://hardcover.app/books/of-shadow-and-sea', 'source': 'search', 'title': 'Of Shadow and Sea',
          'alts': [], 'authors': ['Angela J. Ford'], 'val': 3.9, 'count': 40, 'series': [], 'genre_votes': None, 'year': 2009,
          'edition_years': [2015, 2016, 2020], 'contributions': []}
    c, lines = _with_logs(lambda: run_book('Angela J. Ford/Of Shadow and Sea {Kat Rose}', meta, p, hc=hc))
    assert not any(s == 'book_year' for s, _ in c), c
    assert any("Hardcover's year 2009 not taken: it fits none of its editions" in x for x in lines), [x for x in lines if 'ear' in x]
    assert A.hc_year_skip_reason(2025, True, 2022, [], '2022', False, False, False, False) == "later than Audible's release of this recording (2022)"
    assert A.hc_year_skip_reason(2015, True, 2022, [2015], '2015', False, False, False, False) is None  # the same year: nothing to say


def test_p5_review_fixes():
    """pre-deploy review / regression: F455 never cuts a franchise or own-series title; F454 only a number at the END; F457 'never later' uses the hint flag"""
    import abs_ratings as A
    c = A.audible_title_label_cut
    assert c('Neon Genesis Evangelion: ANIMA, Vol. 2', [{'name': 'ANIMA', 'sequence': '2'}], 'ANIMA, Vol. 2') == 'Neon Genesis Evangelion: ANIMA, Vol. 2'
    assert c('Star Wars: Thrawn Ascendancy, Book 1', [{'name': 'Thrawn Ascendancy', 'sequence': '1'}], 'Chaos Rising') == 'Star Wars: Thrawn Ascendancy, Book 1'
    assert c('Sea of Swords: Legend of Drizzt: Paths of Darkness, Book 3', [{'name': 'Legend of Drizzt: Paths of Darkness', 'sequence': '3'}], 'Sea of Swords') == 'Sea of Swords'
    assert not A.title_drops_volume('Children of Time, Book 1: Children of Time', 'Children of Time', [{'name': 'Children of Time', 'sequence': '1'}])
    assert A.title_drops_volume('Hell Mode - Volume 1', 'Hell Mode', [{'name': 'Hell Mode', 'sequence': '1'}])
    assert "and not (ln457_ and str(meta.get('publishedYear')" in open(A.__file__, encoding='utf-8').read()
