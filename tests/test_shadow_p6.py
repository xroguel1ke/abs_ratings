"""Shadow test 2026-12-03 (P6, F460-F465): the folder-only shadow run (ABS without audio file tags - every book a NEW import
'Author/Series/NN - Title {Narrator}'). Behaviour tests: one real book step (process_queue, DRY_RUN) per rule against a fake ABS and an
in-memory Audible product (no network: every outside request answers 404), plus the helpers. Each test fails on c47e153 and passes
with the patch."""
import logging, os, sys, tempfile
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()  # F361: tests set it unconditionally (the image sets /config)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A
import abs_series as B
from test_shadow_p1 import run_book, _product, last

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


def _book(asin, aud_title, author, narr, minutes, folder_series, num, cur, sub=None, aud_series=None, lang='english', language='English'):
    p = _product(asin, aud_title, [author], [narr], minutes, sub=sub, series=aud_series or [(folder_series, num, 'S' + asin[-4:])], lang=lang)
    rel = f"{author}/{folder_series}/{int(float(num)):02d} - {cur} {{{narr}}}"
    meta = {'title': cur, 'authors': [{'name': author}], 'narrators': [narr], 'asin': p['asin'], 'language': language,
            'series': [{'id': 'x' + asin[-4:], 'name': folder_series, 'sequence': num}]}
    return run_book(rel, meta, p)


# ------------------------------------------------------------------------------------------------------------------- F460
def test_f460_audible_series_prefix_is_no_new_title():
    for asin, aud, ser, num, cur in (('B0P6PF0001', "Ajax's Ascension: The Baron", "Ajax's Ascension", '3', 'The Baron'),
                                     ('B0P6PF0002', 'Book of the Dead 2: Sacrifice', 'Book of the Dead', '2', 'Sacrifice'),
                                     ('B0P6PF0003', 'Otherland 3: Mountain of Black Glass', 'Otherland', '3', 'Mountain of Black Glass'),
                                     ('B0P6PF0004', 'Infinity Blade: Awakening', 'Infinity Blade', '1', 'Awakening'),
                                     ('B0P6PF0005', 'The Dark Tower VI: Song of Susannah', 'The Dark Tower', '6', 'Song of Susannah')):
        c = _book(asin, aud, 'Some Author', 'Some Narrator', 900, ser, num, cur)
        assert last(c, 'title') in (None, cur), (cur, c)
    c = _book('B0P6PF0006', 'Drachenelfen - Die letzten Eiskrieger', 'Bernhard Hennen', 'Detlef Bierstedt', 1751, 'Drachenelfen', '4',
              'Die letzten Eiskrieger', lang='german', language='German')
    assert last(c, 'title') in (None, 'Die letzten Eiskrieger'), c
    # guards: another number / a prefix that is no series of the book / the title itself is only the series name (Nevermoor rule)
    assert not A.series_prefix_title('Otherland 2: Mountain of Black Glass', 'Mountain of Black Glass', [S('Otherland', '3')])
    assert not A.series_prefix_title('Star Wars: Thrawn', 'Thrawn', [S('Thrawn', '1')])
    c = _book('B0P6PF0007', 'Nevermoor: The Trials of Morrigan Crow', 'Jessica Townsend', 'Gemma Whelan', 600, 'Nevermoor', '1', 'Nevermoor')
    assert last(c, 'title') == 'The Trials of Morrigan Crow', c  # F574 (user 2026-12-07): Audible's title without the own series name in front


def test_f460_bare_series_label_title_keeps_the_folder_title():
    # 'Wizard and Glass' -> Audible 'Dark Tower IV' + subtitle 'Wizard and Glass': title stays, no subtitle (it would repeat the title)
    c = _book('B0P6LB0001', 'Dark Tower IV', 'Stephen King', 'Frank Muller', 1655, 'The Dark Tower', '4', 'Wizard and Glass', sub='Wizard and Glass')
    assert last(c, 'title') in (None, 'Wizard and Glass') and not last(c, 'subtitle'), c
    # the folder's 'label - subtitle' takes the ':' (the library's 'The Dark Tower I: The Gunslinger'), no subtitle
    c = _book('B0P6LB0002', 'Dark Tower I', 'Stephen King', 'George Guidall', 440, 'The Dark Tower', '1', 'The Dark Tower I - The Gunslinger', sub='The Gunslinger')
    assert last(c, 'title') == 'The Dark Tower I: The Gunslinger' and not last(c, 'subtitle'), c
    # the same label in the folder's spelling stays; Audible's subtitle is new information and comes
    c = _book('B0P6LB0003', 'Dark Tower III', 'Stephen King', 'Frank Muller', 1094, 'The Dark Tower', '3', 'The Dark Tower III', sub='The Waste Lands')
    assert last(c, 'title') in (None, 'The Dark Tower III') and last(c, 'subtitle') == 'The Waste Lands', c
    assert not A.label_title_keeps('Book 4 junk', 'Dark Tower IV', 'Wizard and Glass', [S('The Dark Tower', '4')])
    # a genre tagline is no subtitle that the folder title holds ('Death - Genesis 10 - An Isekai LitRPG' -> Audible's 'Death: Genesis 10');
    # a zero-padded file-name number is no folder spelling to keep ('Nowhere Stars, Vol. 02')
    assert not A.label_title_keeps('Death - Genesis 10 - An Isekai LitRPG', 'Death: Genesis 10', 'An Isekai LitRPG', [S('Death: Genesis', '10')])
    assert not A.label_title_keeps('Nowhere Stars, Vol. 02', 'Nowhere Stars 2', None, [S('Nowhere Stars', '2')])
    # Audible's spelling of the kept title when only folder characters differ ('Star Wars: Fate of the Jedi: Omen')
    assert A.series_prefix_title('Star Wars: Fate of the Jedi: Omen', 'Fate of the Jedi - Omen', [S('Star Wars', '')]) == 'Fate of the Jedi: Omen'


# ------------------------------------------------------------------------------------------------------------------- F461 / F462
def test_f461_mushoku_tensei_keeps_its_volume():
    c = _book('B0P6MT0001', 'Mushoku Tensei', 'Rifujin na Magonote', 'Cliff Kirk', 480, 'Mushoku Tensei - Jobless Reincarnation', '20',
              'Mushoku Tensei - Jobless Reincarnation, Vol. 20', aud_series=[('Mushoku Tensei: Jobless Reincarnation', '20', 'S0MT')])
    assert last(c, 'title') == 'Mushoku Tensei: Jobless Reincarnation, Vol. 20', c  # the folder title in the siblings' spelling
    assert A.title_drops_volume('Mushoku Tensei - Jobless Reincarnation, Vol. 20', 'Mushoku Tensei', [S('Mushoku Tensei: Jobless Reincarnation', '20')])
    # guards: Audible's clean title without the own label tail is taken ('The Way of Kings, Book 1'); another number; F454 review case
    assert not A.title_drops_volume('The Way of Kings, Book 1', 'The Way of Kings', [S('The Stormlight Archive', '1')])
    assert not A.title_drops_volume('Mushoku Tensei - Jobless Reincarnation, Vol. 20', 'Mushoku Tensei', [S('Mushoku Tensei: Jobless Reincarnation', '21')])
    assert not A.title_drops_volume('Children of Time, Book 1: Children of Time', 'Children of Time', [S('Children of Time', '1')])
    assert not A.title_drops_volume('Mission of Honor - Honor Harrington, Book 12', 'Mission of Honor', [S('Honor Harrington', '12')])
    assert A.folder_series_spelling('Hell Mode - Volume 1', [P('Hell Mode', '1')]) is None


def test_f462_audible_typo_takes_the_folder_word():
    c = _book('B0P6MT0002', 'Mushoku Tensei: Jobless Reincarnatio, Vol. 18', 'Rifujin na Magonote', 'Cliff Kirk', 536,
              'Mushoku Tensei - Jobless Reincarnation', '18', 'Mushoku Tensei - Jobless Reincarnation, Vol. 18',
              aud_series=[('Mushoku Tensei: Jobless Reincarnation', '18', 'S0MT')])
    assert last(c, 'title') == 'Mushoku Tensei: Jobless Reincarnation, Vol. 18', c
    assert A.title_word_repair('Dragon Rider', 'Dragons Rider') == 'Dragon Rider'  # a plural s is no typo
    assert A.title_word_repair('The Armor of Light', 'The Armour of Light') == 'The Armor of Light'  # not a cut-off word


# ------------------------------------------------------------------------------------------------------------------- F463
def test_f463_series_label_subtitles():
    # Confessor: two own labels joined (Audible's series of the recording: Chainfire Trilogy #3). F584 (field loop titles round 6, user
    # 2026-12-07): the sub-series the series field does not hold stays, only the own label goes (like Chainfire 9 / 10 in the library)
    assert A.new_book_subtitle('Chainfire Trilogy, Part 3, Sword of Truth, Book 11', [S('Sword of Truth', '11')],
                               [P('Sword of Truth', '11'), P('Chainfire Trilogy', '3')], 'English') == 'Chainfire Trilogy, Part 3'
    assert A.new_book_subtitle('The Wandering Inn Series, Book 2: Parts 1 and 2', [S('The Wandering Inn', '2')], [P('The Wandering Inn', '2')], 'English') == ''
    assert A.new_book_subtitle('Das Geheimnis der großen Schwerter 2 -', [S('Das Geheimnis der Großen Schwerter', '2')],
                               [P('Das Geheimnis der Großen Schwerter', '2')], 'German') == ''
    # guards: F376 another volume's label stays; F373 a sub-series label alone stays; library: only ABS series count; F66; ranges
    assert A.new_book_subtitle('Chainfire Trilogy, Part 2, Sword of Truth, Book 10', [S('Sword of Truth', '11')],
                               [P('Sword of Truth', '11'), P('Chainfire Trilogy', '3')], 'English') == 'Chainfire Trilogy, Part 2, Sword of Truth, Book 10'
    assert A.new_book_subtitle('Shadow of Terra, Book 2', [S('The Duchy of Terra', '8')], [P('The Duchy of Terra', '8')], 'English') == 'Shadow of Terra, Book 2'
    c = B.clean_series_label_subtitle
    assert c('Chainfire Trilogy, Part 3, Sword of Truth, Book 11', [S('Sword of Truth', '11')], 'English') == 'Chainfire Trilogy, Part 3'  # F584
    assert c('A Discworld Novel', [S('Discworld', '4')], 'English') == ''  # F558 (user 2026-12-06): the own series tagline goes (was kept)
    assert c('A Discworld Novel', [S('Ankh-Morpork City Watch', '4')], 'English') == 'A Discworld Novel'  # another series' tagline stays
    assert c('Book 3, 4', [S('Discworld', '3')], 'English') == 'Book 3, 4'
    assert c('The Wandering Inn Series, Book 2: Parts 1 and 2', [S('The Wandering Inn', '3')], 'English') != ''  # another number
    assert B.joined_label_parts('Legend of the Arch Magus, Book 5, 6') is None


def test_f463_confessor_new_book():
    A.SERIES_FACTS[('L', 'sword of truth')] = {'n': 5, 'authors': set(), 'folders': {'sword of truth'}, 'name': 'Sword of Truth', 'langs': {'English': 5}}
    try:
        c = _book('B0P6ST0001', 'Confessor', 'Terry Goodkind', 'Sam Tsoutsouvas', 1395, 'Sword of Truth', '11', 'Confessor',
                  sub='Chainfire Trilogy, Part 3, Sword of Truth, Book 11', aud_series=[('Sword of Truth', '11', 'S0ST'), ('Chainfire Trilogy', '3', 'S0CT')])
    finally: A.SERIES_FACTS.clear()
    assert last(c, 'subtitle') == 'Chainfire Trilogy, Part 3', c  # F584 (round 6): the sub-series label stays


# ------------------------------------------------------------------------------------------------------------------- F464
def _hc(title, author, votes):
    return {'id': 7, 'slug': 's', 'url': 'https://hardcover.app/books/s', 'source': 'search', 'title': title, 'alts': [], 'authors': [author],
            'val': 4.0, 'count': 900, 'series': [], 'genre_votes': votes, 'year': None, 'edition_years': [], 'contributions': []}


def test_f464_odd_only_audible_genre_takes_hardcovers_main_genre():
    p = dict(_product('B0P6GE0001', 'Steelheart', ['Brandon Sanderson'], ['MacLeod Andrews'], 734, series=[('Reckoners', '1', 'S0RK')]),
             category_ladders=LAD('Romance'))
    meta = {'title': 'Steelheart', 'authors': [{'name': 'Brandon Sanderson'}], 'narrators': ['MacLeod Andrews'], 'asin': p['asin'],
            'series': [{'id': 'r1', 'name': 'The Reckoners', 'sequence': '1'}]}
    c = run_book('Brandon Sanderson/The Reckoners/01 - Steelheart {MacLeod Andrews}', meta, p,
                 hc=_hc('Steelheart', 'Brandon Sanderson', [('Fantasy', 5), ('Science Fiction', 3), ('Young Adult', 4)]))
    g = last(c, 'genres') or []
    assert 'Fantasy' in g and 'Romance' not in g, c
    assert A.hc_main_genre_fix(['Contemporary Fiction'], [('Fantasy', 3)]) == ['Fantasy']
    # guards: Hardcover's readers name the genre too / no clear Fantasy-SF vote / the book has Fantasy already / you removed Fantasy
    assert A.hc_main_genre_fix(['Horror', 'Supernatural'], [('Fantasy', 3), ('Horror', 8)]) is None
    assert A.hc_main_genre_fix(['Romance'], [('Fantasy', 3), ('Science Fiction', 3)]) is None
    assert A.hc_main_genre_fix(['Romance'], [('Fantasy', 2)]) is None
    assert A.hc_main_genre_fix(['Romance', 'Epic Fantasy'], [('Fantasy', 9)]) is None
    assert A.hc_main_genre_fix(['Thriller', 'Supernatural'], [('Fantasy', 6)]) is None  # The Green Mile: more than one genre
    assert A.hc_main_genre_fix(['Young Adult'], [('Fantasy', 7), ('Science Fiction', 2)]) == ['Fantasy', 'Young Adult']  # audience stays
    assert A.hc_main_genre_fix(['Romance'], [('Fantasy', 9)], {'fantasy'}) is None


# ------------------------------------------------------------------------------------------------------------------- F465
def test_f465_hardcover_search_without_edition_label_and_top_hit_reason():
    asked = []

    def hq(query, variables=None):
        asked.append((variables or {}).get('q'))
        return {'search': {'results': {'hits': [{'document': {'id': '11', 'title': 'Excession', 'author_names': ['Iain M. Banks']}}]}}}
    saved = (A.hc_query, A.HC_CTX.copy())
    A.hc_query = hq
    try: res, lines = _with_logs(lambda: A._hardcover_lookup('L_x', ['Consider Phlebas: Booktrack Edition'], ['Iain M. Banks'], None, None, None, False, []))
    finally: A.hc_query = saved[0]
    assert res is None
    assert asked and asked[0] == 'Consider Phlebas Iain M. Banks', asked
    assert any("top hit 'Excession' rejected" in x for x in lines), lines
    assert A.RE_HC_SEARCH_EDITION.sub('', 'Consider Phlebas (Booktrack Edition)') == 'Consider Phlebas'
    assert A.RE_HC_SEARCH_EDITION.sub('', 'The Hidden Kingdom: Special Edition') == 'The Hidden Kingdom: Special Edition'
    # a recording's own edition stays in the search (the Full-Cast / dramatized edition can be its own Hardcover book)
    assert A.RE_HC_SEARCH_EDITION.sub('', 'Harry Potter and the Goblet of Fire (Full-Cast Edition)') == 'Harry Potter and the Goblet of Fire (Full-Cast Edition)'


# ------------------------------------------------------------------------------------------------------------------- F466
def _siblings(series, titles):
    A.SERIES_BOOKS[('L', series.lower())] = [{'num': str(i + 1), 'title': t, 'key': f'L_sib{i}', 'name': series} for i, t in enumerate(titles)]


def test_f466_series_prefix_kept_when_the_siblings_carry_it():
    try:
        # F574 (user 2026-12-07, reverses this F466 case): the siblings' 'Space Team: ...' no longer count - the full own series name without
        # a number goes, only the volume name stays
        _siblings('Space Team', ['Space Team', 'Space Team: The Time Titan of Tomorrow', 'Space Team: Song of the Space Siren', 'Planet of the Japes'])
        c = _book('B0P6SB0001', 'Space Team: Planet of the Japes', 'Barry J. Hutchison', 'Phil Thron', 600, 'Space Team', '5', 'Planet of the Japes')
        assert last(c, 'title') in (None, 'Planet of the Japes'), c
        # F466 still holds for a prefix WITH the own number ('Book of the Dead 2: ...' siblings)
        _siblings('Book of the Dead', ['Book of the Dead 1: Awakening', 'Book of the Dead 3: Masquerade'])
        assert A.series_prefix_siblings('L', 'L_x', 'Book of the Dead 2: Sacrifice', 'Sacrifice', [S('Book of the Dead', '2')])
        # Baron-like: the siblings carry no prefix -> stripped as F460
        _siblings("Ajax's Ascension", ['The Divine Witness', 'The Delves', "Ajax's Ascension: The Capital"])
        c = _book('B0P6SB0002', "Ajax's Ascension: The Baron", 'Keleros', 'Boise Blue', 942, "Ajax's Ascension", '3', 'The Baron')
        assert last(c, 'title') in (None, 'The Baron'), c
        assert not A.series_prefix_siblings('L', 'L_x', 'Otherland 3: Mountain of Black Glass', 'Mountain of Black Glass', [S('Otherland', '3')])  # no siblings
    finally: A.SERIES_BOOKS.clear()
