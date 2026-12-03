"""Main-library dry run 2026-12-03 (P7, F470-F476): the dry run of the new code over the existing 3338-book library planned 13 wrong and
~25 questionable writes. Every wrong case below runs on the book's REAL Audible ladders (genre_ladders.json) or the real subtitle /
summary text. Each test fails on 16d60dc and passes with the patch."""
import os, sys, tempfile
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()  # F361: tests set it unconditionally (the image sets /config)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A
import abs_series as B
from test_shadow_p1 import run_book, _product, last

LF = 'Literature & Fiction > Genre Fiction > '
SFF = 'Science Fiction & Fantasy > '
L = lambda *ls: [x.split(' > ') for x in ls]
LAD = lambda *ls: [{'ladder': [{'name': x} for x in l.split(' > ')]} for l in ls]
K = lambda gs: {B.genre_key(g) for g in gs}


# ------------------------------------------------------------------------------------------------------------------- F470
def test_f470_single_step_shelves_and_general_fiction_not_on_speculative_books():
    cases = [  # (book, current genres, real ladders, the planned wrong genre)
        ('Gamer for Love', ['Fantasy', 'Epic Fantasy', 'Paranormal'],
         L(LF + 'Sagas', SFF + 'Fantasy > Epic', SFF + 'Fantasy > Paranormal & Urban > Paranormal', SFF + 'Science Fiction'), 'Sagas'),
        ('Isekai Magus 3', ['LitRPG', 'Fantasy', 'Epic Fantasy'], L(LF + 'Sagas', SFF + 'Fantasy > Epic'), 'Sagas'),
        ('The Road', ['Literary Fiction', 'Science Fiction'],
         L(LF + 'Coming of Age', LF + 'Literary Fiction', LF + 'Sagas', SFF + 'Science Fiction'), 'Sagas'),
        ('The Last Druid', ['Fantasy', 'Epic Fantasy', 'High Fantasy'], L(LF + 'Sagas', SFF + 'Fantasy > Epic', SFF + 'Science Fiction > Adventure'), 'Sagas'),
        ('Children of God', ['Literary Fiction', 'Historical Fiction', 'Science Fiction'],
         L(LF + 'Literary Fiction', LF + 'Sagas', 'Literature & Fiction > Historical Fiction', SFF + 'Fantasy', SFF + 'Science Fiction > Adventure'), 'Sagas'),
        ('Outcast of Redwall', ['Fantasy'], L(LF + 'Contemporary Fiction'), 'Contemporary Fiction'),
        ('The Familiar', ['Historical Fiction', 'Fantasy', 'Renaissance', 'Historical Fantasy'],
         L(LF + 'Contemporary Fiction', LF + 'Magical Realism', 'Literature & Fiction > Historical Fiction > Renaissance', SFF + 'Fantasy > Historical'),
         'Contemporary Fiction'),
        ('The Vastalimi Gambit', ['Thriller', 'Science Fiction', 'Medical & Forensic', 'Military Science Fiction'],
         L(LF + 'Medical', LF + 'War & Military', 'Mystery, Thriller & Suspense > Thriller & Suspense > Medical & Forensic',
           SFF + 'Science Fiction > Adventure', SFF + 'Science Fiction > Military'), 'Medical'),
        ('The Magicians', ['Literary Fiction', 'Fantasy', 'Epic Fantasy', 'Contemporary Fantasy'],
         L(LF + 'Literary Fiction', LF + 'Psychological', SFF + 'Fantasy > Epic', SFF + 'Fantasy > Paranormal & Urban > Contemporary'), 'Psychological'),
        ('The Midnight Library', ['Literary Fiction', 'Science Fiction'],
         L(LF + 'Literary Fiction', "Literature & Fiction > Women's Fiction", SFF + 'Science Fiction > Time Travel'), "Women's Fiction"),
        ('The Starless Sea', ['Romance', 'Fantasy', 'Fantasy Romance', 'Historical Fantasy'],
         L('Literature & Fiction > Classics', "Literature & Fiction > Women's Fiction", 'Romance > Fantasy', SFF + 'Fantasy > Historical'), "Women's Fiction"),
        ('Shadow and Bone', ['Fantasy', "Children's Audiobooks", 'Adventure', 'Young Adult', 'Epic Fantasy'],
         L("Children's Audiobooks > Literature & Fiction > Scary Stories", "Children's Audiobooks > Science Fiction & Fantasy > Fantasy & Magic > Action & Adventure",
           'Teen & Young Adult > Literature & Fiction', 'Teen & Young Adult > Science Fiction & Fantasy > Fantasy > Epic',
           'Teen & Young Adult > Science Fiction & Fantasy > Science Fiction'), 'Scary Stories'),
    ]
    for book, cur, lads, bad in cases:
        g = B.rebuild_genres(cur, lads, 6)
        assert B.genre_key(bad) not in K(g), (book, g)
        assert B.rebuild_genres(g, lads, 6) == g, (book, 'idempotent')
    # the good ones stay: Satire on Discworld, Animal Fiction on Redwall, Sagas on Follett, Magical Realism on Gwendy / The Familiar
    keep = [(['Fantasy', 'Humorous'], L('Comedy & Humor > Literature & Fiction > Satire', SFF + 'Fantasy > Epic'), 'Satire'),
            (['Fantasy'], L("Children's Audiobooks > Literature & Fiction > Animal Fiction", SFF + 'Fantasy > Epic'), 'Animal Fiction'),
            (['Historical Fiction'], L(LF + 'Sagas', 'Literature & Fiction > Historical Fiction'), 'Sagas'),
            (['Fantasy', 'Horror'], L(LF + 'Magical Realism', SFF + 'Fantasy > Paranormal & Urban > Paranormal'), 'Magical Realism'),
            (['Historical Fiction', 'Fantasy', 'Historical Fantasy'], L(LF + 'Magical Realism', SFF + 'Fantasy > Historical'), 'Magical Realism')]
    for cur, lads, good in keep:
        assert good in B.rebuild_genres(cur, lads, 6), (cur, good)
    # a single-step genre the book already has is never removed by the rule (only adds are judged)
    assert 'Sagas' in B.rebuild_genres(['Fantasy', 'Sagas'], L(LF + 'Sagas', SFF + 'Fantasy > Epic'), 6)
    # Magical Realism not on a LitRPG book (Judicator Jane / Sovereign Mage)
    assert 'Magical Realism' not in B.rebuild_genres(['LitRPG', 'Fantasy'], L(LF + 'Magical Realism', SFF + 'Fantasy > Epic'), 6)


def test_f470_series_fill_takes_no_sagas_onto_a_fantasy_volume():
    lads = {f'L_{i}': L(LF + 'Sagas', SFF + 'Fantasy > Epic') for i in range(2, 5)}
    lads['L_1'] = L(SFF + 'Fantasy > Epic')
    ctx = {'abs_update': lambda *a, **k: True, 'dry_run': False, 'genre_max': 6, 'genre_ladders': lads, 'genre_series_drops': {}}
    rec = lambda i, g: {'id': str(i), 'lib': 'L', 'title': f'b{i}', 'genres': g, 'tags': set(), 'series': [{'name': 'Darkhand'}]}
    rs = [rec(1, ['Fantasy', 'Epic Fantasy'])] + [rec(i, ['Fantasy', 'Epic Fantasy', 'Sagas']) for i in range(2, 5)]
    B.series_genre_fill(ctx, rs)
    assert 'Sagas' not in rs[0]['genres'], rs[0]['genres']


# ------------------------------------------------------------------------------------------------------------------- F471
def test_f471_audibles_epic_catch_all_not_added_next_to_a_named_subgenre():
    epic = SFF + 'Fantasy > Epic'
    cases = [  # the dry run's books; Audible's live answer carried a 'Fantasy > Epic' ladder (the only path to 'Epic Fantasy')
        ("The Shepherd's Crown", ['Fantasy', 'Young Adult', 'Sword & Sorcery', 'Satire', 'Humorous'],
         L('Teen & Young Adult > Science Fiction & Fantasy > Fantasy > Action & Adventure', 'Teen & Young Adult > Science Fiction & Fantasy > Fantasy > Sword & Sorcery', epic)),
        ('I Shall Wear Midnight', ['Humorous', 'Fantasy', 'Young Adult', 'Sword & Sorcery', 'Satire'],
         L('Teen & Young Adult > Literature & Fiction > Humor', 'Teen & Young Adult > Science Fiction & Fantasy > Fantasy > Sword & Sorcery', epic)),
        ('Bookshops & Bonedust', ['Fantasy', 'Romance', 'Fantasy Romance', 'Gaslamp'],
         L('LGBTQ+ > Literature & Fiction', 'Romance > Fantasy', SFF + 'Fantasy > Action & Adventure', SFF + 'Fantasy > Dragons & Mythical Creatures', epic)),
        ('Mushoku Tensei 23', ['Fantasy', 'High Fantasy', 'Light Novel', 'Young Adult', 'Romance'], L(SFF + 'Fantasy > Action & Adventure', epic)),
    ]
    for book, cur, lads in cases:
        g = B.rebuild_genres(cur, lads, 6)
        assert 'Epic Fantasy' not in g, (book, g)
        assert B.rebuild_genres(g, lads, 6) == g, (book, 'idempotent')
    # still taken: a plain fantasy book (also a new import without genres), and an Epic Fantasy the book has stays
    assert 'Epic Fantasy' in B.rebuild_genres(['Fantasy'], L(epic), 6)
    assert 'Epic Fantasy' in B.rebuild_genres(['Fantasy', 'Light Novel', 'LitRPG'], L(epic), 6)  # LitRPG / light novels keep it (genre rework tests)
    assert 'Epic Fantasy' in B.rebuild_genres([], L(epic, SFF + 'Fantasy > Action & Adventure'), 6)
    assert 'Epic Fantasy' in B.rebuild_genres(['Fantasy', 'Epic Fantasy', 'Sword & Sorcery'], L(epic, SFF + 'Fantasy > Sword & Sorcery'), 6)


# ------------------------------------------------------------------------------------------------------------------- F472
def _sub_book(asin, title, sub, author, series, num):
    p = _product(asin, title, [author], ['Narrator ' + asin[-2:]], 600, sub=sub, series=[(series, num, 'S' + asin[-4:])])
    meta = {'title': title, 'subtitle': sub, 'authors': [{'name': author}], 'narrators': ['Narrator ' + asin[-2:]], 'asin': p['asin'],
            'series': [{'id': 'x' + asin[-4:], 'name': series, 'sequence': num}]}
    return run_book(f"{author}/{series}/{int(num):02d} - {title} {{Narrator {asin[-2:]}}}", meta, p)


def test_f472_real_subtitles_in_label_form_stay():
    c = _sub_book('B0P7SU0001', 'The Rise of the Dragon', 'An Illustrated History of the Targaryen Dynasty, Volume One', 'George R. R. Martin',
                  'The Targaryen Dynasty - The House of the Dragon', '1')
    assert last(c, 'subtitle') is None, c
    c = _sub_book('B0P7SU0002', 'Star Wars: Heir to the Empire', '(20th Anniversary Edition), The Thrawn Trilogy, Book 1', 'Timothy Zahn', 'The Thrawn Trilogy', '1')
    assert last(c, 'subtitle') is None, c
    c = _sub_book('B0P7SU0003', 'Tai-Pan', 'The Epic Novel of the Founding of Hong Kong: The Asian Saga, Book 2', 'James Clavell', 'The Asian Saga', '2')
    assert last(c, 'subtitle') == 'The Epic Novel of the Founding of Hong Kong', c
    # own series labels still go (Peter Grant, Chronicles of an Imperial Legionary Officer, Thomas Covenant)
    c = _sub_book('B0P7SU0004', 'Moon Over Soho', 'Peter Grant, Book 2', 'Ben Aaronovitch', 'Rivers of London', '2')
    assert last(c, 'subtitle') == '', c
    for s in ('Chronicles of an Imperial Legionary Officer, Book 1', 'The Chronicles of Thomas Covenant the Unbeliever, Book 2',
              'An Accidental Alchemist Mystery, Book 6', 'Valdemar: The Last Herald Mage, Book 1', 'Eisenhorn: Warhammer 40,000, Book 1'):
        assert A.label_subtitle_keep(s) is None, s
    assert A.identity_subtitle('The Epic Novel of the Founding of Hong Kong: The Asian Saga, Book 2', [{'name': 'The Asian Saga', 'sequence': '2'}]) \
        == 'The Epic Novel of the Founding of Hong Kong'


# ------------------------------------------------------------------------------------------------------------------- F473
def test_f473_hint_cut_keeps_the_audience_genre():
    # The Haunted Bookstore 2: Light Novel (hint) on a full list pushed 'Young Adult' out
    lads = L('Literature & Fiction > Horror > Occult', SFF + 'Fantasy > Paranormal & Urban > Contemporary',
             SFF + 'Fantasy > Paranormal & Urban > Paranormal', 'Teen & Young Adult > Literature & Fiction')
    g = B.rebuild_genres(['Light Novel', 'Horror', 'Fantasy', 'Occult', 'Contemporary Fantasy', 'Paranormal', 'Young Adult'], lads, 6)
    assert 'Young Adult' in g and 'Light Novel' in g and len(g) == 6, g
    assert B.rebuild_genres(g, lads, 6) == g


# ------------------------------------------------------------------------------------------------------------------- F474
def test_f474_no_childrens_shelf_next_to_young_adult():
    # Mockingjay: Audible's live answer filed it under Teen & Young Adult AND a Children's Audiobooks shelf
    lads = L('Teen & Young Adult > Literature & Fiction > Action & Adventure', 'Teen & Young Adult > Science Fiction & Fantasy > Science Fiction > Dystopian',
             "Children's Audiobooks > Literature & Fiction > Action & Adventure")
    g = B.rebuild_genres(['Science Fiction', 'Young Adult', 'Dystopian', 'Post Apocalyptic', 'Romance'], lads, 6)
    assert "Children's Audiobooks" not in g, g
    assert "Children's Audiobooks" in B.genres_from_audible(L("Children's Audiobooks > Literature & Fiction > Action & Adventure"))[1]  # alone it counts
    assert "Children's Audiobooks" in B.rebuild_genres(['Fantasy', "Children's Audiobooks", 'Young Adult'], lads, 6)  # one the book has stays


# ------------------------------------------------------------------------------------------------------------------- F475
def test_f475_runtime_note_at_the_end_of_audibles_summary_goes():
    body = '<p>Kip Guile hat einen Weg gefunden, den Bann des Weißen Königs zu brechen. ' * 6
    for summ, note in ((body + '<br /><br />Ungekürzte Lesung mit Bodo Primus ca. 27h 11min', '27h'),
                       (body + '…<p>(Laufzeit ca. 17 h)</p>', 'Laufzeit')):
        r = A.audible_result({'asin': 'B0P7DE0001', 'title': 'Lichtbringer', 'publisher_summary': summ}, 'B0P7DE0001', 'www.audible.de')
        assert note not in r['summary'] and 'Kip Guile' in r['summary'], r['summary'][-80:]
    # a sentence about hours, a short text and a 'Book 2 of 5' line stay
    for t in (body + '<br><br>She ran for 3 hours and won.', '<p>Short.</p><p>(Laufzeit ca. 17 h)</p>', body + '<p>Book 2 of 5</p>'):
        assert A.strip_runtime_tail(t) == t


# ------------------------------------------------------------------------------------------------------------------- F476
def test_f476_f464_fix_sticks_in_both_rebuilds():
    from test_shadow_p6 import _hc
    A.GENRE_SERIES_DROPS.clear()
    p = dict(_product('B0P7GE0001', 'Steelheart', ['Brandon Sanderson'], ['MacLeod Andrews'], 734, series=[('Reckoners', '1', 'S0RK')]),
             category_ladders=LAD('Romance'))
    meta = {'title': 'Steelheart', 'authors': [{'name': 'Brandon Sanderson'}], 'narrators': ['MacLeod Andrews'], 'asin': p['asin'],
            'series': [{'id': 'r1', 'name': 'The Reckoners', 'sequence': '1'}]}
    c = run_book('Brandon Sanderson/The Reckoners/01 - Steelheart {MacLeod Andrews}', meta, p,
                 hc=_hc('Steelheart', 'Brandon Sanderson', [('Fantasy', 5), ('Science Fiction', 3)]))
    fixed = last(c, 'genres') or []
    assert 'Romance' not in fixed and 'Fantasy' in fixed, c
    keys = [k for k in A.GENRE_SERIES_DROPS if not k.startswith(B.HCFIX_PREFIX)]
    assert len(keys) == 1 and 'romance' in A.GENRE_SERIES_DROPS[keys[0]] and 'romance' in A.GENRE_SERIES_DROPS[B.HCFIX_PREFIX + keys[0]], A.GENRE_SERIES_DROPS
    # book step rebuild (extra_drop = the series drops) keeps the fix
    lads = L('Romance')
    assert 'Romance' not in B.rebuild_genres(fixed, lads, 6, set(A.GENRE_SERIES_DROPS[keys[0]]))
    # series task: its series check rebuilds the drops every run - the F464 mark survives and its rebuild keeps the fix
    ctx = {'abs_update': lambda *a, **k: True, 'dry_run': False, 'genre_max': 6, 'genre_ladders': {'L_1': lads},
           'genre_series_drops': {'L_1': ['romance'], B.HCFIX_PREFIX + 'L_1': ['romance']}}
    rs = [{'id': '1', 'lib': 'L', 'title': 'Steelheart', 'genres': ['Fantasy'], 'tags': set(), 'series': []}]
    B.series_genre_fill(ctx, rs)
    assert rs[0]['genres'] == ['Fantasy'], rs[0]['genres']
    assert 'romance' in ctx['genre_series_drops'].get('L_1', []) and B.HCFIX_PREFIX + 'L_1' in ctx['genre_series_drops'], ctx['genre_series_drops']
    B.series_genre_fill(ctx, rs)  # a second run: still kept
    assert rs[0]['genres'] == ['Fantasy'] and B.HCFIX_PREFIX + 'L_1' in ctx['genre_series_drops']


def test_review_bare_novel_of_is_a_label():
    import abs_ratings as A
    assert A.label_subtitle_keep('A Novel of the Dresden Files, Book 15') is None
    assert A.label_subtitle_keep('The Epic Novel of the Founding of Hong Kong: The Asian Saga, Book 2') == 'The Epic Novel of the Founding of Hong Kong'
    src = open(A.__file__, encoding='utf-8').read()
    assert "if not DRY_RUN: rw_json(GENRE_SERIES_DROPS_FILE, GENRE_SERIES_DROPS)  # review: saved at once" in src
