"""F646 (corpus test 2026-12-11, batch 2 genres: review of 300 fresh imports of run t4): Classics by the first-publication year, bare
main-genre roots next to fiction ladders, History / Biographies & Memoirs as non-fiction main genres, vague non-fiction leaves, audience
roots over non-fiction shelves, origin names, Erotica > Romantic, Drama & Plays, Mash-Ups."""
import abs_ratings as A
import abs_series as S


def _prod(ladders=()):
    return {'asin': 'B000000001', 'title': 'T', 'authors': [{'name': 'Jane Doe'}], 'publisher_name': 'Pub',
            'category_ladders': [{'ladder': [{'name': n} for n in lad]} for lad in ladders]}


def _lads(*ls):
    return [s.split(' > ') for s in ls]


# 1 - F87: Hardcover's first-publication year decides when known; the release-year exception is OFF (live check 2026-12-11: 61 modern
# library books are filed under 'Literature & Fiction > Classics' on Audible)
def test_classics_modern_first_publication_year():
    cm = S.classics_modern646
    assert cm('2026', '2026-01-10', None) is True         # only the release year known: modern as before (F87)
    assert cm('1877', '2026-01-10', None) is False        # old book
    assert cm('2017', '2017-06-01', '2017') is True       # Hardcover knows the book: Noobtown stays modern
    assert cm('2022', '2022-01-01', '1899') is False      # Hardcover's first release is old: Classics stays
    assert cm('2017', None, None) is True
    assert cm('', '2020', None) is False


def test_series_task_classics_uses_hardcover():
    recs = [{'lib': 'L', 'id': 'a', 'title': 'Resurrection', 'series': [], 'genres': ['Classics', 'Psychological'], 'tags': set(), 'year': '2026'},
            {'lib': 'L', 'id': 'b', 'title': 'Noobtown', 'series': [], 'genres': ['Classics', 'LitRPG'], 'tags': set(), 'year': '2017'}]
    ctx = {'abs_update': lambda *a, **k: True, 'dry_run': True, 'genre_max': 6, 'genre_ladders': {},
           'classics_years646': {'L_a': ('2026-01-10', '1899'), 'L_b': ('2017-06-01', '2017')}}
    S.series_genre_fill(ctx, recs)
    assert 'Classics' in recs[0]['genres']
    assert 'Classics' not in recs[1]['genres']


# 2 - a bare main-genre root next to another fiction ladder
def test_bare_romance_root_next_to_fiction_ladder():
    r = A.audible_result(_prod([['Relationships, Parenting & Personal Development', 'Relationships'], ['Romance'],
                                ['Comedy & Humor', 'Literature & Fiction', 'Satire']]), 'B000000001', 'www.audible.com')
    assert ['Romance'] in r['meta_raw']['ladders']
    assert S.rebuild_genres(['Audiobook'], r['meta_raw']['ladders'], 6, set())[:1] == ['Romance']
    r = A.audible_result(_prod([['Literatur & Belletristik', 'Belletristik', 'Sport'], ['Liebesromane']]), 'B000000001', 'www.audible.de')
    assert 'Romance' in S.rebuild_genres(['Audiobook'], r['meta_raw']['ladders'], 6, set())
    # a non-fiction book: the bare root stays out (only the F643 nothing-left case adds it)
    r = A.audible_result(_prod([['Business & Careers', 'Marketing & Sales', 'Marketing'], ['Romance']]), 'B000000001', 'www.audible.com')
    assert ['Romance'] not in r['meta_raw']['ladders']


# 3 - History / Biographies & Memoirs as main genre, vague leaves, World
def test_history_root_is_main_genre():
    assert S.rebuild_genres(['Audiobook'], _lads('History > Asia', 'History > Europe', 'History > Europe > Medieval'), 6, set())[:1] == ['History']
    assert S.rebuild_genres([], _lads('History > Europe > Medieval', 'History > World'), 6, set()) == ['History']  # Medieval: a theme tag
    assert S.rebuild_genres([], _lads('History > World'), 6, set()) == ['History']
    g = S.rebuild_genres(['Audiobook'], _lads('Biographies & Memoirs > Military & War > World War I', 'History > Military > Wars & Conflicts > World War I'), 6, set())
    assert g[:2] == ['Biographies & Memoirs', 'History'] and 'World War I' in g


def test_history_never_on_fiction_or_as_topic_leaf():
    assert not S.history_ok646(_lads('Literature & Fiction > Historical Fiction', 'Science Fiction & Fantasy > Fantasy > Epic'))
    assert not S.history_ok646(_lads('Computers & Technology > History & Culture > History'))
    assert S.history_ok646(_lads("Children's Audiobooks > History > Europe"))
    assert S.history_ok646({'ladders': _lads('History > Europe')})
    assert not S.history_ok646(None)
    # an old 'History' (file tag) on a novel goes; a History leaf of another topic is that topic's history
    assert 'History' not in S.rebuild_genres(['Fantasy', 'History'], _lads('Science Fiction & Fantasy > Fantasy > Epic'), 6, set())
    g = S.rebuild_genres(['Audiobook'], _lads('Religion & Spirituality > Christianity > History', 'Computers & Technology > History & Culture > History'), 6, set())
    assert 'History' not in g and 'Christianity' in g
    # Biographies & Memoirs / History are no main genre of a novel (biographical fiction keeps its fiction genres)
    g = S.rebuild_genres(['Audiobook'], _lads('Literature & Fiction > Historical Fiction', 'Biographies & Memoirs > Historical'), 6, set())
    assert 'Biographies & Memoirs' not in g and 'Historical Fiction' in g


def test_vague_leaves_take_their_parent():
    assert S.rebuild_genres([], _lads('Politics & Social Sciences > Philosophy > Eastern', 'Religion & Spirituality > Buddhism'), 6, set()) == ['Philosophy', 'Buddhism']
    assert 'Economics' in S.rebuild_genres(['Audiobook'], _lads('Money & Finance > Economics > Theory'), 6, set())
    g = S.rebuild_genres(['Audiobook'], _lads('Biographies & Memoirs > True Crime > Murder', 'History > Americas > United States > State & Local'), 6, set())
    assert 'State & Local' not in g and 'United States' in g
    assert S.vague_leaf_parent646(['Corporate & Public Finance', 'Corporate']) == ''
    assert S.vague_leaf_parent646(['Philosophy', 'Metaphysics']) is None
    # fiction context words keep their GENRE_CTX meaning
    assert 'Historical Romance' in S.rebuild_genres(['Audiobook'], _lads('Romance > Historical'), 6, set())


# 4 - an audience root over a non-fiction shelf is no fiction ladder (the football book kept only 'Young Adult')
def test_audience_root_over_nonfiction_shelf():
    assert not S.fiction_ladder646(['Teen & Young Adult', 'Sports & Outdoors'])
    assert S.fiction_ladder646(['Teen & Young Adult', 'Science Fiction & Fantasy', 'Fantasy'])
    assert not S.fiction_ladder646(['History', 'Europe'])
    g = S.rebuild_genres(['Audiobook'], _lads('Biographies & Memoirs > Sports', 'Sports & Outdoors > Football', 'Teen & Young Adult > Sports & Outdoors'), 6, set())
    assert {'Sports', 'Football', 'Young Adult'} <= set(g)


# 5 - names: origin names, Erotica > Romantic, Drama & Plays, Mash-Ups
def test_genre_names():
    for o in ('Polish literature', 'British literature', 'Asian Literature', 'Swedish literature', 'Irish Literature'):
        assert S.canonical_genre(o) is None, o
    assert S.canonical_genre('Classic literature') == 'Classic literature'
    assert S.canonical_genre('Juvenile Literature') == "Children's Audiobooks"
    assert S.canonical_genre('Drama & Plays') == 'Drama'
    assert S.canonical_genre('Mash-Ups') is None
    assert S.canonical_genre('History') == 'History'
    g = S.rebuild_genres(['Audiobook'], _lads('Erotica > Literature & Fiction > LGBTQ+', 'Erotica > Literature & Fiction > Romantic', 'LGBTQ+ > Romance'), 6, set())
    assert 'Romantic' not in g and 'Romance' in g
    assert 'Drama' in S.rebuild_genres(['Audiobook'], _lads('Literature & Fiction > Classics', 'Literature & Fiction > Drama & Plays'), 6, set())


def test_series_fill_no_origin_name_no_history_on_fiction():
    recs = [{'lib': 'L', 'id': 'n', 'title': 'Sword of Destiny', 'series': [{'name': 'The Witcher', 'sequence': '0.2'}], 'genres': ['Fantasy', 'Epic Fantasy'],
             'tags': set(), 'year': '1992'}]
    for i in range(3):
        recs.append({'lib': 'L', 'id': f'o{i}', 'title': f'W{i}', 'series': [{'name': 'The Witcher', 'sequence': str(i + 1)}],
                     'genres': ['Fantasy', 'Epic Fantasy', 'Polish literature', 'History'], 'tags': set(), 'year': '1994'})
    S.series_genre_fill({'abs_update': lambda *a, **k: True, 'dry_run': True, 'genre_max': 6,
                         'genre_ladders': {'L_n': _lads('Science Fiction & Fantasy > Fantasy > Epic')}}, recs)
    assert 'Polish literature' not in recs[0]['genres'] and 'History' not in recs[0]['genres']


def test_genre_cleanup_history_only_with_history_ladder():
    recs = [{'lib': 'L', 'id': 'h', 'title': 'Byzantium', 'series': [], 'genres': ['History', 'Asia'], 'tags': set(), 'language': 'English'},
            {'lib': 'L', 'id': 'f', 'title': 'A Novel', 'series': [], 'genres': ['Fantasy', 'History', 'Polish literature'], 'tags': set(), 'language': 'English'}]
    ctx = {'abs_update': lambda *a, **k: True, 'dry_run': True, 'genre_max': 0,
           'genre_ladders': {'L_h': _lads('History > Asia'), 'L_f': _lads('Science Fiction & Fantasy > Fantasy > Epic')}}
    S.normalize_genres(ctx, recs)
    assert recs[0]['genres'] == ['History', 'Asia']
    assert recs[1]['genres'] == ['Fantasy']


def test_hardcover_fill_history_only_with_history_ladder():
    votes = [('History', 30), ('Mystery', 20)]
    assert 'History' not in A.hc_fill_genres(['Historical Fiction'], votes, 6, 'English', None, _lads('Literature & Fiction > Historical Fiction'))
    assert 'History' in A.hc_fill_genres(['Asia'], votes, 6, 'English', None, _lads('History > Asia'))
