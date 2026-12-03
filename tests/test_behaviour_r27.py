"""Review round 27 (F381): the series fill adds no fantasy sub-genre to a book whose OWN Audible ladders already name one - the leaf is read
in context ('Fantasy > Epic' = Epic Fantasy, 'Paranormal & Urban > Contemporary' = Contemporary Fantasy), not as the bare word."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S


def _lads(*s): return [[x.strip() for x in l.split('>')] for l in s]


def _fill(own_lads, others):
    ctx = {'abs_update': lambda *a, **k: True, 'dry_run': False, 'genre_max': 6, 'genre_ladders': {'L_9': own_lads}, 'genre_drops': {}}
    rec = lambda i, g: {'id': str(i), 'lib': 'L', 'title': f'b{i}', 'genres': g, 'tags': set(), 'series': [{'name': 'Discworld'}]}
    rs = [rec(i, list(g)) for i, g in enumerate(others, 1)] + [rec(9, ['Fantasy', 'Humorous', 'Contemporary Fantasy'])]
    S.series_genre_fill(ctx, rs)
    return rs[-1]['genres']


def test_contemporary_ladder_blocks_epic_from_series():
    own = _lads('Science Fiction & Fantasy > Fantasy > Humorous', 'Science Fiction & Fantasy > Fantasy > Paranormal & Urban > Contemporary')
    g = _fill(own, [['Fantasy', 'Humorous', 'Epic Fantasy']] * 4)  # Making Money
    assert 'Epic Fantasy' not in g, g


def test_book_without_own_subgenre_still_takes_it():
    own = _lads('Science Fiction & Fantasy > Fantasy > Humorous')
    ctx = {'abs_update': lambda *a, **k: True, 'dry_run': False, 'genre_max': 6, 'genre_ladders': {'L_9': own}, 'genre_drops': {}}
    rec = lambda i, g: {'id': str(i), 'lib': 'L', 'title': f'b{i}', 'genres': g, 'tags': set(), 'series': [{'name': 'Discworld'}]}
    rs = [rec(i, ['Fantasy', 'Humorous', 'Epic Fantasy']) for i in range(1, 5)] + [rec(9, ['Fantasy', 'Humorous'])]
    S.series_genre_fill(ctx, rs)
    assert 'Epic Fantasy' in rs[-1]['genres'], rs[-1]['genres']


def test_leaf_in_context():
    assert S.ladder_leaf_genre(['Science Fiction & Fantasy', 'Fantasy', 'Epic']) == 'Epic Fantasy'
    assert S.ladder_leaf_genre(['Science Fiction & Fantasy', 'Fantasy', 'Historical']) == 'Historical Fantasy'
    assert S.ladder_leaf_genre(['Science Fiction & Fantasy', 'Fantasy', 'Action & Adventure']) is None


def _fill_one(own_lads, others, mine):
    ctx = {'abs_update': lambda *a, **k: True, 'dry_run': False, 'genre_max': 6, 'genre_ladders': {'L_9': own_lads}, 'genre_drops': {}}
    rec = lambda i, g: {'id': str(i), 'lib': 'L', 'title': f'b{i}', 'genres': g, 'tags': set(), 'series': [{'name': 'Black Company'}]}
    rs = [rec(i, list(g)) for i, g in enumerate(others, 1)] + [rec(9, list(mine))]
    S.series_genre_fill(ctx, rs)
    return rs[-1]['genres']


def test_catch_all_epic_ladder_does_not_block_military_from_series():
    # pre-deploy review: 'Fantasy > Epic' is Audible's catch-all - Shadows Linger keeps getting Military Fantasy from its series
    g = _fill_one(_lads('Science Fiction & Fantasy > Fantasy > Epic'), [['Fantasy', 'Epic Fantasy', 'Military Fantasy']] * 4, ['Fantasy', 'Epic Fantasy'])
    assert 'Military Fantasy' in g, g


def test_romance_placement_does_not_block():
    g = _fill_one(_lads('Romance > Fantasy', 'Science Fiction & Fantasy > Fantasy > Action & Adventure'),
                  [['Fantasy', 'Urban Fantasy']] * 4, ['Fantasy', 'Fantasy Romance'])
    assert 'Urban Fantasy' in g, g


def test_roman_series_label_subtitle_goes():
    """F383: 'Dark Tower V' on The Dark Tower #5 is only the own series + own number; another number or another name stays"""
    assert S.clean_series_label_subtitle('Dark Tower V', [{'name': 'The Dark Tower', 'sequence': '5'}], 'English') == ''
    assert S.clean_series_label_subtitle('Vainqueur the Dragon IV', [{'name': 'Vainqueur the Dragon', 'sequence': '4'}], 'English') == ''
    assert S.clean_series_label_subtitle('Dark Tower V', [{'name': 'The Dark Tower', 'sequence': '4'}], 'English') == 'Dark Tower V'
    assert S.clean_series_label_subtitle('Henry V', [{'name': 'Shakespeare', 'sequence': '5'}], 'English') == 'Henry V'


def test_subtitle_rules_see_audibles_numbered_series():
    """F382: with only the folder's series (no number) the subtitle rules also judge with Audible's numbered series of this recording"""
    src = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    i = src.index("ser_now = abs_updates.get('series') or meta.get('series') or []")
    assert "md_raw.get('series')" in src[i:i + 1200] and "and not label_names_other_volume(gen_s, ser_now)" in src
    import abs_ratings as A
    assert not A.label_names_other_volume('Forgotten Realms: War of the Spider Queen, Book 4',
                                          [{'name': 'Forgotten Realms: Anthologies', 'sequence': ''}, {'name': "R.A. Salvatore's War of the Spider Queen", 'sequence': '4'}])


def test_f382_only_same_or_missing_series():
    """pre-deploy review: Audible's numbered series joins ser_now only when ABS has none or the same one without a number"""
    src = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    i = src.index("ser_now = abs_updates.get('series') or meta.get('series') or []")
    assert "(not ser_now or any(_ssn(" in src[i:i + 1600]
    assert S._same_series_name('New Realm Online', 'New Realm Online') and not S._same_series_name('Book of the Long Sun Series', 'Solar Cycle')
