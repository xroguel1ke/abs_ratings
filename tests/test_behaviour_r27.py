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
