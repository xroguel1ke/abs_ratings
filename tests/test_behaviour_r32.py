"""Round 32: F396 cover apply falls back to Audible's 1215 px image; F397 a review-list removal carries its mid (reopened on a failed
apply); F398 'Fantasy > Contemporary' = Contemporary Fantasy (not the bare 'Contemporary')"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S


def test_contemporary_in_context():
    lads = [['Teen & Young Adult', 'Science Fiction & Fantasy', 'Fantasy', 'Contemporary']]
    g = S.rebuild_genres([], lads)
    assert 'Contemporary Fantasy' in g and 'Contemporary' not in g, g
    assert S.ladder_leaf_genre(['Romance', 'Historical']) == 'Historical Romance'
    assert S.ladder_leaf_genre(['Mystery, Thriller & Suspense', 'Mystery', 'Historical']) == 'Historical Mystery'


def test_cover_small_url():
    sys.argv = ['x']
    import abs_apply as P
    assert P.cover_small_url('https://m.media-amazon.com/images/I/91KWaSJVALL.jpg') == 'https://m.media-amazon.com/images/I/91KWaSJVALL._SL1215_.jpg'
    assert P.cover_small_url('https://m.media-amazon.com/images/I/91KWaSJVALL._SL1215_.jpg') is None
    assert P.cover_small_url('https://example.org/c.jpg') is None


def test_remove_outlier_plan_has_mid():
    src = open(os.path.join(os.path.dirname(__file__), '..', 'webui', 'app.py'), encoding='utf-8').read()
    i = src.index("if action == 'remove_outlier':"); j = src.index("if action not in ('merge', 'keep', 'merge_as')", i)
    assert "'dry_run': True, 'mid': mid}" in src[i:j]
