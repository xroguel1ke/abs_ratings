"""F128 (user 2026-12-01): a genre / tag removed on the review list is remembered in user_drops.json and leaves the list.
Run: python -m pytest tests/test_webui_outliers.py"""
import os, sys, tempfile

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, ROOT)
import webui.core as C  # noqa: E402


def test_user_drop_and_decision():
    C._save_json(os.path.join(C.CONFIG_DIR, 'merge_review.json'), {'outliers': [{'id': 'outlier|L|1|youngadult'}, {'id': 'outlier|L|1|tiein'}]})
    C.add_user_drop('L_1', 'genres', 'Young Adult'); C.add_user_drop('L_1', 'genres', 'young adult'); C.add_user_drop('L_1', 'tags', 'Tie-In')
    assert C._load_json(os.path.join(C.CONFIG_DIR, 'user_drops.json'), {}) == {'L_1': {'genres': ['youngadult'], 'tags': ['Tie-In']}}
    C.set_decision('outlier|L|1|youngadult', 'removed')
    assert [x['id'] for x in C.review()['outliers']] == ['outlier|L|1|tiein']


def test_dashboard_tile_counts_outliers():
    """F129: the dashboard tile 'Other' left out F128's outlier list."""
    import inspect, webui.app as W
    assert "len(rv.get('outliers') or [])" in inspect.getsource(W.dashboard)
