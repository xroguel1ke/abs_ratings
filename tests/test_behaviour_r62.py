"""F522 (round 62): Hardcover genre votes survive a rating-only refresh of the same book"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_gv_kept(monkeypatch):
    monkeypatch.setitem(A.HC_CACHE, 'k', {'id': 5, 'slug': 's', 'gv': {'LitRPG': 3}})
    assert A.hc_cache_entry('k', {'id': 5, 'slug': 's'}).get('gv') == {'LitRPG': 3}
    assert 'gv' not in A.hc_cache_entry('k', {'id': 6, 'slug': 't'})
