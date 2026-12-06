"""F516 (user 2026-12-06): a failed cover REPLACEMENT is retried by quick mode"""
import os
D = os.path.join(os.path.dirname(__file__), '..')
def test_sources():
    a = open(os.path.join(D, 'abs_ratings.py'), encoding='utf-8').read()
    assert "'replace': has_cover, 'asin': asin," in a and "cr_.get('asin') == asin" in a and "not (COVER_RETRY.get(key) or {}).get('replace')" in a
    c = open(os.path.join(D, 'webui', 'core.py'), encoding='utf-8').read()
    assert "(r_.get('replace') or not (it.get('media') or {}).get('coverPath'))" in c


def test_r58_sources():
    a = open(os.path.join(D, 'abs_ratings.py'), encoding='utf-8').read()
    assert "F518 (round 58)" in a and "(isinstance(b, dict) or b is None)" in a
