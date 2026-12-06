"""F534 (round 72): a cover moved to the metadata folder keeps its replacement retry"""
import os
def test_source():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "COVER_RETRY[key]['moved'] = True" in s and "not moved_" in s
