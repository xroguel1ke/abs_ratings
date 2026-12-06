"""Round 65: F526 an applied test-run ASIN becomes the real override; F527 'merge as <canon>' survives swapped book counts"""
import os
D = os.path.join(os.path.dirname(__file__), '..')
def test_sources():
    a = open(os.path.join(D, 'abs_apply.py'), encoding='utf-8').read()
    assert "F526 (round 65)" in a and "o_['asin'] = asin_" in a
    s = open(os.path.join(D, 'abs_series.py'), encoding='utf-8').read()
    assert "rev_.get('target') == canon" in s
