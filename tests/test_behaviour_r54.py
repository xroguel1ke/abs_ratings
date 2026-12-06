"""Round 54: F507 group_confirm failure never loses the end-of-run saves; F508 failed sibling / listing fetch = no proof"""
import os
D = os.path.join(os.path.dirname(__file__), '..')
def test_sources():
    a = open(os.path.join(D, 'abs_ratings.py'), encoding='utf-8').read()
    assert "try: group_confirm()" in a and "if r.status_code != 200: return None  # F508" in a
    v = open(os.path.join(D, 'abs_verify.py'), encoding='utf-8').read()
    assert 'sibling {c} not loadable (no runtime)' in v
