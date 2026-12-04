"""F480 (round 40): rating_only_pass ignores a stored Audible product of a removed / replaced ASIN"""
import os
def test_source():
    src = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "if aud and str(aud.get('asin') or '') != str(meta.get('asin') or '') and (RESULTS.get(key) or {}).get('status') != 'other_edition': aud = {}" in src
