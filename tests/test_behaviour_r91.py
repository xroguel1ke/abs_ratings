"""F554 (round 91): no Hardcover description fallback while only a related edition matched"""
import os
def test_source():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "and not (aud_data or {}).get('related_edition') else ''  # F554" in s
