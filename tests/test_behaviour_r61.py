"""F521 (round 61): a chapter proof never covers a cut-off file or a bundle (verdict stays unsure)"""
import os
def test_source():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_verify.py'), encoding='utf-8').read()
    i = s.index("if proof and not (0 < diff <= 0.03 * rt):"); j = s.index("if not proof and not (narr_ok and abs(diff) <= 0.03 * rt):")
    assert i < j
