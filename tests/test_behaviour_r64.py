"""F525 (round 64): series prefix found when the current title still has its own series label"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_divine_creation():
    ser = [{'name': 'Ultimate Level 1', 'sequence': '10'}]
    cur = 'Divine Creation: Ultimate Level 1, Book 10'
    cut = A.audible_title_label_cut(cur, ser)
    assert cut == 'Divine Creation', cut
    assert A.series_prefix_title('Ultimate Level 1: Divine Creation', cut, ser) == 'Divine Creation'
