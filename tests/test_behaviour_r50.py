"""Round 50: F500 identity switch clears the old subtitle; F501 identity_subtitle drops own-series labels like a new book"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A


def test_identity_label_dropped():
    ser = [{'name': 'The Last Dragonslayer Chronicles', 'part': '3'}]
    assert A.new_book_subtitle('Last Dragonslayer Book 3', [], ser, 'English') == ''
    assert A.identity_subtitle('Last Dragonslayer Book 3', [{'name': 'The Last Dragonslayer Chronicles', 'sequence': '3'}], 'English', ser) == ''


def test_real_subtitle_kept():
    ser = [{'name': 'Dresden Files', 'part': '1'}]
    assert A.identity_subtitle('A Memoir of Murder', [{'name': 'Dresden Files', 'sequence': '1'}], 'English', ser) == 'A Memoir of Murder'


def test_clear_source():
    assert "F500 (round 50)" in open(A.__file__, encoding='utf-8').read()
