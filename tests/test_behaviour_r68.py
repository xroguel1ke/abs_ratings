"""F529 (round 68): series_variant on decomposed umlauts; round 67 improvement: '11-22-63' folder title stays"""
import os, sys, tempfile, unicodedata
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S
import abs_ratings as A


def test_nfd_variant():
    assert 'dramatized' in S.series_variant(unicodedata.normalize('NFD', 'Die Zwerge (Hörspiel)'))
    assert S.series_variant(None) == frozenset()


def test_folder_title_date():
    assert A.folder_book_title({'relPath': 'Stephen King/11-22-63 {Craig Wasson}'}) == '11-22-63'
    assert A.folder_book_title({'relPath': 'A/S/01 - Title {N}'}) == 'Title'
    assert A.folder_book_title({'relPath': 'A/S/02 -Title {N}'}) == 'Title'
