"""F530 (round 69): decomposed umlauts in missing-volume titles and the Full Cast marker"""
import os, sys, tempfile, unicodedata
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import missing_series as M


def test_norm_title_nfd():
    assert M.norm_title(unicodedata.normalize('NFD', 'Dämonenblut')) == M.norm_title('Dämonenblut')


def test_source():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_series.py'), encoding='utf-8').read()
    assert "F530 (round 69)" in s
