"""F520 (round 60): 'ungekürzt' (unabridged) is no abridged edition marker"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S


def test_ungekuerzt():
    assert 'abridged' not in S.series_variant('Die Zwerge (ungekürzt)')
    assert 'abridged' in S.series_variant('Die Zwerge (gekürzt)')
    assert S.series_key('Die Zwerge (ungekürzt)') == S.series_key('Die Zwerge')
