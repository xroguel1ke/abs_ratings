"""F553 (round 89): 'Deutsch' / 'en-US' are known language spellings in the series task"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S
def test_names():
    assert S.LANG_NAMES['deutsch'] == 'German' and S.LANG_NAMES['en-us'] == 'English'


def test_edition_re_round90():
    import missing_series as M
    assert M.EDITION_RE.search('Homefront: Audio Drama Special') and M.EDITION_RE.search('X (gekürzt)')
    assert not M.EDITION_RE.search('X (ungekürzt)')
