"""Round 49: F499 glued foreign comma-list genres are dropped next to real genres"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S


def test_french_words():
    assert S._FOREIGN_GENRE.search("Post-apocalyptique, Premier contact, Passage à l'âge adulte")
    assert S._FOREIGN_GENRE.search("Dystopie, Post-apocalyptique")
    assert not S._FOREIGN_GENRE.search("Post Apocalyptic") and not S._FOREIGN_GENRE.search("Science Fiction")


def test_source_rule():
    s = open(S.__file__, encoding='utf-8').read()
    assert "F499 (round 49, 'Unique')" in s
