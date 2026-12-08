"""F627: Audible's topic leaf 'Mice, Hamsters, Guinea Pigs & Squirrels' is the theme tag 'Animals', not a genre."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
import abs_series as S


def test_animal_topic_is_a_theme_not_a_genre():
    k = S.genre_key('Mice, Hamsters, Guinea Pigs & Squirrels')
    assert S._THEME_KEYS.get(k) == 'Animals'
