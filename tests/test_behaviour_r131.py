"""F628: 'Ancient World' = 'Ancient'; 'Exploration & Discoveries' is no genre."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
import abs_series as S


def test_ancient_world_is_ancient_and_exploration_is_no_genre():
    assert S._GENRE_CANON.get(S.genre_key('Ancient World')) == 'Ancient'
    assert S._GENRE_CANON.get(S.genre_key('Exploration & Discoveries')) == '-'
