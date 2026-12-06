"""Round 46: F492 lock_subtitle/lock_title win before the embed subtitle clear; F493 undo settles 'file_tags' entries"""
import os
D = os.path.join(os.path.dirname(__file__), '..')
def test_sources():
    a = open(os.path.join(D, 'abs_ratings.py'), encoding='utf-8').read()
    i = a.index("# F492 (round 46): the lock wins BEFORE the embed decision"); j = a.index("and embed_clears_subtitle(")
    assert i < j
    assert "not ({'lock_subtitle', 'lock_title'} & set(_xl(item_tags(item))))" in a
    u = open(os.path.join(D, 'abs_undo.py'), encoding='utf-8').read()
    assert "metadata folder)\"); mark_done(e); continue" in u
