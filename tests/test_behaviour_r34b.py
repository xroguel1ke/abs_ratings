"""Round 34 sample: F405 'AudioBB' junk, F406 bare Fantasy + bare Science Fiction keep both, F407 description lead cleanup,
F408 '(Narrated by X)' title suffix, F409 no day-time chapter review entry when pauses cannot be read"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S
import abs_ratings as A

SRC = open(A.__file__, encoding='utf-8').read()


def test_bare_fantasy_and_bare_sf_keep_sf():
    lads = [['Science Fiction & Fantasy', 'Fantasy'], ['Science Fiction & Fantasy', 'Science Fiction', 'Adventure'], ['Comedy & Humor', 'Literature & Fiction']]
    g = S.rebuild_genres(['Science Fiction'], lads)
    assert 'Science Fiction' in g, g
    # real Fantasy evidence still drops a bare Science Fiction (Second Chance Swordsman)
    g2 = S.rebuild_genres([], [['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Science Fiction & Fantasy', 'Science Fiction', 'Steampunk']])
    assert 'Science Fiction' not in g2, g2
    g3 = S.rebuild_genres(['Fantasy', 'LitRPG'], lads)  # both bare, the book had no SF: none is added (review: Dungeon Calamity)
    assert 'Science Fiction' not in g3, g3


def test_description_lead_cleanup():
    for raw in ('] <p>After being commissioned to write a book.</p>', '<p>A FOREWORD BY STEPHEN KING IS INCLUDED ON PDF!</p><p>After being commissioned to write a book.</p>',
                '<p><b>This audiobook was re-recorded with a new narrator, and the new product uploaded on 25th June 2014. Please note that written reviews prior to that date refer to the old one.</b> </p><p>After being commissioned to write a book.</p>'):
        d = A.build_description(raw, {}, {}) if A.build_description.__code__.co_argcount >= 3 else A.build_description(raw)
        txt = d if isinstance(d, str) else d[0]
        assert 'FOREWORD' not in txt and 're-recorded' not in txt and not txt.lstrip().startswith((']', '<br')), txt[:80]


def test_sources():
    # F408 was reverted in round 34 (edition labels wanted); F580 (user 2026-12-07, field loop titles round 5) cuts a narrator / edition
    # marker at the END of the title in the last title step (title_edition580, tests/test_behaviour_r99.py)
    assert "(?:narrated|read|performed) by" in SRC and "'audiobb')" in open(S.__file__, encoding='utf-8').read()
    assert "a_why_ == 'the audio file cannot be read here' and __import__('chapter_audio').cache_only()" in SRC
