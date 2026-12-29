"""F3352: an audience genre of an e-book or its drama only where Audible names it for the work. F3353: the books an older rule could not decide are asked first. No network."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, abs_series as S, ebook_meta as E, graphic_audio as G, spoken_check as SC, spoken_narrators as SN
from test_f1280_spoken_check import lab  # noqa: F401
from test_f957_spoken_narrators import lib  # noqa: F401

F, K, T = [['Science Fiction & Fantasy', 'Fantasy', 'Action & Adventure']], [["Children's Audiobooks", 'Science Fiction & Fantasy']], [['Teen & Young Adult', 'Science Fiction & Fantasy']]
KIDS, TEEN = S.genre_key("Children's Books"), S.genre_key('Young Adult')


def test_what_no_product_names():
    f = S.unnamed_all3352; assert {KIDS, TEEN} <= f([F]) and f([]) == f([[]]) == f(None) == set()
    assert KIDS not in f([F, K]) and TEEN in f([F, K]) and TEEN not in f([T]) and KIDS in f([T, []])


@pytest.mark.parametrize('genres, audio, au, want', [
    (["Children's Books", 'Fantasy'], False, [F], ['Fantasy']), (["Children's Books", 'Fantasy'], False, [K], ["Children's Books", 'Fantasy']), (["Children's Books", 'Fantasy'], False, [F, K], ["Children's Books", 'Fantasy']),
    (["Children's Audiobooks", 'Fantasy'], True, [F], ["Children's Audiobooks", 'Fantasy']), (["Children's Books", 'Fantasy'], False, [], ["Children's Books", 'Fantasy']), (["Children's Books"], False, [F], ["Children's Books"]), (['Fantasy', 'Young Adult'], False, [F], ['Fantasy'])])
def test_the_drama_asks_its_own_record(monkeypatch, genres, audio, au, want):
    monkeypatch.setattr(G, 'ladders', lambda A_, p, ga=False: p); assert G.own_audience3352(A, S, genres, {'audio': audio}, au) == want


def test_the_e_book_beside_it(monkeypatch):
    lad = lambda L: {'hit': {'aud': [{'category_ladders': [{'ladder': [{'name': n} for n in l_]} for l_ in L]}]}}; monkeypatch.setattr(E, 'A', A)
    for es, off in (([lad(F)], True), ([lad(K)], False), ([], False), ([lad([])], False), ([lad(F), lad(K)], False)):
        monkeypatch.setattr(E, 'drama_of3015', lambda i: es); assert (KIDS in E.drama_audience3352('i')) is off


def test_the_undecided_go_first(lab, monkeypatch):
    got = []; o = SC.judge; monkeypatch.setattr(SC, 'judge', lambda A_, e, x: (got.append(x['t']), o(A_, e, x))[1])
    ks = [lab.book(f'b{i}', t, 'Ann Moon', ['Simon Vance']) for i, t in enumerate(('First Tide', 'Second Tide', 'King Rat'))]
    for i, t in enumerate(('First Tide', 'Second Tide', 'King Rat')): lab.say(f'b{i}', f'{t}, by Ann Moon, read by Simon Vance. One.', '', ['Simon Vance'])
    monkeypatch.setattr(SC, 'load', lambda A_: {'seen': {ks[1]: ['3|x', 'same', 1], ks[2]: ['3|x', 'unsure', 1]}, 'stop': {}, 'later': {}}); lab.run(); assert got[0] == 'King Rat' and sorted(got) == ['First Tide', 'King Rat', 'Second Tide']
