"""F3521, F3522 (review of F3500): a set has no place of its own, a distance fills only real gaps, two books never get one number."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
from test_f2410_series_places import P, T, SHELF, plan, row, terra
SH = 'Shadow of Terra'
new = lambda t, q, sub='', **x: terra(t, q, **{'aud': [(T, q)], 'sub': sub, 'raw': t, **x})
def got(*rows, shelf=SHELF): return {k[2:]: v['ser'][1:] for k, v in plan([*shelf, *rows])[0].items()}


@pytest.mark.parametrize('r', [
    new('Shadow of Terra', '10', raw='Shadow of Terra: The Complete Trilogy'), new('Shadow of Terra: The Complete Trilogy', '10'), new('Shadow of Terra', '10', 'The Complete Trilogy'), new('Shadow of Terra', '10'),
    new('Terra Omnibus', '10', 'Shadow of Terra, Books 1-3', aud=[(T, '10'), (SH, '1-3')]), new('Terra Collected', '10', 'Shadow of Terra: The Trilogy'), new('Terra Box Set', '10', aud=[(T, '10'), (SH, '')])], ids=lambda r: r['a']['said'][:40])
def test_a_set_gets_no_place(r): assert got(r) == {}


def test_the_distance_without_a_number_of_a_source():
    r = lambda t, q: new(t, q, aud=[(T, q), (SH, '')])
    assert got(r('Shadows of the Fall', '8')) == {'Shadows of the Fall': [(SH, '2')]}   # the gap between 1 and 3
    assert got(r('The Next One', '10')) == {}                                               # the next place: nobody counts it
    assert got(r('Far Away', '11')) == {}
    later = [terra('Shield of Terra', '5'), terra('Shadows of the Fall', '8', '2'), terra('Eyes of Tomorrow', '9', '3')]
    assert got(r('Relics of Eternity', '7'), shelf=later) == {}                          # in front of the first: a source has to say it
    assert got(new('Relics of Eternity', '7', 'Shadow of Terra, Book 1'), shelf=later) == {'Relics of Eternity': [(SH, '1')]}


def test_two_books_for_one_number():
    one = [terra('Shield of Terra', '5'), terra('Relics of Eternity', '7', '1')]; a, b = new('A New One', '8', 'Shadow of Terra, Book 2'), new('B New One', '9', 'Shadow of Terra, Book 2')
    out, lines = plan([*one, a, b]); assert out == {} and any("'A New One' and 'B New One'" in x and '#2' in x for x in lines)
    assert got(a, shelf=one) == {'A New One': [(SH, '2')]}
    has = {**a, 'now': [(T, '8'), (SH, '2')]}; assert got(has, b, shelf=one) == {'A New One': [(SH, '2')]}   # who has it keeps it
    two = lambda t, q, p: terra(t, q, aud=[(T, q), (SH, p)], hc=[(T, q), (SH, p)])
    assert got(two('Two', '8', '2'), two('Three', '9', '3'), new('Extra', '10', 'Shadow of Terra, Book 3'), shelf=one) == {'Two': [(SH, '2')], 'Three': [(SH, '3')]}   # both sources stand above one
    assert got(two('Two', '8', '2'), two('Also Two', '9', '2'), two('Three', '10', '3'), shelf=one) == {'Three': [(SH, '3')]}
