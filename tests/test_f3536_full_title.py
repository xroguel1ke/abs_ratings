"""F3536, F3537 (2026-12-31): words of a title that were cut off come back when a second source or the other edition has them."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_f2690_control_set12 import ask, src


def test_f3536_the_words_in_front_belong_to_it():
    M = 'Mistborn: Secret History'; row = [('The Mistborn Saga', '3.5')]; two = [src('audible', M, row), src('hardcover', M)]
    f = lambda t='Secret History', out=two, ser=row, **kw: ask(t, ser=ser, out=out, **kw)[0].get('title')
    assert f() == M and f(out=two[1:], fuller=lambda: [M]) == M and f(M) is None
    assert f(out=two[1:]) is None and f(out=two[1:] + [src('audible', 'Secret History')]) is None  # one witness
    assert f(fronts=lambda h: 1) is None and f(brand=lambda n: n == 'Mistborn') is None and f(ser=[('Mistborn', '3.5')], out=[src('audible', M), src('hardcover', M)]) is None  # a label
    v = 'Vainqueur the Dragon II: The Year of the Rogues'; assert ask('The Year of the Rogues', ser=[('Vainqueur the Dragon', '2')], out=[src('audible', v), src('hardcover', v)])[0].get('title') is None


def test_f3537_the_edition_tells_two_volumes_apart():
    H = 'Heroes of Last Resort'; row = [('The Other Guys', '3')]; f = lambda t=H, x=f'{H}: 3rd Edition', at={'1'}: ask(t, ser=row, out=[src('audible', x, row)], places=lambda n, y: at)[0].get('title')
    assert f() == f'{H}: 3rd Edition' and f(f'{H}: 3rd Edition') is None
    assert f(at={'3'}) is None and f(at=set()) is None and f(x=H) is None and f(x=f'{H} (Unabridged)') is None and f(x=f'{H}: The Third Edition of Doom') is None
