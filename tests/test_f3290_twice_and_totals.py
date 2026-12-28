"""F3290 / F3291: 'Full Cast Full Cast'; genres that came from the counts of Hardcover's whole site."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, abs_series as S, ebook_meta as E


def test_a_full_cast_said_twice():
    f = S.narr_role650
    assert f('Full Cast Full Cast') == f('full cast, Full-Cast') == 'Full Cast' and f('Full Cast') == 'Full Cast'
    assert f('Asato Asato') == 'Asato Asato' and f('Ann Reed Ann Reed') == 'Ann Reed Ann Reed' and f('Full Cast Family') == 'Full Cast Family'


def test_what_nobody_names_goes_only_after_an_answer(monkeypatch):
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(E, 'ebook_genres752', lambda gs, fallback=(): list(gs)); hid = min(E.TOTALS3291); g = ['Fantasy', 'Science Fiction']
    def f(c, own=True): monkeypatch.setattr(A, 'HC_CACHE', A.HcCache3281({'k': c})); return E.unnamed3291('k', g, own)
    v = [['Fantasy', 2], ['Magic', 1]]
    assert f({'id': hid, 'gva': v}) == ['Fantasy'] and f({'id': hid, 'gva': v}, False) == g and f({'id': 1, 'gva': v}) == g
    assert f({'id': hid}) == f({'id': hid, 'gva': []}) == f({'id': hid, 'gva': [['Fantasy', 67744]]}) == g and f({'id': hid, 'gva': [['Horror', 3]]}) == g and f({'id': hid, 'gva': [*v, ['Science Fiction', 1]]}) == g
