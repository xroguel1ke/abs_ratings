"""F2813: a title our own spelling rule once wrote with a small 'the' goes back to the product's writing, once. The books are made up."""
import re
import pytest
import abs_ratings as A, abs_series as S, graphic_audio as G
from test_f1970_graphic_audio import item, prod, w  # noqa: F401

SHOP, OLD, NEW = "Ada Quill's The Hill of The Bones", "Ada Quill's the Hill of the Bones", "Ada Quill's The Hill of the Bones"


@pytest.fixture(autouse=True)
def rule(monkeypatch):
    """The spelling rule with F2749: 'The' stays behind an owner's name."""
    def f(t, known=None):
        x = str(t).split(); return ' '.join(a.lower() if a in ('The', 'Of', 'For') and 0 < i < len(x) - 1 and not x[i - 1].endswith((':', "'s")) else a for i, a in enumerate(x))
    monkeypatch.setattr(S, 'small_words795', f)


def finished(w, shop=SHOP, title=OLD, **k):
    """A drama of another house, finished before this repair."""
    w.prods = [prod('B01', shop, 300, ('Ada Quill',), narrators=('Bea Row',), pub='Audible Originals')]; w.prods[0]['subtitle'] = 'An Audible Original Drama'
    w.its['a'] = item('a', title, 300, ('Ada Quill',), path=f'Ada Quill/{shop} {{Full Cast}}', meta={'asin': 'B01', 'publisher': 'Audible Originals', 'subtitle': 'An Audible Original Drama'}, **k); w.run()
    p = G.os.path.join(A.SCRIPT_DIR, G.FILE); st = A.rw_json(p, track=False); e = next(iter(st['books'].values())); assert e['kind'] == 'other'
    w.m('a')['title'] = title; e.pop('spelt', None); e['w']['title'] = title.lower(); A.rw_json(p, st); w.wrote.clear(); return p


def test_the_capital_comes_back_once(w):
    p = finished(w); w.run(); assert w.wrote == [('a', {'title': NEW})]; w.wrote.clear(); w.run(); assert not w.wrote
    w.m('a')['title'] = OLD; w.run(); assert not w.wrote  # small again: not our rule, so it stays
    st = A.rw_json(p, track=False); next(iter(st['books'].values()))['t'] = 0; A.rw_json(p, st); w.run(); assert not w.wrote  # neither when the answers are old


def test_a_locked_title_stays(w): finished(w, tags=['lock_title']); w.run(); assert not w.wrote


def test_the_shops_capitals_are_no_reason(w): finished(w, 'Chew The Bullet', 'Chew the Bullet'); w.run(); assert not w.wrote


@pytest.mark.parametrize('cur, shop, want', [(OLD, SHOP, NEW), (OLD + ', Part 2 of 3', SHOP + ' (Part 2 of 3) (Dramatized Adaptation)', NEW + ', Part 2 of 3'), (NEW, SHOP, ''), (NEW, "Ada Quill's the Hill of the Bones", ''), ('Burn for Me', 'Burn For Me', ''),
    ("Hill of Ada's the Row", "Hill Of Ada's The Row", "Hill of Ada's The Row"), ("Ada quill's the hill of the bones", SHOP, ''), ('Another Hill', SHOP, ''), (None, SHOP, '')])
def test_which(cur, shop, want): assert G.respelt2813(S, cur, {'aud': [{'title': shop}]}) == want
