"""F3557 ('The Royal Ranger: The Red Fox Clan', 2026-12-31): the final check does not put a part of the own row's name back in front of the title because the other edition still has it."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F
from test_f924_main_fields import AU, EB, lib as _lib
from test_f3541_third_review import clean as _clean
from test_f3536_full_title import ask, src
lib, clean = _lib, _clean
RR, R = "Ranger's Apprentice: The Royal Ranger", "Ranger's Apprentice"


def _titles(lib): return [x for x in lib.out if x[1] == 'title']


def _audio(lib, k):
    """A run for this audiobook alone: the Audible step's own rule, then the final check."""
    lib.out.clear(); m = lib.md(k); raw = A.SOURCE_STATE[k]['aud']['title_raw']; new = A.own_part_prefix582(raw, m['series'], AU, k) or raw
    if new != m['title']: A.abs_update(k.split('_')[1], k, m['title'], {'title': new}, m, 'audible_meta')
    A.FINAL.run(A, E, lib.list(EB) + lib.list(AU), False, {}, only={k.split('_')[1]}); return _titles(lib)


def _ebook(lib, k, a):
    lib.out.clear(); m = lib.md(k); up = {f: v for f, v in E.ebook_updates(m, lib.md(a), a, {})[0].items() if f == 'title'}
    if up: A.abs_update(k.split('_')[1], k, m['title'], up, m, 'ebook_twin725')
    A.FINAL.run(A, E, lib.list(EB) + lib.list(AU), False, {}, only={k.split('_')[1]}); return _titles(lib)


@pytest.mark.parametrize('swung', [False, True])  # True: the check of package 350 had already put it back once
@pytest.mark.parametrize('title, no', [('The Red Fox Clan', 2), ('A New Beginning', 1)])
def test_one_book_at_a_time(lib, monkeypatch, title, no, swung):
    T = f'The Royal Ranger: {title}'; row = [(R, str(10 + no)), (RR, str(no))]; f = f'John Flanagan/{R}/{10 + no} - {title}'
    raw = {'title_raw': T, 'subtitle_raw': '', 'authors_raw': ['John Flanagan'], 'meta_raw': {'series': [{'name': RR, 'part': str(no)}]}}
    a = lib.add(AU, 'a', T, ['John Flanagan'], row, folder=f, asin='B0a', aud=raw); e = lib.add(EB, 'e', T, ['John Flanagan'], row, folder=f)
    monkeypatch.setattr(A, 'SERIES_BOOKS', {(AU, RR.lower()): [{'key': a, 'title': T, 'num': str(no)}] + [{'key': f'x{i}', 'title': t, 'num': str(i)} for i, t in ((3, 'Duel at Araluen'), (4, 'The Missing Prince'))]})
    for k in (a, e): A.HC_CACHE[k] = {'id': 7, 't': T}
    if swung: F.past(A, {'key': a, 'field': 'title', 'old': T, 'new': title, 'source': 'audible_meta'}); F.past(A, {'key': a, 'field': 'title', 'old': title, 'new': T, 'source': F.SOURCE})
    assert _audio(lib, a) == [(a, 'title', title)] and _audio(lib, a) == []
    assert _ebook(lib, e, a) == [(e, 'title', title)] and _ebook(lib, e, a) == [] and _audio(lib, a) == []
    assert lib.md(a)['title'] == lib.md(e)['title'] == title


def test_what_belongs_to_the_title_stays():
    M = 'Mistborn: Secret History'
    for r in ([('The Mistborn Saga', '3.5')], [('Mistborn: The Original Trilogy', '3.5')]): assert ask('Secret History', ser=r, out=[src('audible', M, r), src('hardcover', M)])[0].get('title') == M
    f = lambda hc: ask("Assassin's Apprentice", ser=[('The Farseer Trilogy', '1')], out=[src('audible', "The Farseer: Assassin's Apprentice", [('Farseer Trilogy', '1')]), src('hardcover', hc)], fuller=lambda: ["The Farseer: Assassin's Apprentice"])[0].get('title')
    assert f("Assassin's Apprentice") is None and f("The Farseer: Assassin's Apprentice")
    assert not F.own_front3557('Mountain Man', ['Mountain Man']) and F.own_front3557('Ciaphas Cain', ['Ciaphas Cain: Warhammer 40,000']) and not F.own_front3557('', ['A: B c'])
    up = {'title': 'Secret History'}; k = 'l_1'; F.NO[k, 'title'] = {'secret history'}
    try: assert F.refused2660(A, k, up, 'audible_meta', {'title': M, 'seriesName': 'The Mistborn Saga #3.5'}) == ['title'] and F.refused2660(A, k, up, 'audible_meta') == ['title']
    finally: F.NO.clear()
