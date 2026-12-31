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
    assert not F.own_front3557('Mountain Man', [('Mountain Man', '2')]) and F.own_front3557('Ciaphas Cain', [('Ciaphas Cain: Warhammer 40,000', '')]) and not F.own_front3557('', [('A: B c', '1')])
    up = {'title': 'Secret History'}; k = 'l_1'; F.NO[k, 'title'] = {'secret history'}
    try: assert F.refused2660(A, k, up, 'audible_meta', {'title': M, 'seriesName': 'The Mistborn Saga #3.5'}) == ['title'] and F.refused2660(A, k, up, 'audible_meta') == ['title']
    finally: F.NO.clear()


@pytest.mark.parametrize('rest', ['Origins', 'Tales', 'Epilogue', '2nd Prequel', 'Book 3', 'Eine Novelle', 'Die Trilogie', 'Stories', 'The Novels'])
def test_f3559_what_is_no_title_alone_gets_the_front_back(rest):
    T = f'Mountain Man: {rest}'; r = [('Whitewater: Mountain Man', '2')]; two = [src('audible', T, r), src('hardcover', T)]
    assert ask(rest, ser=r, out=two)[0].get('title') == T
    k = 'l_1'; F.NO[k, 'title'] = {rest.lower()}
    try: assert F.refused2660(A, k, {'title': rest}, 'audible_meta', {'title': T, 'seriesName': 'Whitewater: Mountain Man #2'}) == ['title']
    finally: F.NO.clear()


@pytest.mark.parametrize('row, no, long', [('The Mistborn Saga', '3.5', True), ('Mistborn Trilogy', '3.5', True), ('Cosmere: Mistborn Saga', '3.5', True), ('The Mistborn Saga', '3', False)])
def test_f3559_a_side_work_keeps_the_name_of_its_world(row, no, long):
    """Audible and the other edition have the long title, Hardcover the short one."""
    M, r = 'Mistborn: Secret History', [(row, no)]
    assert (ask('Secret History', ser=r, out=[src('audible', M, r), src('hardcover', 'Secret History')], fuller=lambda: [M])[0].get('title') == M) is long


def test_f3559_the_file_s_own_form_stays(monkeypatch):
    """'AstroNuts Mission Three: The Perfect Planet': F1320 cut it, F3262 gave it back in the same run."""
    T, row = 'AstroNuts Mission Three: The Perfect Planet', [('AstroNuts', '3')]; near = ['AstroNuts Mission Two: The Water Planet']; f = F.form3559
    assert f(T, row, 'Astronuts Mission Three: The Perfect Planet', near) and not f(T, row, 'The Perfect Planet', near) and not f(T, row, T, ['The Water Planet']) and not f(T, [('AstroNuts', '2')], T, near)
    assert not f('Foo Book 2: Bar', [('Foo', '2')], 'Foo Book 2: Bar', ['Foo Book 1: Baz'])  # a label is cut as before
    it = {'id': 'i', 'path': '/b/ebooks/J S/AstroNuts/03 - The Perfect Planet', 'media': {'metadata': {'title': T, 'authorName': 'J S'}}}; E.A = A; opened = []
    monkeypatch.setattr(A, 'TITLE_OWNERS', {}); monkeypatch.setattr(A, 'LIBRARY_IDS', []); monkeypatch.setattr(E, '_TITLES1320', {E.series_dir1323(it): {'i': T, 'j': near[0]}}); monkeypatch.setattr(E, 'file_opf871', lambda i: opened.append(1) or {'t': T})
    assert E.tail1320('l', it, T, row) == {} and opened
    monkeypatch.setattr(E, '_TITLES1320', {E.series_dir1323(it): {'i': T, 'j': 'The Water Planet'}}); opened.clear(); E.tail1320('l', it, T, row); assert not opened
