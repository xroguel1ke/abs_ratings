"""F3388 (review of F2447 before its first live run): an impossible year is no answer. The next source has its turn in the same run, all authors have to be known, two people of one name say nothing."""
import json, logging, os, re, sys, time
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A
import author_sources as S
import ebook_meta as E

GAARDER, EDITOR = 'Jostein Gaarder', 'New Translator'


@pytest.fixture(autouse=True)
def born(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(S, 'births2447', lambda: {'josteingaarder': 1952, 'newtranslator': 1960})


def test_every_author_must_be_known_and_too_young(monkeypatch):
    f = S.too_early2447
    assert f('1905', [GAARDER]) == 1952 and f('1905', [EDITOR, GAARDER]) == 1952 and f('1970', [EDITOR, GAARDER]) == 0 and f('1967', [GAARDER]) == 0 and f('1966', [GAARDER]) == 1952
    assert f('1870', [EDITOR, 'Jules Verne']) == 0 and f('1870', ['Jules Verne', EDITOR]) == 0 and f('1905', []) == 0 and f('1905', [None, GAARDER]) == 1952


def test_two_people_of_one_name_say_nothing(monkeypatch, tmp_path):
    monkeypatch.undo(); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); f = tmp_path / 'author_meta_cache.json'; P = {'Q1': {'lab': ['Andrew Low'], 'born': 1990}}
    def ask(w): f.write_text(json.dumps({'wdp': w, 'wdw': {'Q9': {'a': ['Q1']}}})); S._BORN2447['m'] = None; return S.births2447().get('andrewlow')
    assert ask(P) == 1990 and ask({**P, 'Q2': {'lab': ['Andrew Low'], 'born': 1901}}) is None and ask({**P, 'Q2': {'lab': ['Andrew Low']}}) is None and ask({**P, 'Q2': {'lab': ['Andrew Lowe'], 'born': 1901}}) == 1990
    S._BORN2447.update(m=None, d={})


def test_the_answers_without_the_impossible_ones():
    c = lambda y, q: {'q': q, 'l': True, 'y': [y]}; f = A.possible3388
    assert f({'wd': [c(1905, 'Q1'), c(1991, 'Q2')], 'ol': {'y': 1859}}, 1905, [GAARDER]) == ({'wd': [c(1991, 'Q2')], 'ol': {'y': None}}, None)
    e = {'wd': [c(1991, 'Q2')], 'ol': {'y': 1995}}; assert f(e, '1994', [GAARDER]) == (e, '1994') and f({}, None, [GAARDER]) == ({}, None) and f({'wd': [c(1905, 'Q1')]}, 1905, ['Nobody Known']) == ({'wd': [c(1905, 'Q1')]}, 1905)


@pytest.mark.parametrize('e, hy, want', [({'wd': [{'q': 'Q1', 'l': True, 'y': [1905]}, {'q': 'Q2', 'l': True, 'y': [1991]}]}, None, '1991'), ({'wd': [{'q': 'Q1', 'l': True, 'y': [1905]}], 'ol': {'y': 1991}}, 1991, '1991'), ({'wd': [{'q': 'Q1', 'l': True, 'y': [1905]}], 'ol': {'y': None}}, None, None)])
def test_the_next_source_in_the_same_run(monkeypatch, caplog, e, hy, want):
    """The book step: what was refused stood in the log as written and counted as done."""
    sent = []; monkeypatch.setattr(A.YS, 'ENABLED', True); monkeypatch.setattr(A.YS, 'lookup', lambda *a, **k: (dict(e), 0)); monkeypatch.setattr(A, 'eds840', lambda *a, **k: None); monkeypatch.setattr(A, 'origin_year851', lambda *a: None); monkeypatch.setattr(A, 'imprint_year1107', lambda *a: None)
    m = {'title': "Sophie's World", 'publishedYear': '', 'authors': [{'name': GAARDER}]}; up = lambda i, k, t, u, *a, **kw: sent.append(u) or True
    with caplog.at_level(logging.INFO): r = A.year690('x', 'l_x', "Sophie's World", m, [], ["Sophie's World"], [GAARDER], None, hy, True, update=up)
    assert (r, sent, m['publishedYear']) == ((True, [{'publishedYear': want}], want) if want else (False, [], '')) and '1905' not in caplog.text


def test_the_choice_for_an_ebook_goes_on(monkeypatch):
    """year_pick766: the audiobook's year is impossible, Hardcover's is taken."""
    monkeypatch.setattr(E, 'twin_year766', lambda em, path: ('1905', 'year_wikidata', 'x')); monkeypatch.setattr(A, 'origin_year851', lambda *a: None); monkeypatch.setattr(A, 'imprint_year1107', lambda *a: None); monkeypatch.setattr(A, 'imprint_open1230', lambda *a: False)
    monkeypatch.setattr(E, 'hc_year767', lambda hc, em: '1991'); monkeypatch.setattr(E, 'raised2326', lambda y, *a: y)
    em = {'title': "Sophie's World", 'publishedYear': '', 'authors': [{'name': GAARDER}]}; assert E.year_pick766('l_x', em, '/x', {'title': "Sophie's World"})[:2] == ('1991', 'year_hc767')
    assert E.year_pick766('l_x', {**em, 'authors': [{'name': 'Nobody Known'}]}, '/x', {'title': "Sophie's World"})[:2] == ('1905', 'year_wikidata')


def test_the_pass_over_the_library_names_the_authors(monkeypatch, tmp_path):
    """year_backfill690 handed over title and year alone: nobody could ask for the author."""
    got = []; monkeypatch.setattr(A.YS, 'ENABLED', True); monkeypatch.setattr(A.YS, 'LIBRARY_WRITES', True); monkeypatch.setattr(A, 'REPORT_DIR', str(tmp_path)); monkeypatch.setattr(A.YS, 'save', lambda: None); monkeypatch.setattr(A.YS, 'wd_backfill809', lambda: 0)
    f = lambda t, a: {'id': t, 'title': t, 'subtitle': None, 'year': '2001', 'tags': [], 'authors': a, 'added': 0, 'genres': [], 'language': 'English'}
    monkeypatch.setattr(A, 'LISTING690', {'l_1': f('One', [GAARDER]), 'l_2': f('Two', ['Jules Verne'])}); monkeypatch.setattr(A, 'DONE690', set()); monkeypatch.setattr(A, 'ONLY_ITEMS', []); monkeypatch.setattr(A, 'HC_CACHE', {})
    monkeypatch.setattr(A.YS, 'lookup', lambda *a, **k: ({'wd': [{'q': 'Q1', 'l': True, 'y': [1905]}]}, 0)); monkeypatch.setattr(A, 'eds840', lambda *a, **k: None); monkeypatch.setattr(A, 'year_later1573', lambda *a: '')
    A.year_backfill690(lambda i, k, t, u, m, s: got.append((k, u['publishedYear'], [a['name'] for a in m['authors']])) or True); assert got == [('l_2', '1905', ['Jules Verne'])]
