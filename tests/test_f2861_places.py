"""F2861: the e-book's own page and Audible's list name the place ('Stormbringer' #6). F2862: 'Osten Ard' counts all its parts, main row first (series_proofs.py, series_places.py)."""
import collections
import pytest
import abs_ratings as A, ebook_content as C, ebook_meta as E, series_proofs as SP
from test_f924_main_fields import AU, EB, lib  # noqa: F401
from test_f1610_series_proofs import clean, hc, run, says  # noqa: F401
OA, MS, LK = 'Osten Ard', 'Memory, Sorrow & Thorn', 'The Last King of Osten Ard'; TW = ['Tad Williams']


def digest(line): return C.pack({'titles': collections.Counter({'Stormbringer': 3}), 'start': [['Stormbringer', 'BY MICHAEL MOORCOCK'], [line, 'Michael Moorcock']], 'heads': [], 'isbn': set(), 'firsts': set(), 'caps': collections.Counter(), 'words': collections.Counter(), 'n': 72031, 'docs': 9})


def elric(lib, monkeypatch, line='Book Sixth of the Elric Saga', audible='6', others=((3, 'The Weird of the White Wolf'), (4, 'The Vanishing Tower'), (5, 'The Bane of the Black Sword')), hcq='4'):
    for q, t in others: lib.add(EB, f'o{q}', t, ['Michael Moorcock'], [('Elric Saga', str(q))])
    a = lib.add(AU, 'a', 'Stormbringer', ['Michael Moorcock'], [('Elric Saga', '2')]); e = lib.add(EB, 'e', 'Stormbringer', ['Michael Moorcock'], [('Elric Saga', '2')])
    if hcq: hc(e, ('Elric Saga', hcq))
    monkeypatch.setattr(A, '_members_file_cache', lambda: {'v2|x': {'members': [{'asin': 'B09K4QTJ9Q', 'num': audible, 'title': 'Stormbringer', 'language': 'English', 'author': 'Michael Moorcock'}]}} if audible else {})
    real, kept = A.rw_json, {'dg': digest(line)}; monkeypatch.setattr(A, 'rw_json', lambda p, *x, **k: {'books': {e: kept}} if str(p).endswith('ebook_content.json') else real(p, *x, **k)); return a, e, kept


def test_f2861_the_page_and_audible_agree(lib, monkeypatch):
    a, e, kept = elric(lib, monkeypatch); assert run(lib) == {(e, 'series'): [('Elric Saga', '6')]} and not run(lib)  # the audiobook keeps its #2
    assert A.abs_update('e', e, 'Stormbringer', {'series': [{'name': 'Elric Saga', 'sequence': '2'}]}, lib.md(e), 'ebook_twin725') and lib.md(e)['series'][0]['sequence'] == '6'  # the other edition's number does not come back
    kept.pop('dg'); assert not run(lib) and e in SP.STATE  # the pages are kept for some weeks only


@pytest.mark.parametrize('case', [{'line': 'A novel of the Elric Saga'}, {'line': 'Book Fifth of the Elric Saga'}, {'audible': None}, {'audible': '7'}, {'others': ((4, 'The Vanishing Tower'), (6, 'The Bane of the Black Sword'))}, {'others': ((3, 'The Weird of the White Wolf'),)}])
def test_f2861_no_proof(lib, monkeypatch, case): elric(lib, monkeypatch, **case); assert not run(lib)  # last: nobody here stands on Hardcover's 4, so it may be right


def test_f2861_your_own_number(lib, monkeypatch):
    a, e, _ = elric(lib, monkeypatch); monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': 'manual'}); assert not run(lib)


def osten(lib, l_):
    x = [('d', 'The Dragonbone Chair', [(MS, '1')]), ('g', 'To Green Angel Tower', [(MS, '3')]), ('h', 'The Heart of What Was Lost', [(OA, '0.5'), (LK, '0.5')]), ('w', 'The Witchwood Crown', [(LK, '1'), (OA, '1')]), ('n', "The Navigator's Children", [(OA, '4'), (LK, '4')]),
         ('b', 'Brothers of the Wind', [(OA, '2.5')]), ('s', 'The Splintered Sun', [(OA, None)])]
    for i, t, s in x: lib.add(l_, l_[0] + i, t, TW, s)


@pytest.mark.parametrize('l_', [AU, EB])
def test_f2862_the_main_row_counts_all(lib, l_):
    osten(lib, l_); hc(f'{l_}_{l_[0]}b', (LK, '0.75')); got = {k.split('_')[1][1:]: v for (k, f), v in run(lib).items()}
    assert got == {'d': [(OA, '1'), (MS, '1')], 'g': [(OA, '3'), (MS, '3')], 'h': [(OA, '3.5'), (LK, '0.5')], 'w': [(OA, '4'), (LK, '1')], 'n': [(OA, '7'), (LK, '4')], 'b': [(OA, None)]} and not run(lib)


def test_f2862_others_stay(lib):
    x = lib.add(AU, 'x', 'Der Engelsturm', TW, [(OA, '4')]); lib.md(x)['language'] = 'German'; lib.add(AU, 'y', 'Shadowmarch', TW, [('Shadowmarch', '1')]); lib.add(AU, 'z', 'A Guide', ['Somebody Else'], [(OA, '1')]); assert not run(lib)


@pytest.mark.parametrize('src,moves', [('manual:series-fix', True), ('manual:fl10-r2-20261208', True), ('manual', False), ('manual_user_x', False), ('review', False)])
def test_f2862_whose_value(lib, monkeypatch, src, moves):
    k = lib.add(AU, 'h', 'The Heart of What Was Lost', TW, [(OA, '0.5'), (LK, '0.5')]); monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': src}); assert bool(run(lib)) == moves
    if not moves: assert SP.guard(A, k, {'series': [{'name': OA, 'sequence': '0.5'}, {'name': LK, 'sequence': '0.5'}]}, lib.md(k), 'audible_meta')['series'][0]['sequence'] == '0.5'


def test_f2862_the_first_write_of_a_new_volume(lib, monkeypatch):
    monkeypatch.setattr(A, 'LIBRARY_IDS', [AU]); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', [EB]); k = lib.add(AU, 'q', 'A New Volume', TW); w = lambda *s, src='audible_meta': (A.abs_update(k.split('_')[1], k, 'x', {'series': [{'name': n, 'sequence': q} for n, q in s]}, lib.md(k), src), [(s['name'], s['sequence']) for s in lib.md(k)['series']])[1]
    assert w((LK, '5'), (OA, '5')) == [(OA, '8'), (LK, '5')] and not run(lib)
    s = lib.add(EB, 's', 'The Splintered Sun', TW, [(OA, None)]); lib.out.clear(); A.abs_update('s', s, 'x', {'series': [{'name': OA, 'sequence': '1'}]}, lib.md(s), 'folder_number'); assert not lib.out  # '01 - The Splintered Sun'
    assert SP.guard(A, 'ga_1', {'series': [{'name': MS, 'sequence': '1.1'}]}, {'authors': [{'name': TW[0]}]}, 'graphic')['series'] == [{'name': MS, 'sequence': '1.1'}]  # the Graphic Audio library


@pytest.mark.parametrize('state', [False, True])
@pytest.mark.parametrize('write', [[(OA, '4')], [(OA + ' Saga', '4')], [(LK, None)], [(OA, None)], [(OA, '1')], [(OA, '4'), (LK, None)]])
def test_f2862_a_list_without_the_part_keeps_the_place(lib, monkeypatch, state, write):  # review
    monkeypatch.setattr(A, 'LIBRARY_IDS', [AU]); k = lib.add(AU, 'w', 'The Witchwood Crown', TW, [(OA, '1'), (LK, '1')] if state else [(OA, '4'), (LK, '1')]); run(lib); assert (k in SP.STATE) == state
    lib.out.clear(); A.abs_update('w', k, 'x', {'series': [{'name': n, 'sequence': q} for n, q in write]}, lib.md(k), 'audible_meta'); assert not lib.out and [(s['name'], s['sequence']) for s in lib.md(k)['series']] == [(OA, '4'), (LK, '1')]


def test_f2862_language_author_and_the_last_volume(lib, monkeypatch):
    monkeypatch.setattr(A, 'LIBRARY_IDS', [AU]); g = lambda old, *s: [(x['name'], x['sequence']) for x in SP.guard(A, f'{AU}_n', {'series': [{'name': n, 'sequence': q} for n, q in s]}, old, 'audible_meta')['series']]
    assert g({'authors': [{'name': TW[0]}]}, (OA, '1')) == [(OA, '1')]  # no language: it may be the German book
    s = {'series': [{'name': OA, 'sequence': '1'}]}; assert SP.guard(A, None, s, {'authors': [{'name': TW[0]}], 'language': 'English'}, 'x') is s  # a write without a key
    assert g({'authorName': TW[0], 'language': 'English'}, (LK, '5')) == [(OA, '8'), (LK, '5')]
    assert g({'authorName': TW[0], 'language': 'English'}, (MS, '4')) == [(OA, None), (MS, '4')]  # half of the third book, not The Witchwood Crown's place
    lib.add(AU, 'p', 'To Green Angel Tower: Storm', TW, [(MS, '4')]); assert run(lib) == {(f'{AU}_p', 'series'): [(OA, None), (MS, '4')]} and not run(lib)


def test_f2863_the_row_is_renamed(lib, monkeypatch):  # 'Elric Saga' -> 'The Elric Saga' (F2800): what was settled stays settled
    a, e, _ = elric(lib, monkeypatch); run(lib); assert SP.STATE[e]['now'] == [['Elric Saga', '6']]
    for i in lib.its.values():
        for s in i['media']['metadata']['series']: s['name'] = 'The Elric Saga'
        lib.sync(i['id'])
    for q in ('2', None):
        for n in ('The Elric Saga', 'Elric Saga'): lib.out.clear(); A.abs_update('e', e, 'Stormbringer', {'series': [{'name': n, 'sequence': q}]}, lib.md(e), 'ebook_twin725'); assert not lib.out, (n, q)
    assert not run(lib) and SP.STATE[e]['now'] == [['The Elric Saga', '6']] and SP.STATE[e]['was'] == [['The Elric Saga', '2']] and not run(lib)


def test_f2863_only_the_article():
    e = {'t': 'x', 'was': [['Culture', '1']], 'now': [['Culture', '2'], ['Sub', '1']], 'sub': ['Sub'], 'ren': {'Kultur': 'Culture'}}; f = lambda *n: SP.current(e, n)
    assert f('Culture', 'Sub') is e and f('Culture', 'The Culture') is e and f('Other') is e and f() is e
    assert f('The Culture', 'The Sub') == {'t': 'x', 'was': [['The Culture', '1']], 'now': [['The Culture', '2'], ['The Sub', '1']], 'sub': ['The Sub'], 'ren': {'Kultur': 'The Culture'}}
