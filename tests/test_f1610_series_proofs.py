"""F1610-F1616: series, numbers and anthology authors that every source repeats and the library proves wrong (series_proofs.py)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A
import ebook_meta as E
import series_proofs as SP
from test_f924_main_fields import AU, EB, lib as _lib

lib = _lib


@pytest.fixture(autouse=True)
def clean(monkeypatch): monkeypatch.setattr(A, '_LIB_NF756', {'_loaded': True, AU: False, EB: False}); SP.STATE.clear(); yield; SP.STATE.clear()


def says(*ser): return {'meta_raw': {'series': [{'name': n, 'part': q} for n, q in ser]}}  # Audible's stored record


def run(lib, only=None):
    lib.out.clear(); SP.run(A, E, lib.list(EB), lib.list(AU), False, {}, only=only)
    return {(k, f): v for k, f, v in lib.out}


def hc(k, *ser):  # Hardcover's stored answer
    r = A.RESULTS.setdefault(k, {'status': None, 'compare': {}}); r['compare']['Reihe'] = ['', '', '; '.join(f'{n} #{q}' if q else n for n, q in ser)]


def maze(lib, second=True):
    for q, t in enumerate(('The Maze Runner', 'The Scorch Trials', 'The Death Cure', 'The Kill Order', 'The Fever Code'), 1): lib.add(AU, f'm{q}', t, ['James Dashner'], [('The Maze Runner', str(q))])
    if second:
        for q, t in ((2, 'The Godhead Complex'), (3, 'The Infinite Glade')): lib.add(AU, f'c{q}', t, ['James Dashner'], [('The Maze Cutter', str(q))], asin=f'B0C{q}', aud=says(('The Maze Cutter', str(q))))
    a = lib.add(AU, 'c1', 'The Maze Cutter', ['James Dashner'], [('The Maze Cutter', '1'), ('The Maze Runner', '6')]); e = lib.add(EB, 'e1', 'The Maze Cutter', ['James Dashner'], [('The Maze Cutter', '1'), ('The Maze Runner', '6')])
    hc(a, ('The Maze Cutter', '1')); return a, e


def test_f1610_the_first_volume_of_a_series_is_not_the_last_of_the_older_one(lib):
    a, e = maze(lib); own = [('The Maze Cutter', '1')]
    assert run(lib) == {(a, 'series'): own, (e, 'series'): own}  # Hardcover's answer of one edition holds for both
    assert not run(lib) and set(SP.STATE) == {a, e}  # the proof stands without the old value in the listing
    up = {'series': [{'name': 'The Maze Cutter', 'sequence': '1'}, {'name': 'The Maze Runner', 'sequence': '6'}]}
    A.abs_update('c1', a, 'The Maze Cutter', up, lib.md(a), 'audible_meta'); assert [s['name'] for s in lib.md(a)['series']] == ['The Maze Cutter']
    A.abs_update('c1', a, 'The Maze Cutter', up, lib.md(a), 'manual:web'); assert len(lib.md(a)['series']) == 2  # your own value counts


def test_f1610_no_proof(lib):
    a, e = maze(lib, second=False); assert not run(lib)  # 'Iron and Magic': the first volume alone
    a, e = maze(lib); hc(a, ('The Maze Cutter', '1'), ('The Maze Runner', '6')); assert not run(lib)  # Hardcover counts it there, too
    hc(a, ('The Maze Cutter', '1')); lib.its['c2']['media']['metadata']['series'].append({'name': 'The Maze Runner', 'sequence': '7'}); lib.sync('c2'); assert not run(lib)  # a real sub-series
    lib.its['c2']['media']['metadata']['series'].pop(); lib.sync('c2'); lib.its['c1']['media']['tags'] = ['lock_series']; assert set(run(lib)) == {(e, 'series')}


@pytest.mark.parametrize('case', ['one sibling', 'audible counts a sibling there', 'no answer for a sibling', 'the older one has sub-series', 'not the next number', 'an order', 'part of the name'])
def test_f1610_a_sub_series_beside_its_main_series_stays(lib, case):  # Discworld, Elderlings, Shannara, Riftwar, Drizzt: how a small library may hold them
    a, e = maze(lib)
    if case == 'one sibling': lib.its.pop('c3')
    if case == 'audible counts a sibling there': A.SOURCE_STATE[f'{AU}_c3']['aud'].update(says(('The Maze Cutter', '3'), ('The Maze Runner', '8')))
    if case == 'no answer for a sibling': A.SOURCE_STATE[f'{AU}_c3']['aud'].pop('meta_raw')
    if case == 'the older one has sub-series': lib.md(f'{AU}_m2')['series'].append({'name': 'The Trials', 'sequence': '1'}); lib.sync('m2')
    if case == 'not the next number': [lib.md(k)['series'][1].update(sequence='9') or lib.sync(k.split('_')[1]) for k in (a, e)]
    names = {'an order': ('The Maze Runner', 'The Maze Runner (Chronological Order)'), 'part of the name': ('The Maze Cutter', 'Heirs of The Maze Runner')}
    for old, new in [names[case]] if case in names else []:
        for i, it in lib.its.items(): [x.update(name=new) for x in it['media']['metadata']['series'] if x['name'] == old]; lib.sync(i)
        for i in ('c2', 'c3'): [x.update(name=new) for x in A.SOURCE_STATE[f'{AU}_{i}']['aud']['meta_raw']['series'] if x['name'] == old]
        hc(a, (new if case == 'part of the name' else 'The Maze Cutter', '1'))
    assert not run(lib)


@pytest.mark.parametrize('said', ['The Infinite Glade', 'Another Book'])
def test_f1610_a_new_sibling_without_ratings(lib, said):  # 'The Antiquarian's Object of Desire'
    maze(lib); A.RESULTS[f'{AU}_c3']['status'] = 'no_ratings_yet'; A.SOURCE_STATE[f'{AU}_c3']['aud']['title_raw'] = said; assert bool(run(lib)) == (said == 'The Infinite Glade')


def test_a_missing_answer_takes_no_proof_away(lib):
    a, e = maze(lib); run(lib); kept = dict(SP.STATE); r = A.RESULTS.pop(a); assert not run(lib) and SP.STATE == kept  # Hardcover is out
    A.RESULTS[a] = r; x = A.SOURCE_STATE.pop(f'{AU}_c3'); assert not run(lib) and SP.STATE == kept  # Audible is out
    A.SOURCE_STATE[f'{AU}_c3'] = x; x['aud'].update(says(('The Maze Cutter', '3'), ('The Maze Runner', '8'))); run(lib); assert not SP.STATE  # it says otherwise


def test_f1610_an_undone_value_stays(lib):
    a, e = maze(lib); A._UNDONE_VAL[(a, 'series')] = {A.listing_value('series', [{'name': 'The Maze Cutter', 'sequence': '1'}])}
    assert set(run(lib)) == {(e, 'series')} and a not in SP.STATE and not run(lib)


def test_f1610_the_entry_goes_with_its_proof(lib):
    a, e = maze(lib); run(lib); hc(a, ('The Maze Cutter', '1'), ('The Maze Runner', '6')); run(lib); assert not SP.STATE


def test_f1611_the_publishers_line(lib, monkeypatch):
    monkeypatch.setattr(A, '_LIB_NF756', {'_loaded': True, AU: True, EB: True})
    au = {'authors_raw': ['Robert K. Massie'], 'title_raw': 'Peter the Great', 'meta_raw': {'series': [{'name': 'The Romanovs', 'part': '1'}, {'name': 'Great Lives', 'part': 'Great Lives: The Romanovs'}]}}
    a = lib.add(AU, 'p', 'Peter the Great', ['Robert K. Massie'], [('The Romanovs', '1'), ('Great Lives', '')], asin='B0P', aud=au); e = lib.add(EB, 'n', 'Nicholas and Alexandra', ['Robert K. Massie'], [('Great Lives', ''), ('The Romanovs', '3')])
    s = lib.add(AU, 's', 'Thrawn', ['Timothy Zahn'], [('Star Wars: Thrawn', '1'), ('Star Wars', '')], asin='B0S', aud={'meta_raw': {'series': [{'name': 'Star Wars', 'part': 'Star Wars: Star Wars: Thrawn'}]}})
    assert run(lib) == {(a, 'series'): [('The Romanovs', '1')], (e, 'series'): [('The Romanovs', '3')]}  # an umbrella of the library stays
    assert s not in SP.STATE and not run(lib)


def test_f1611_a_world_is_no_publishers_line(lib):  # fiction: 'Forgotten Realms: The Legend of Drizzt'
    for q in (1, 2): lib.add(AU, f'd{q}', f'Drizzt {q}', ['R.A. Salvatore'], [('The Legend of Drizzt', str(q)), ('Forgotten Realms', '')], asin=f'B0D{q}', aud=says(('The Legend of Drizzt', str(q)), ('Forgotten Realms', 'Forgotten Realms: The Legend of Drizzt')))
    assert not run(lib)


@pytest.mark.parametrize('named', [False, True])
def test_f1612_a_sellers_name_only_hardcover_knows(lib, named):
    C = 'The Kite Runner Collection'; ks = [lib.add(AU, f'k{q}', t, ['Khaled Hosseini'], [(C, str(q))], asin=f'B0K{q}', aud={'meta_raw': {'series': [{'name': C, 'part': str(q)}] if named and q == 2 else []}}) for q, t in enumerate(('The Kite Runner', 'A Thousand Splendid Suns'), 1)]
    assert run(lib) == ({} if named else {(k, 'series'): [] for k in ks})


@pytest.mark.parametrize('case', ['a sequel', 'a volume nobody confirms', 'no answer'])
def test_f1612_the_books_belong_together_or_nobody_knows(lib, case):
    C = 'Ember Collection'
    for q, t in enumerate(('Ember', 'Ash', 'Smoke'), 1): lib.add(AU, f'k{q}', t, ['A Writer'], [(C, str(q))], asin=f'B0K{q}', aud=says(), description='The gripping sequel to Ember' if case == 'a sequel' and q == 2 else '')
    if case == 'a volume nobody confirms': A.RESULTS[f'{AU}_k3']['status'] = 'other_edition'
    if case == 'no answer': [A.SOURCE_STATE[f'{AU}_k{q}']['aud'].update(meta_raw={'language': 'English'}) for q in (1, 2, 3)]
    assert not run(lib)


def test_f1613_the_whole_series_in_one_book(lib):
    T = 'The Lord of the Rings'; o = lib.add(EB, 'o', T, ['J.R.R. Tolkien'], [(T, '')]); hc(o, (T, '1-3'))
    for q, t in ((1, 'The Fellowship of the Ring'), (2, 'The Two Towers')): lib.add(EB, f'v{q}', t, ['J.R.R. Tolkien'], [(T, str(q))])
    assert not run(lib)  # the third is not held
    lib.add(EB, 'v3', 'The Return of the King', ['J.R.R. Tolkien'], [(T, '3')]); assert run(lib) == {(o, 'series'): [(T, '1-3')]}
    assert not SP.guard(A, o, {'series': [{'name': T, 'sequence': '1'}]}, lib.md(o), 'ebook_fields733')  # the folder '01 - The Lord of the Rings'


def test_f1613_the_first_volume_is_called_like_the_series(lib):
    T = 'Dune'; o = lib.add(EB, 'o', T, ['Frank Herbert Estate'], [(T, '')]); hc(o, (T, '1-2'))
    for q, t in ((1, T), (2, 'Dune Messiah')): lib.add(AU, f'v{q}', t, ['Frank Herbert'], [(T, str(q))])
    assert not run(lib)


def test_f1614_audibles_range_of_a_book_of_novellas(lib):
    T = 'Throne of Glass'; r = lambda t, s, p: {'title_raw': t, 'subtitle_raw': s, 'meta_raw': {'series': [{'name': T, 'part': p}]}}
    a = lib.add(AU, 'a', "The Assassin's Blade", ['Sarah J. Maas'], [(T, '0.1')], asin='B0A', aud=r("The Assassin's Blade", 'The Throne of Glass Novellas', '0.1 - 0.5')); e = lib.add(EB, 'b', "The Assassin's Blade", ['Sarah J. Maas'], [(T, '0.1')])
    g = lib.add(AU, 'g', 'To Green Angel Tower', ['Tad Williams'], [(T, '3')], asin='B0G', aud=r('To Green Angel Tower', '', '3 - 4'))  # one novel that Audible alone splits
    assert run(lib) == {(a, 'series'): [(T, '0.1-0.5')], (e, 'series'): [(T, '0.1-0.5')]} and g not in SP.STATE and not run(lib)


def test_f1614_one_volume_of_the_novels(lib):
    T = 'Memory, Sorrow & Thorn'; lib.add(AU, 'g', 'To Green Angel Tower', ['Tad Williams'], [(T, '3')], asin='B0G', aud={'title_raw': 'To Green Angel Tower', 'subtitle_raw': 'The Osten Ard Novels, Book Three', **says((T, '3 - 4'))}); assert run(lib) == {(f'{AU}_g', 'series'): [('Osten Ard', '3'), (T, '3')]} and not run(lib)  # F2862: the main row in front, the number stays


def test_f1614_the_folder_step_keeps_a_range():
    it = {'path': "/data/media/books/ebooks/Sarah J. Maas/Throne of Glass/00.1 - The Assassin's Blade"}; ref = ('Sarah J. Maas', "The Assassin's Blade"); p = lambda q: E.polish736(ref[1], '2014', [('Throne of Glass', q)], it, ref)[0].get('series')
    assert p('0.1-0.5') is None and p('0.5') == [('Throne of Glass', '0.1')] and p('0.2-0.5') == [('Throne of Glass', '0.1')]
    assert SP.range_from('1 – 3', '1') and not SP.range_from('1', '1') and not SP.range_from('1-3', None)


def test_f1615_the_subtitle_names_another_hero(lib):
    P = 'Hercule Poirot'
    for q in (1, 2): lib.add(AU, f'p{q}', f'Case {q}', ['Agatha Christie'], [(P, str(q))], description='Hercule Poirot investigates')
    a = lib.add(AU, 'h', 'The Harlequin Tea Set', ['Agatha Christie'], [(P, '46')], asin='B0H', subtitle='A Harley Quin Short Story', aud={'meta_raw': {'series': []}}, description='Satterthwaite meets his friend Harley Quin')
    d = lib.add(AU, 'd', 'Dream', ['Frank Herbert'], [('Dune Chronicles', '9')], asin='B0D', subtitle='A Paul Atreides Short Story', aud={'meta_raw': {'series': []}})
    assert run(lib) == {(a, 'series'): []} and d not in SP.STATE and not run(lib)
    SP.STATE.clear(); lib.md(a)['series'] = [{'name': P, 'sequence': '46'}]; lib.md(a)['description'] += ' and Hercule Poirot'; lib.sync('h'); assert not run(lib)  # both of them in it


@pytest.mark.parametrize('series, sub, others, text', [
    ('Roderick Alleyn', 'An Inspector Alleyn Mystery', 'Roderick Alleyn investigates', 'Inspector Alleyn at the theatre'),  # the same man
    ('Midsomer Murders', 'An Inspector Barnaby Mystery', 'Inspector Barnaby, known from Midsomer Murders', 'Inspector Barnaby is puzzled'),  # the series is called after the place
    ('Agatha Raisin', 'A cozy murder mystery', 'Agatha Raisin is back', 'A death in the village')])  # no hero
def test_f1615_the_same_hero_or_none(lib, series, sub, others, text):
    for q in (1, 2, 3): lib.add(AU, f'p{q}', f'Case {q}', ['A Writer'], [(series, str(q))], description=others)
    lib.add(AU, 'h', 'Last Case', ['A Writer'], [(series, '4')], asin='B0H', subtitle=sub, aud=says(), description=text); assert not run(lib)


@pytest.mark.parametrize('case', ['beside the editor', 'the text speaks of editors', 'edits elsewhere', 'not in the text'])
def test_f1616_the_second_editor_stays(lib, case):  # Audible labels one of two editors only
    raw = ['Ellen Datlow - editor', *(['Terri Windling', 'Neil Gaiman'] if case == 'beside the editor' else ['Neil Gaiman', 'Terri Windling'])]
    text = {'the text speaks of editors': 'Edited by Ellen Datlow and Terri Windling, with Neil Gaiman', 'not in the text': 'Tales by Neil Gaiman'}.get(case, 'Tales by Neil Gaiman and Terri Windling')
    lib.add(AU, 'a', 'Black Thorn', ['Ellen Datlow', 'Terri Windling'], asin='B0A', aud={'authors_raw': raw, **says()}, description=text)
    if case == 'edits elsewhere': lib.add(AU, 'b', 'The Green Man', ['Terri Windling'], asin='B0B', aud={'authors_raw': ['Terri Windling - editor'], **says()})
    assert not run(lib)


def test_f1616_the_editor_and_not_two_of_the_writers(lib):
    raw = ['Ellen Datlow - author/editor', 'Stephen King', 'Peter Straub']; add = lambda i, au, raw=raw: lib.add(AU, i, f'Horror {i}', au, asin=f'B0{i}', aud={'authors_raw': raw, **says()}, description='Tales by Stephen King and Peter Straub')
    a = add('a', ['Ellen Datlow', 'Peter Straub']); add('b', ['Ellen Datlow', 'Stephen King', 'Peter Straub']); add('c', ['Ellen Datlow', 'Somebody Else']); add('d', ['Peter Straub'])
    e = lib.add(EB, 'e', 'Horror', ['Ellen Datlow', 'Peter Straub'], folder='Ellen Datlow/Horror a')
    assert run(lib) == {(a, 'authors'): ['Ellen Datlow'], (e, 'authors'): ['Ellen Datlow']}  # all of them, or somebody Audible does not know: not judged
    assert not run(lib) and not SP.guard(A, e, {'authors': [{'name': 'Ellen Datlow'}, {'name': 'Peter Straub'}]}, lib.md(e), 'ebook_twin725')


def test_quick_run_writes_only_its_own_books_and_the_state_survives(lib):
    a, e = maze(lib); assert set(run(lib, only={'c1'})) == {(a, 'series')} and set(SP.STATE) == {a}
    A.rw_json(os.path.join(A.SCRIPT_DIR, SP.FILE), dict(SP.STATE)); SP.STATE.clear(); SP.load(A); assert SP.STATE[a]['now'] == [['The Maze Cutter', '1']]
    open(os.path.join(A.SCRIPT_DIR, SP.FILE), 'w').write('{"x": 3, "y": {"t": "a", "was": "b"}, "z": {"t": 1}}'); SP.load(A); assert not SP.STATE


def test_the_module_is_in_the_image():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    assert all(' series_proofs.py ' in open(os.path.join(root, f)).read() for f in ('Dockerfile', '.github/workflows/docker.yml')) and SP.SOURCE in __import__('brake').EVERY_RUN
