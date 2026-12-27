"""F2800 / F2801 (owner 2026-12-27, "Ja soll es"): 'The' in front of a series name when it is part of the original name."""
import json, os, sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, ebook_meta as E, franchise_place as F  # noqa: E402
import test_behaviour_r114 as R  # noqa: E402

KK, THE = 'Kingkiller Chronicle', 'The Kingkiller Chronicle'
r_ = lambda t, *hc, n=KK, d='', en=True: {'n': n, 't': t, 'hc': hc, 'dirs': ['data', 'Rothfuss', d], 'en': en}


@pytest.mark.parametrize('rows, new', [
    ([r_('a', THE), r_('b', THE.lower()), r_('c')], THE), ([r_('a', THE), r_('a', THE)], ''), ([r_('a', THE), r_('b', THE), r_('c', KK)], ''),  # two works; one record without 'The' is enough against it (Kitchen House)
    ([r_('a', d=THE), r_('b', d=THE), r_('c', d=THE)], THE), ([r_('a', d=THE), r_('b', d=THE)], ''), ([r_(str(i), d=THE) for i in range(34)] + [r_('x'), r_('y')], THE), ([r_('a', d=THE), r_('b', d=THE), r_('c')], ''),  # Shield Hero: 34 of 36 folders
    ([r_('a', THE, n=THE), r_('b', THE, n=THE)], ''), ([r_('a', 'The Die Zwerge', n='Die Zwerge'), r_('b', 'The Die Zwerge', n='Die Zwerge')], ''), ([r_('a', THE), r_('b', THE, en=False)], ''), ([r_('a', 'The Kingkiller Chronicles'), r_('b', 'The Kingkiller Chronicles')], ''), ([], '')])
def test_the_proof(rows, new): assert F.article2800(rows)[0] == new


def _it(i, ser, lib='AU', a='Patrick Rothfuss', tags=(), lang='English'): return lib, {'id': i, 'path': f'/data/{a}/{i}', 'media': {'metadata': {'title': f'T{i}', 'authorName': a, 'seriesName': ser, 'language': lang}, 'tags': list(tags)}}


@pytest.fixture
def shelf(monkeypatch, tmp_path):
    objs, calls = {'s1': ('AU', KK), 's2': ('EB', KK), 's3': ('AU', 'Lost Fleet')}, []
    class S:
        def get(self, url, **k): lid = url.rsplit('/', 1)[1]; return type('R', (), {'json': lambda s_: {'filterdata': {'series': [{'id': i, 'name': n} for i, (l, n) in objs.items() if l == lid]}}})()
        def patch(self, url, json=None, **k): i = url.rsplit('/', 1)[1]; calls.append((objs[i][1], json['name'])); objs[i] = (objs[i][0], json['name']); return type('R', (), {'status_code': 200, 'json': lambda s_: dict(json)})()
    res = lambda ser: {'compare': {'Reihe': ['', '', ser]}}
    for n, v in dict(abs_session=S(), DRY_RUN=False, SCRIPT_DIR=str(tmp_path), SERIES_ALIASES_FILE=str(tmp_path / 'series_aliases.json'), SERIES_INDEX_FILE=str(tmp_path / 'series_index.json'), LAST_WRITTEN_FILE=str(tmp_path / 'last_written.json'),
                     SERIES_ALIASES={'AU': {THE: KK, 'Kingkiller': KK}}, SERIES_INDEX={}, LAST_WRITTEN={'AU_1': {'series': {'ours': f'{KK} #1'.lower()}}}, LIB_SERIES_NAMES={'AU': {}, 'EB': {}}, LIB_SERIES_CASE={}, MANUAL_FIELDS={}, HC_CACHE={'EB_3': {'sp': [THE.lower(), 3.0]}},
                     RESULTS={'AU_1': res(f'{THE} #1; Other #2'), 'AU_2': res(f'{THE} #2'), 'AU_7': res('The Lost Fleet #1'), 'AU_8': res('The Lost Fleet #2')}).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None); monkeypatch.setattr(A, 'load_series_names', lambda l: None); monkeypatch.setattr(E, 'lib_series_names732', lambda l: None)
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(A, 'abs_update', lambda *a, **k: pytest.fail('no book is written: the object gets the name')); return objs, calls


ST = lambda n, **x: [_it('1', f'{n} #1', **x), _it('2', f'{n} #2'), _it('3', f'{n} #3', 'EB'), _it('7', 'Lost Fleet #1', a='Jack Campbell'), _it('8', 'Lost Fleet #2', a='Jack Campbell')]


def test_the_whole_row_once_in_both_libraries(shelf):
    objs, calls = shelf; assert E.series_spelling788(ST(KK), {}) == 3 and calls == [(KK, THE)] * 2 + [('Lost Fleet', 'The Lost Fleet')]
    new = [(l, {**i, 'media': {**i['media'], 'metadata': {**i['media']['metadata'], 'seriesName': i['media']['metadata']['seriesName'].replace('Lost Fleet', 'The Lost Fleet')}}}) for l, i in ST(THE)]
    assert E.series_spelling788(new, {}) == 0 and len(calls) == 3 and A.SERIES_ALIASES['AU'].pop('Lost Fleet') == 'The Lost Fleet' and A.SERIES_ALIASES['AU'] == {'Kingkiller': THE, KK: THE} and A.SERIES_ALIASES['EB'] == {KK: THE} and A.LAST_WRITTEN['AU_1']['series']['ours'].lower() == f'{THE} #1'.lower()


def test_f2845_one_work_and_hardcovers_own_row():  # 'The Circle Opens': only 'Magic Steps' stands here
    v = lambda sn, *hc, t='a': {**r_(t, *hc), 'sn': sn}
    assert F.article2800([v(4, THE.lower()), v(4, THE)]) == (THE, 'Hardcover 1 work, its row has 4 volumes') and F.article2800([v(2, THE), v(None, t='b')])[0] == THE
    assert not any(F.article2800(x)[0] for x in ([v(1, THE)], [v(None, THE)], [v(4, THE), v(4, KK, t='b')], [v(4, KK)], [v(4)], [v(4, 'The Kingkiller Chronicles')]))


def test_f2845_one_work_speaks_for_its_own_author():
    v = lambda t, au, *hc: {**r_(t, *hc), 'sn': 4 if hc else None, 'au': au}
    assert F.article2800([v('a', ['Tamora Pierce'], THE), v('b', ['tamora pierce', 'X Y'])])[0] == THE and F.article2800([v('a', ['Tamora Pierce'], THE), v('b', [])])[0] == THE
    assert not F.article2800([v('a', ['Tamora Pierce'], THE), v('b', ['Other Writer'])])[0]
    assert F.article2800([v('a', ['A A'], THE), v('b', ['B B'], THE), v('c', ['C C'])])[0] == THE  # two works: 'The Button Box' of King and Chizmar
    w = lambda rt: [{**v('Magic Steps', ['Tamora Pierce'], THE), 'rt': rt}]; assert F.article2800(w('Magic steps!'))[0] == F.article2800(w(None))[0] == THE and not F.article2800(w('Street Magic'))[0]


def test_f2875_series_goes_and_the_stays_in_one_run(shelf, monkeypatch):  # 'The Harbinger Series'
    monkeypatch.setattr(A, 'RESULTS', {}); monkeypatch.setattr(A, 'HC_CACHE', {'AU_1': {'id': 1, 'sp': [THE.lower(), 1.0], 'sn': 3}})
    shelf[0]['s1'] = ('AU', f'{THE} Series'); assert E.series_spelling788([_it('1', f'{THE} Series #1')], {}) == 1 and shelf[0]['s1'][1] == THE
    shelf[0]['s1'] = ('AU', f'{THE} Series'); A.SERIES_ALIASES.clear(); monkeypatch.setattr(A, 'HC_CACHE', {}); assert E.series_spelling788([_it('1', f'{THE} Series #1')], {}) == 1 and shelf[0]['s1'][1] == KK


def test_f2845_a_second_witness():
    a = lambda *aud, t='a', hc=(THE,): [{**r_(t, *hc), 'aud': aud}]
    assert F.article2800(a(THE)) == (THE, 'Hardcover 1 work, Audible as well') and F.article2800(a(t=THE))[0] == F.article2800(a(t=f'{THE}, Volume 3'))[0] == THE
    assert not any(F.article2800(x)[0] for x in (a(), a(KK), a(THE, hc=()), a(t=THE, hc=()), a(THE, hc=(KK,)), a(THE) + a(hc=(KK,), t='b'), a(t=f'{THE}s'), a(t=KK)))


@pytest.mark.parametrize('other, new', [(None, 1), ('kingkiller chronicle', 0), ('kingkiller', 1)])
def test_f2845_a_record_without_it_speaks_against_it(shelf, monkeypatch, other, new):
    monkeypatch.setattr(A, 'RESULTS', {}); monkeypatch.setattr(A, 'HC_CACHE', {'AU_1': {'id': 1, 'sp': [THE.lower(), 1.0], 'sn': 3}, **({'AU_9': {'id': 9, 'sp': [other, 2.0], 'sn': 3}} if other else {})})
    assert E.series_spelling788([_it('1', f'{KK} #1')], {}) == new and shelf[0]['s1'][1] == (THE if new else KK)


@pytest.mark.parametrize('how', ['lock', 'manual', 'undone'])
def test_your_own_value_wins(shelf, monkeypatch, tmp_path, how):
    if how == 'manual': A.MANUAL_FIELDS['AU_1'] = {'series': 1}
    if how == 'undone': (tmp_path / 'merge_decisions.json').write_text(json.dumps({f'series|AU|{KK}->{THE}': {'action': 'undone'}}))
    assert E.series_spelling788(ST(KK, tags=['lock_series'] if how == 'lock' else ()), {}) == 1 and shelf[1] == [('Lost Fleet', 'The Lost Fleet')]


@pytest.mark.parametrize('name', [KK, THE, 'Kingkiller', f'The {KK} Series', f'{KK} Series', KK.upper()])
def test_a_new_volume_joins_whatever_the_source_writes(shelf, name):
    E.series_spelling788(ST(KK), {}); A.SERIES_INDEX = {'AU': {f"|{__import__('abs_series').series_key(THE)}": {'name': THE, 'names': [THE], 'authors': [__import__('abs_series').author_key('Patrick Rothfuss')]}}}
    if name != KK.upper(): assert E.clean_series818(f'The {KK} Series') == THE
    got = A.audible_series862([{'name': name, 'part': '4'}], 'AU', 'AU_new', 'The Doors of Stone')[0]['name']; assert A.canonical_series('AU', got, ['Patrick Rothfuss'])[0] == THE


def test_the_folder_without_it_takes_nothing_off(shelf):
    E.series_spelling788(ST(KK), {}); assert F.held2801(A.SERIES_ALIASES, THE) and F.held2801(A.SERIES_ALIASES, 'The Lost Fleet') and not F.held2801(A.SERIES_ALIASES, 'The Storm Row') and not F.held2801(A.SERIES_ALIASES, KK) and E.clean_series818('The Stormheart Series') == 'Stormheart'


def test_the_first_run_of_a_new_volume(monkeypatch):
    monkeypatch.setattr(A, 'SERIES_ALIASES', {R.LIB: {KK: THE}}); p = R._product('B0KKC00004', 'The Doors of Stone', None, [(KK, '3')], author='Patrick Rothfuss', narrator='Nick Podehl')
    c = R.run_book('The Doors of Stone', None, THE, '3', p, author='Patrick Rothfuss', narrator='Nick Podehl'); assert R.last(c, 'series') is None
    c = R.run_book('The Doors of Stone', None, KK, '3', p, author='Patrick Rothfuss', narrator='Nick Podehl'); assert [x['name'] for x in R.last(c, 'series')] == [THE]


def test_the_gap_report_finds_audibles_list(monkeypatch, tmp_path):  # Audible's list hangs on its own name, without 'The'
    asked = []; monkeypatch.setattr(A, 'SERIES_ALIASES', {'AU': {KK: THE}}); monkeypatch.setattr(A, 'SERIES_ASINS', {KK: {'BKKC'}, 'Other': {'BX'}})
    monkeypatch.setattr(A, 'SERIES_BOOKS', {('AU', THE.lower()): [{'name': THE, 'lang': 'English', 'num': '1', 'title': 'The Name of the Wind', 'asin': 'B1'}]})
    for n, v in dict(SERIES_MEMBERS_FILE=str(tmp_path / 'm.json'), REPORT_DIR=str(tmp_path), SCRIPT_DIR=str(tmp_path), LISTING_FAILED=set(), EBOOK_LIBRARY_IDS=[], BOOK_LANGUAGES=[], prefetch_series_relationships=lambda *a: None).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: asked.append(sa) or [{'asin': 'B1', 'title': 'The Name of the Wind', 'num': '1'}]); A.missing_in_series_task(); assert set(asked) == {'BKKC'}


def test_the_ebook_step_keeps_it_beside_a_folder_without_it(monkeypatch):  # F2173 takes an article off that only the file has; here the library has it
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(E, '_EB_NAMES741', {}); f = lambda: E.series_fix732('The Way Home', ['Peter S. Beagle'], [('The Last Unicorn', '1.5')], {}, {}, None, (), False, 'english', 'Last Unicorn', '1.5')[0]
    monkeypatch.setattr(A, 'SERIES_ALIASES', {'EB': {'Last Unicorn': 'The Last Unicorn'}}); assert not f()
    monkeypatch.setattr(A, 'SERIES_ALIASES', {}); assert f() == [('Last Unicorn', '1.5')]
