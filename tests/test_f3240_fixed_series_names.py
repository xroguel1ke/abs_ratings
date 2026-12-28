"""F3240 (owner 2026-12-28): series names the owner decided: with 'The' or without, in every library, for one author only."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_meta as E, franchise_place as F
from test_f2800_the_of_the_series import shelf, _it  # noqa: F401
from test_f842_order_only import _run

ANN = 'A.B. Quill'
S = lambda *n: [{'name': x, 'sequence': q} for x, q in n]


@pytest.fixture(autouse=True)
def names(monkeypatch): monkeypatch.setattr(F, 'NO_THE2912', {'tidewright': ('The Tidewright', ANN), 'book of the salt': ('Book of the Salt', ANN)})


def test_what_was_decided(monkeypatch):
    monkeypatch.undo()
    for n, a, want in (('Rithmatist', 'Brandon Sanderson', 'The Rithmatist'), ('the rithmatist', 'Brandon Sanderson', 'The Rithmatist'), ('Rithmatist', 'Ann Other', ''), ('The Inheritance Trilogy', 'N. K. Jemisin', 'Inheritance Trilogy'),
                       ('The Inheritance Trilogy', 'Christopher Paolini', ''), ('The Book of the Ice', 'Mark Lawrence', 'Book of the Ice'), ('The Sarantine Mosaic', 'Guy Gavriel Kay', 'Sarantine Mosaic'), ('Mistborn', 'Brandon Sanderson', '')): assert F.fixed3240(n, [a]) == want


def test_the_whole_row_in_every_library(shelf):
    objs, calls = shelf; objs.clear(); objs.update(a=('AU', 'Tidewright'), e=('EB', 'Tidewright')); st = lambda n, m=None: [_it('1', f'{n} #1', a=ANN), _it('2', f'{m or n} #2', a='A. B. Quill'), _it('3', f'{n} #1', 'EB', ANN)]
    assert E.series_spelling788(st('Tidewright'), {}) == 2 and calls == [('Tidewright', 'The Tidewright')] * 2 and A.SERIES_ALIASES['EB'] == {'Tidewright': 'The Tidewright'}
    A.HC_CACHE.clear(); A.HC_CACHE.update({k: {'sp': ['Tidewright', 1.0], 'sn': 3} for k in ('AU_1', 'AU_2', 'EB_3')})
    assert E.series_spelling788(st('The Tidewright'), {}) == 0 and len(calls) == 2  # Hardcover has it without: nothing goes back


def test_no_the_where_the_owner_wants_none(shelf):
    objs, calls = shelf; objs.clear(); objs['a'] = ('AU', 'Book of the Salt'); st = [_it(str(i), f'Book of the Salt #{i}', a=ANN) for i in (1, 2, 3)]
    A.HC_CACHE.clear(); A.HC_CACHE.update({f'AU_{i}': {'sp': ['The Book of the Salt', float(i)], 'sn': 3, 't': f'T{i}'} for i in (1, 2, 3)}); A.RESULTS.clear()
    assert E.series_spelling788(st, {}) == 0 and not calls
    F.NO_THE2912.pop('book of the salt'); assert E.series_spelling788(st, {}) == 1 and calls == [('Book of the Salt', 'The Book of the Salt')]  # without the decision Hardcover would have been followed


def test_series_label_and_name_in_one_run(shelf):
    objs, calls = shelf; objs.clear(); objs['a'] = ('AU', 'The Tidewright Series'); assert E.series_spelling788([_it(str(i), f'The Tidewright Series #{i}', a=ANN) for i in (1, 2)], {}) == 1 and calls == [('The Tidewright Series', 'The Tidewright')]


@pytest.mark.parametrize('names_, want', [(('Tidewright', 'The Tidewright'), 'The Tidewright'), (('The Tidewright', 'Tidewright'), 'The Tidewright'), (('Isles', 'The Isles'), 'Isles')])
def test_a_merge_goes_into_the_fixed_name(names_, want):
    import abs_series as SR
    from types import SimpleNamespace as N
    r = lambda i, n: {'id': i, 'lib': 'L', 'title': f'T{i}', 'series': S((n, i)), 'tags': set(), 'media_tags': [], 'authors': [ANN], 'path': f'/x/{i}', 'language': 'English'}
    s = lambda i, n: N(name=n, entries=[(r(i, n), i)], seqs=[float(i)], relation='article', lib='L')
    out = []; ctx = {'abs_update': lambda i, k, t, u, o, src, **kw: out.append((i, u['series'][0]['name'], o['authors'])) or True, 'dry_run': False, 'merges': [], 'aliases': {}}
    import unittest.mock as um
    with um.patch.object(SR, 'record_merge', lambda *a, **k: None), um.patch.object(SR, 'series_info', lambda s: {}): SR.apply_merges(ctx, [{'lib': 'L', 'target': s('1', names_[0]), 'members': [s('2', names_[1])]}])
    assert ctx['aliases']['L'] == {n: want for n in names_ if n != want} and [x[1] for x in out] == [want] and out[0][2] == [{'name': ANN}]


def test_another_writers_row_of_that_name(shelf):
    objs, calls = shelf; objs.clear(); objs['a'] = ('AU', 'Tidewright'); assert E.series_spelling788([_it('1', 'Tidewright #1', a=ANN), _it('2', 'Tidewright #1', a='Bo Other')], {}) == 0 and not calls


def test_every_source_writes_the_fixed_name(monkeypatch):
    m = lambda *s, a=ANN: {'series': S(*s), 'authors': [{'name': a}], 'title': 'T', 'language': 'English'}; new = lambda sent: [(x['name'], x.get('sequence')) for x in sent[0]['metadata']['series']]
    ok, sent = _run(monkeypatch, {'series': S(('Tidewright', '1'))}, m()); assert ok and new(sent) == [('The Tidewright', '1')]
    assert _run(monkeypatch, {'series': S(('Tidewright', '1'))}, m(('The Tidewright', '1'))) == (True, [])  # nothing to turn back
    ok, sent = _run(monkeypatch, {'series': S(('Tidewright', None), ('The Tidewright', '1'), ('Isles', '4'))}, m()); assert new(sent) == [('The Tidewright', '1'), ('Isles', '4')]
    assert _run(monkeypatch, {'series': S(('Tidewright', '1'), ('Isles', '4'))}, m(('Isles', '4'), ('The Tidewright', '1'))) == (True, [])  # ABS keeps its own order
    assert _run(monkeypatch, {'series': S(('Tidewright', '1'))}, {'series': S(('The Tidewright', '1')), 'authorName': f'Cy Third, {ANN}', 'title': 'T'}) == (True, [])
    ok, sent = _run(monkeypatch, {'series': S(('Tidewright', '1'))}, m(a='Bo Other')); assert new(sent) == [('Tidewright', '1')]
    ok, sent = _run(monkeypatch, {'series': S(('Tidewright', '1'))}, m(), 'manual'); assert new(sent) == [('Tidewright', '1')]  # you, by hand
