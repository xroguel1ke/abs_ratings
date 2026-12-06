"""Round 43: F485 series-label title cut also for the bracketed / spaceless volume form ('Teresa: Everybody Loves Large Chests (Vol.5)');
F486 an unnumbered Audible series that is only the plain name of the book's edition-marker series ('The Cosmere' next to 'The Cosmere
[Dramatized Adaptation]' #5) is not added."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import abs_series as S
from test_shadow_p1 import run_book, _product, last

ELC = 'Everybody Loves Large Chests'


def test_f485_bracketed_volume_label_cut():
    for t, n in ((f'Teresa: {ELC} (Vol.5)', '5'), (f'Teresa: {ELC} (Vol. 5)', '5'), (f'Teresa: {ELC} (Book 5)', '5'),
                 (f'Mortimer: {ELC}, Vol.6', '6'), (f'Mortimer: {ELC}, Vol. 6', '6'), (f'Teresa - {ELC} (Volume 5)', '5')):
        assert A.title_series_tail(t, [{'name': ELC, 'sequence': n}]) == t.split(':')[0].split(' - ')[0], t


def test_f485_guards():
    assert A.title_series_tail(f'Teresa: {ELC} (Vol.4)', [{'name': ELC, 'sequence': '5'}]) is None  # another number
    assert A.title_series_tail('Teresa: Other Series (Vol.5)', [{'name': ELC, 'sequence': '5'}]) is None  # another series
    assert A.title_series_tail(f'{ELC} (Vol.5)', [{'name': ELC, 'sequence': '5'}]) is None  # only the series name would be left
    assert A.title_series_tail('Teresa (Vol.5)', [{'name': ELC, 'sequence': '5'}]) is None  # the label names no series


def test_f485_book_step_cuts_title():
    p = _product('B0R43ELC05', f'Teresa: {ELC} (Vol.5)', ['Neven Iliev'], ['Mike Lee'], 700, series=[(ELC, '5', 'SELC')])
    c = run_book(f'Neven Iliev/{ELC}/05 - Teresa {{Mike Lee}}',
                 {'title': f'Teresa: {ELC} (Vol.5)', 'authors': [{'name': 'Neven Iliev'}], 'narrators': ['Mike Lee'], 'asin': p['asin'],
                  'series': [{'id': 'se', 'name': ELC, 'sequence': '5'}]}, p, new=False)
    assert last(c, 'title') == 'Teresa', c


def test_f486_edition_variant_unnumbered_not_added():
    cb = S.covered_by_series
    have = [{'name': 'The Cosmere [Dramatized Adaptation]', 'sequence': '5'}]
    assert cb('The Cosmere', '', have) and cb('The Cosmere', None, have)
    assert cb('Cosmere', '', [{'name': 'The Cosmere (Full Cast)', 'sequence': None}])
    # guards: a numbered entry keeps the old rules, another name / a plain (no edition marker) series is no variant
    assert not cb('The Cosmere', '7', have)
    assert not cb('Stormlight Archive', '', have)
    assert not cb('The Cosmere', '', [{'name': 'The Cosmere Adaptation', 'sequence': '5'}])
    assert not cb('Mistborn', '', [{'name': 'Mistborn Saga [Dramatized Adaptation]', 'sequence': '1'}]) or S.series_key('Mistborn Saga') == S.series_key('Mistborn')
    assert "if _cbs(canon, s_seq, new_list) and not" in open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
