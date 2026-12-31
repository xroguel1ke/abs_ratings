"""F3523 (review of F3510): no step cuts a title down to a place in the row, the final check does not swing, as a subtitle everything stays that was kept before."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, abs_series as Q, ebook_meta as E, final_check as F, first_run as FR, franchise_place as FP
from test_f924_main_fields import AU, EB, lib as _lib
lib = _lib; E.A = A; MM = 'Mountain Man'; SER = [{'name': MM, 'sequence': '2'}]
PLACES = ('2nd Prequel', 'Epilogue', 'The Epilogue', 'Der Epilog', 'Die Vorgeschichte', 'Die Fortsetzung', 'Volume Eleven', 'Twenty-First Volume', 'Chapter Three', 'Kapitel 3', 'Novella', 'Side Story', 'Side Stories', 'Bonus Chapter')


@pytest.mark.parametrize('x', PLACES)
def test_a_place(x):
    assert Q.only_place3510(x) and Q.bad_cut3523(x, f'{MM}: {x}') and not Q.bad_cut3523(x, x) and not Q.bad_cut3523(x, f'{x}: A Novel', row=())
    t = f'{MM} #2: {x}'; assert A.title_series_tail(t, SER) is A.own_bracket660a(t, SER) is A.own_num_prefix649(t, SER) is A.title_junk667(t, [], SER) is None and not FP.tail2651(t, [(MM, '2')])
    for t in (f'{x} ({MM} #2)', f'{x}: {MM}, Book 2'): assert Q.bad_cut3523(x, t) and not Q.bad_cut3523(x, t, said=[x])  # what stands in front may be the title: the sources decide where it is written


@pytest.mark.parametrize('x', ('The Sequel', 'The Prequel', 'The Final Chapter', 'The Fifth Season', 'The Interlude Killer', 'Chapterhouse', 'Safari', '1984', 'The Book of Three', 'Never Say Die'))
def test_a_title(x): assert not Q.only_place3510(x) and not Q.bad_cut3523(x, f'{MM}: {x}')


def test_a_real_title_is_still_cut(): assert A.title_series_tail(f'Safari ({MM} #2)', SER) == 'Safari' and A.own_num_prefix649(f'{MM} #2: Safari', SER) == 'Safari'


@pytest.mark.parametrize('l_', (AU, EB))
@pytest.mark.parametrize('t', ('Mountain Man: Epilogue', 'Mountain Man: Interlude', 'Mountain Man, Book 2: Second Prequel', 'Mountain Man: Safari'))
def test_the_final_check_does_not_swing(lib, monkeypatch, l_, t):
    r = t.split(': ')[1]; F.NO.clear(); F.FIRST.clear(); F.YOURS.clear()
    for i, q in enumerate(('1', '3', '4')): lib.add(l_, f'x{i}', f'Safari {i}', ['Keith C. Blackmore'], [(MM, q)])
    k = lib.add(l_, 'p', t, ['Keith C. Blackmore'], [(MM, '2')], folder=f'Keith C. Blackmore/Mountain Man/02 - {r}', asin='B0X'); A.HC_CACHE[k] = {'id': 7, 't': r}
    if l_ == AU: A.SOURCE_STATE[k] = {'aud': {'asin': 'B0X', 'title_raw': t, 'subtitle_raw': '', 'meta_raw': {'series': [{'name': MM, 'part': '2'}]}}}
    base = A.journal_change
    def j(iid, key, title, field, old, new, source, extra=None): F.past(A, {'key': key, 'field': field, 'old': old, 'new': new, 'source': source}); base(iid, key, title, field, old, new, source, extra)
    monkeypatch.setattr(A, 'journal_change', j); seen = []
    for _ in range(4): lib.out.clear(); A.FINAL.run(A, E, lib.list(l_), False, {}); seen.append((lib.md(k)['title'], [x for x in lib.out if x[1] == 'title']))
    assert all(not w for _, w in seen[1:]), seen
    if r != 'Safari' and l_ == AU: assert seen[-1][0] == t  # the e-book: Hardcover, its only source, calls it exactly 'Epilogue'


@pytest.mark.parametrize('r', ('Epilogue', '2nd Prequel', 'Side Story', 'Side Stories', 'Bonus Story', 'Last Story', 'Final Volume', 'Solitude'))
def test_the_subtitle_stays(r):
    o = {q: f'Spice and Wolf, Vol. {q}' for q in (14, 15, 16, 18, 19)}; rows = [(f'o{q}', t, [('Spice and Wolf', str(q))], False, 'english', '') for q, t in o.items()]
    got = FR.forms1418([*rows, ('n', f'Spice and Wolf 17: {r}', [('Spice and Wolf', '17')], False, 'english', '')], {'n'}).get('n')
    assert got and r in str(got), got
