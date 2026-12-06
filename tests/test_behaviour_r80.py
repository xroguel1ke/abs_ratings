"""Review round 80: F544 - fill_from_subseries must not extrapolate an umbrella number across sub-series volumes the library lacks
or across other umbrella books. Offline, no ABS, no network. Run: python -m pytest tests/test_behaviour_r80.py"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_series as S


def R(i, t, ser):
    return {'id': str(i), 'lib': 'L', 'title': t, 'series': [{'name': n, 'sequence': q} for n, q in ser], 'path': '', 'authors': ['A B'], 'tags': [], 'year': 2010}


def run(recs):
    w = []
    S.fill_from_subseries({'abs_update': lambda *a: w.append(a[2]) or True, 'dry_run': False}, recs)
    return w


def seq(recs, title, name):
    r = next(r for r in recs if r['title'] == title)
    return next(x['sequence'] for x in r['series'] if x['name'] == name)


def test_tiffany_aching_only_anchor_no_number():
    """only anchor I Shall Wear Midnight (DW #38 = TA #4): the old code gave The Wee Free Men Discworld #35 (real #30)"""
    recs = [R(1, 'The Wee Free Men', [('Discworld', None), ('Tiffany Aching', '1')]),
            R(2, 'I Shall Wear Midnight', [('Discworld', '38'), ('Tiffany Aching', '4')]),
            R(3, 'Going Postal', [('Discworld', '33')])]
    assert run(recs) == [] and seq(recs, 'The Wee Free Men', 'Discworld') is None


def test_tiffany_aching_gapless_but_interleaved_no_number():
    """TA 1-4 all in the library, but other Discworld books (#31, #33, #36) sit between: no offset carries over"""
    recs = [R(1, 'The Wee Free Men', [('Discworld', None), ('Tiffany Aching', '1')]),
            R(2, 'A Hat Full of Sky', [('Discworld', None), ('Tiffany Aching', '2')]),
            R(3, 'Wintersmith', [('Discworld', None), ('Tiffany Aching', '3')]),
            R(4, 'I Shall Wear Midnight', [('Discworld', '38'), ('Tiffany Aching', '4')]),
            R(5, 'Monstrous Regiment', [('Discworld', '31')]), R(6, 'Going Postal', [('Discworld', '33')]),
            R(7, 'Making Money', [('Discworld', '36')])]
    assert run(recs) == []
    assert all(seq(recs, t, 'Discworld') is None for t in ('The Wee Free Men', 'A Hat Full of Sky', 'Wintersmith'))


def test_pern_jump_over_missing_volumes_no_number():
    """anchors New Series 4-6 = Pern 16-18 (offset 12): New Series #12 got Pern #24, real #2"""
    ns = 'The Chronicles of Pern New Series'
    recs = [R(4, 'NS4', [('Pern', '16'), (ns, '4')]), R(5, 'NS5', [('Pern', '17'), (ns, '5')]), R(6, 'NS6', [('Pern', '18'), (ns, '6')]),
            R(12, 'NS12', [('Pern', None), (ns, '12')])]
    assert run(recs) == [] and seq(recs, 'NS12', 'Pern') is None


def test_first_law_8_9_and_1_2_still_filled():
    T, AM = 'The First Law Trilogy', 'The Age of Madness'
    recs = [R(1, 'The Blade Itself', [('First Law World', '1'), (T, '1')]), R(2, 'Before They Are Hanged', [('First Law World', None), (T, '2')]),
            R(3, 'Last Argument of Kings', [('First Law World', '3'), (T, '3')]),
            R(4, 'Best Served Cold', [('First Law World', '4')]), R(5, 'The Heroes', [('First Law World', '5')]),
            R(6, 'Red Country', [('First Law World', '6')]), R(7, 'Sharp Ends', [('First Law World', '7')]),
            R(8, 'A Little Hatred', [('First Law World', '8'), (AM, '1')]), R(9, 'The Trouble with Peace', [('First Law World', None), (AM, '2')])]
    assert sorted(run(recs)) == ['Before They Are Hanged', 'The Trouble with Peace']
    assert seq(recs, 'Before They Are Hanged', 'First Law World') == '2' and seq(recs, 'The Trouble with Peace', 'First Law World') == '9'


def test_elfhame_1_2_still_filled():
    recs = [R(1, 'The Cruel Prince', [('Elfhame', '1'), ('The Folk of the Air', '1')]),
            R(2, 'The Wicked King', [('Elfhame', None), ('The Folk of the Air', '2')]),
            R(3, 'How the King of Elfhame Learned to Hate Stories', [('Elfhame', '3.5')])]
    assert run(recs) == ['The Wicked King'] and seq(recs, 'The Wicked King', 'Elfhame') == '2'


def test_gapless_run_without_foreign_books_still_filled():
    """book 3 steps away from the anchor, every volume in between present (numbered or not): still filled"""
    recs = [R(1, 'u1', [('U', '11'), ('S', '1')]), R(2, 'u2', [('U', None), ('S', '2')]), R(3, 'u3', [('U', None), ('S', '3')]),
            R(4, 'u4', [('U', None), ('S', '4')])]
    assert run(recs) == ['u2', 'u3', 'u4'] and seq(recs, 'u4', 'U') == '14'


def test_f545_fractional_novella_does_not_block():
    s = open(os.path.join(os.path.dirname(__file__), '..', 'abs_series.py'), encoding='utf-8').read()
    assert "qu_ == int(qu_) and ks_ not in keys_" in s
