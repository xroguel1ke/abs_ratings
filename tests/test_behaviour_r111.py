"""F614: 'vs.' = 'versus' in drop_duplicate_series (Alcatraz versus the Evil Librarians)."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
import abs_series as S


def rec(i, series, tags=()):
    return {'id': i, 'lib': 'l', 'title': f't{i}', 'authors': ['B'], 'year': '2007', 'tags': set(tags), 'path': f'B/Alcatraz versus the Evil Librarians/0{i} - t',
            'series': [{'name': n, 'sequence': q} for n, q in series]}


def _ctx():
    calls = []
    return {'dry_run': False, 'abs_update': lambda *a: calls.append(a) or True}, calls


def test_vs_and_versus_are_one_series():
    v = 'Alcatraz versus the Evil Librarians'
    recs = [rec(1, [(v, '1'), ('Alcatraz vs. the Evil Librarians', '1')])] + [rec(i, [(v, str(i))]) for i in (2, 3, 4, 5)]
    c, calls = _ctx()
    assert S.drop_duplicate_series(c, recs) == 1
    assert [x['name'] for x in recs[0]['series']] == [v]


def test_vs_stays_when_locked_or_other_number():
    v = 'Alcatraz versus the Evil Librarians'
    c, _ = _ctx()
    assert S.drop_duplicate_series(c, [rec(1, [(v, '1'), ('Alcatraz vs. the Evil Librarians', '1')], tags=('lock_series',))]) == 0
    assert S.drop_duplicate_series(c, [rec(1, [(v, '1'), ('Alcatraz vs. the Evil Librarians', '2')])]) == 0
