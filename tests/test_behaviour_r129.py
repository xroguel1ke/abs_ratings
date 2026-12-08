"""F626 (genres loop round 2, user decisions 2026-12-08).
(1) An audience genre ('Young Adult', 'New adult', "Children's Audiobooks") stays only where the book's OWN Audible ladders name that audience
    (its root: 'Teen & Young Adult' / 'Jugendliche & Heranwachsende', "Children's Audiobooks" / 'Kinder-Hörbücher'); elsewhere it goes (legacy
    series majority, F366). No stored ladders -> nothing judged; locks respected; a genre you removed (F128) never comes back.
(2) 'Role Playing Games' is a synonym of LitRPG (one name, no duplicate). (3) 'Slice of life' -> 'Slice of Life'."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import abs_ratings as A
import abs_series as B
import field_audit_genres as F

KID = "Children's Audiobooks"
YA_ROOT = [['Teen & Young Adult', 'Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic']]
NO_AUD = [['Science Fiction & Fantasy', 'Fantasy', 'Epic']]
KID_ROOT = [["Children's Audiobooks", 'Science Fiction & Fantasy', 'Fantasy'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic']]
gk = B.genre_key
L = 'L'


def keys(gs): return {gk(g) for g in gs}


def series_pass(books, ladders, user_drops=None):
    """The series task's genre passes (normalize_genres -> series_genre_fill) DRY, like the genre audit runs them."""
    side = F.side_defaults({'ladders': ladders, 'user_drops': user_drops or {},
                            'aud_genres': {'Fantasy', 'Young Adult', KID, 'Epic Fantasy', 'LitRPG', 'Slice of Life', 'Humorous'}})
    runs = F.helper_runs(books, side)
    assert not runs.get('_errors')
    return {bk['key']: (runs.get(bk['key']) or {}).get('genre_series') or (runs.get(bk['key']) or {}).get('genre_cleanup') or bk['genres'] for bk in books}


def bk(i, genres, **kw): return F.make_book(f'{L}_{i}', f'Book {i}', genres, **kw)


# ------------------------------------------------------------------ (1) audience genres
def test_rebuild_audience_only_with_its_root():
    assert 'youngadult' in keys(B.rebuild_genres(['Fantasy', 'Young Adult', 'Epic Fantasy'], YA_ROOT))      # control: Teen & Young Adult root
    assert 'youngadult' in keys(B.rebuild_genres(['Fantasy', 'Young Adult'], [['Jugendliche & Heranwachsende', 'Fantasy & Magie']]))
    out = B.rebuild_genres(['Fantasy', 'Young Adult', 'Epic Fantasy'], NO_AUD)
    assert 'youngadult' not in keys(out) and out == B.rebuild_genres(out, NO_AUD)                     # idempotent
    assert 'childrensaudiobooks' in keys(B.rebuild_genres(['Fantasy', KID, 'Epic Fantasy'], KID_ROOT))
    assert 'childrensaudiobooks' in keys(B.rebuild_genres(['Fantasy', KID], [['Kinder-Hörbücher', 'Fantasy & Magie', 'Epische Fantasy']]))
    out = B.rebuild_genres(['Science Fiction', 'Space Opera', KID], [['Science Fiction & Fantasy', 'Science Fiction', 'Space Opera']])
    assert 'childrensaudiobooks' not in keys(out)                                                     # Robots and Empire
    assert 'youngadult' not in keys(B.rebuild_genres(['Fantasy', 'Young Adult', 'Epic Fantasy'], KID_ROOT))  # Children's root names no YA
    assert 'newadult' not in keys(B.rebuild_genres(['Fantasy', 'New adult', 'Epic Fantasy'], NO_AUD))
    assert 'newadult' in keys(B.rebuild_genres(['Romance', 'New adult'], [['Romance', 'New Adult']]))  # a ladder step of that name


def test_rebuild_without_ladders_judges_nothing():
    cur = ['Fantasy', 'Young Adult', KID]
    assert B.rebuild_genres(cur, []) == cur and B.rebuild_genres(cur, None) == cur and B.audience_unnamed([]) == set()


def test_series_pass_controls():
    ya = bk(1, ['Fantasy', 'Young Adult', 'Epic Fantasy'])
    adult = bk(2, ['Fantasy', 'Young Adult', 'Epic Fantasy'])
    lock = bk(3, ['Fantasy', 'Young Adult', 'Epic Fantasy'], tags={'lock_genres'})
    lockm = bk(4, ['Fantasy', 'Young Adult', 'Epic Fantasy'], tags={'lock_metadata'})
    locka = bk(5, ['Fantasy', 'Young Adult', 'Epic Fantasy'], tags={'lock_all'})
    nolad = bk(6, ['Fantasy', 'Young Adult', 'Epic Fantasy'])
    dropped = bk(7, ['Fantasy', 'Epic Fantasy'])
    kid = bk(8, ['Fantasy', KID, 'Epic Fantasy'])
    kid_no = bk(9, ['Fantasy', KID, 'Epic Fantasy'])
    lads = {f'{L}_1': YA_ROOT, f'{L}_2': NO_AUD, f'{L}_3': NO_AUD, f'{L}_4': NO_AUD, f'{L}_5': NO_AUD, f'{L}_7': YA_ROOT,
            f'{L}_8': KID_ROOT, f'{L}_9': NO_AUD}
    res = series_pass([ya, adult, lock, lockm, locka, nolad, dropped, kid, kid_no], lads, user_drops={f'{L}_7': ['youngadult']})
    assert 'youngadult' in keys(res[f'{L}_1'])                       # Audible's ladders name Teen & Young Adult -> stays
    assert 'youngadult' not in keys(res[f'{L}_2']) and 'fantasy' in keys(res[f'{L}_2'])
    assert res[f'{L}_3'] == lock['genres'] and res[f'{L}_4'] == lockm['genres'] and res[f'{L}_5'] == locka['genres']  # locks
    assert res[f'{L}_6'] == nolad['genres']                          # no stored ladders -> stays
    assert 'youngadult' not in keys(res[f'{L}_7'])                   # F128: removed by you - not back from the YA root
    assert 'childrensaudiobooks' in keys(res[f'{L}_8']) and 'childrensaudiobooks' not in keys(res[f'{L}_9'])


def test_series_majority_adds_no_audience_and_never_empties():
    vols = [F.make_book(f'{L}_{20 + i}', f'Vol {i}', ['Fantasy', 'Young Adult'], series=[{'name': 'Saga', 'sequence': str(i)}]) for i in range(1, 5)]
    res = series_pass(vols, {v['key']: NO_AUD for v in vols})
    assert all('youngadult' not in keys(g) and 'fantasy' in keys(g) for g in res.values())
    only = bk(30, ['Young Adult'])
    assert series_pass([only], {only['key']: [['Science Fiction & Fantasy', 'Literature & Fiction']]})[only['key']]  # never an empty list


def test_hardcover_fill_follows_the_ladders():
    votes = [('Fantasy', 20), ('Young Adult', 15)]
    assert A.hc_fill_genres(['Fantasy'], votes, 6) == ['Young Adult']                # no ladders known: unchanged behaviour
    assert A.hc_fill_genres(['Fantasy'], votes, 6, ladders=YA_ROOT) == ['Young Adult']
    assert A.hc_fill_genres(['Fantasy'], votes, 6, ladders=NO_AUD) == []
    assert A.hc_fill_genres(['Fantasy'], [('Fantasy', 20), ('Role Playing Games', 15)], 6) == []  # readers' RPG tag is no LitRPG evidence


# ------------------------------------------------------------------ (2) + (3) vocabulary
def test_role_playing_games_is_litrpg():
    assert B.canonical_genre('Role Playing Games') == 'LitRPG' and B.canonical_genre('Role-Playing Games') == 'LitRPG'
    out = B.rebuild_genres(['Fantasy', 'Role Playing Games', 'LitRPG'], NO_AUD)
    assert [g for g in out if gk(g) in ('litrpg', 'roleplayinggames')] == ['LitRPG']
    b1, b2 = bk(40, ['Fantasy', 'LitRPG', 'Epic Fantasy', 'Role Playing Games']), bk(41, ['Fantasy', 'Role Playing Games', 'Epic Fantasy'])
    res = series_pass([b1, b2], {})
    assert res[b1['key']] == ['Fantasy', 'LitRPG', 'Epic Fantasy'] and res[b2['key']] == ['Fantasy', 'LitRPG', 'Epic Fantasy']


def test_slice_of_life_canonical_case():
    assert B.canonical_genre('Slice of life') == 'Slice of Life' and B.canonical_genre('slice of life') == 'Slice of Life'
    b1 = bk(50, ['Fantasy', 'Slice of life', 'Humorous'])
    assert series_pass([b1], {})[b1['key']] == ['Fantasy', 'Slice of Life', 'Humorous']
    assert 'Slice of Life' in B.rebuild_genres(['Fantasy', 'Slice of life'], NO_AUD)
    locked = bk(51, ['Fantasy', 'Slice of life', 'Role Playing Games'], tags={'lock_genres'})
    assert series_pass([locked], {})[locked['key']] == locked['genres']


def test_audit_audience_group_is_an_error_the_series_task_fixes():
    a = bk(60, ['Fantasy', 'Young Adult', 'Epic Fantasy'])
    groups = F.audit([a] + [bk(61 + i, ['Fantasy', 'Young Adult', 'Epic Fantasy']) for i in range(3)], {'ladders': {a['key']: NO_AUD}})
    f = next(x for x in a['flags'] if x['flag'] == 'rule:audience_unsupported')
    assert f['helper'] == 'genre_series' and f in F.error_flags(a) and groups
