"""F622 (genres loop round 1, 2026-12-08): two genre gaps of the offline genre audit.
(1) F474 for existing data: an old "Children's Audiobooks" goes when Audible files the SAME product under its Teen & Young Adult root and under
    no Children's root (Eragon 1+2 German, Die unendliche Geschichte, The Kill Order) - 'Young Adult' takes its place.
(2) audible.de's 'Polizei' / 'Spionage' / 'Politik' (Dreifach) are translated (GENRE_LANGUAGE en) - new Audible data and existing genres."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import abs_ratings as A
import abs_series as B
import field_audit_genres as F

KID = "Children's Audiobooks"
DE_YA = [['Jugendliche & Heranwachsende', 'Science Fiction & Fantasy']]
EN_YA = [['Teen & Young Adult', 'Science Fiction & Fantasy', 'Science Fiction', 'Dystopian'],
         ['Teen & Young Adult', 'Literature & Fiction', 'Action & Adventure']]
DREIFACH = [['Mystery, Thriller & Suspense', 'Mystery', 'Polizei'],
            ['Mystery, Thriller & Suspense', 'Thriller & Suspense', 'Politik & Spionage', 'Spionage'],
            ['Mystery, Thriller & Suspense', 'Thriller & Suspense', 'Politik & Spionage', 'Politik']]
gk = B.genre_key


def keys(gs): return {gk(g) for g in gs}


def series_pass(books, ladders, user_drops=None):
    """The series task's genre passes (normalize_genres -> series_genre_fill) DRY, like the genre audit runs them."""
    side = F.side_defaults({'ladders': ladders, 'user_drops': user_drops or {}, 'aud_genres': {'Fantasy', 'Young Adult', KID, 'Epic Fantasy'}})
    runs = F.helper_runs(books, side)
    assert not runs.get('_errors')
    return {bk['key']: (runs.get(bk['key']) or {}).get('genre_series') or (runs.get(bk['key']) or {}).get('genre_cleanup') or bk['genres'] for bk in books}


# ------------------------------------------------------------------ (1) Children's next to a Teen & Young Adult root
def test_children_goes_on_german_ya_root():
    out = B.rebuild_genres(['Fantasy', 'Young Adult', KID, 'Epic Fantasy', 'High Fantasy'], DE_YA)
    assert 'childrensaudiobooks' not in keys(out) and 'youngadult' in keys(out)
    assert out == B.rebuild_genres(out, DE_YA)  # idempotent


def test_children_replaced_by_young_adult_when_missing():
    out = B.rebuild_genres(['Science Fiction', 'Post Apocalyptic', KID], EN_YA)
    assert 'childrensaudiobooks' not in keys(out) and 'youngadult' in keys(out)


def test_children_root_keeps_children():
    lads = EN_YA + [["Children's Audiobooks", 'Science Fiction & Fantasy', 'Science Fiction']]
    out = B.rebuild_genres(['Science Fiction', 'Young Adult', KID], lads)
    assert 'childrensaudiobooks' in keys(out)
    out = B.rebuild_genres(['Fantasy', 'Young Adult', KID], [['Kinder-Hörbücher', 'Fantasy & Magie']] + DE_YA)
    assert 'childrensaudiobooks' in keys(out)


def test_no_audience_ladder_children_goes_f626():
    # F626 (user 2026-12-08): ladders without a Children's root -> the old Children's goes (was kept under F622)
    out = B.rebuild_genres(['Fantasy', KID, 'Epic Fantasy'], [['Science Fiction & Fantasy', 'Fantasy', 'Epic']])
    assert 'childrensaudiobooks' not in keys(out)
    assert 'childrensaudiobooks' in keys(B.rebuild_genres(['Fantasy', KID, 'Epic Fantasy'], []))  # no ladders: nothing judged


def test_series_pass_and_controls():
    lib = 'L'
    ya = F.make_book(f'{lib}_1', 'Eragon 2', ['Fantasy', 'Young Adult', KID, 'Epic Fantasy'], language='German')
    kid = F.make_book(f'{lib}_2', 'Kids', ['Fantasy', 'Young Adult', KID, 'Epic Fantasy'])
    lock = F.make_book(f'{lib}_3', 'Locked', ['Fantasy', 'Young Adult', KID, 'Epic Fantasy'], tags={'lock_genres'})
    lockm = F.make_book(f'{lib}_4', 'Locked meta', ['Fantasy', 'Young Adult', KID, 'Epic Fantasy'], tags={'lock_metadata'})
    gone = F.make_book(f'{lib}_5', 'YA removed', ['Fantasy', KID, 'Epic Fantasy'])
    lads = {f'{lib}_1': DE_YA, f'{lib}_2': DE_YA + [["Children's Audiobooks", 'Science Fiction & Fantasy', 'Fantasy']],
            f'{lib}_3': DE_YA, f'{lib}_4': DE_YA, f'{lib}_5': DE_YA}
    res = series_pass([ya, kid, lock, lockm, gone], lads, user_drops={f'{lib}_5': ['youngadult']})
    assert 'childrensaudiobooks' not in keys(res[f'{lib}_1']) and 'youngadult' in keys(res[f'{lib}_1'])
    assert 'childrensaudiobooks' in keys(res[f'{lib}_2'])            # a Children's root keeps it
    assert res[f'{lib}_3'] == lock['genres'] and res[f'{lib}_4'] == lockm['genres']  # locks
    assert 'youngadult' not in keys(res[f'{lib}_5'])                 # F128: removed by you - never back


def test_user_removed_young_adult_not_added():
    out = B.rebuild_genres(['Fantasy', KID, 'Epic Fantasy'], DE_YA, extra_drop={'youngadult'})
    assert 'youngadult' not in keys(out)


# ------------------------------------------------------------------ (2) audible.de 'Polizei' / 'Spionage' / 'Politik'
def test_map_genre_translates_new_audible_names():
    if A.GENRE_LANGUAGE != 'en': return
    assert A.map_genre('Polizei', 'www.audible.de') == 'Police Procedurals'
    assert A.map_genre('Spionage', 'www.audible.de') == 'Espionage'
    assert A.map_genre('Politik', 'www.audible.de') == 'Political'
    assert A.map_genre('Politik', 'www.audible.com') == 'Politik'  # only audible.de names


def test_existing_german_names_translated():
    assert [B.canonical_genre(x) for x in ('Polizei', 'Spionage', 'Politik')] == ['Police Procedurals', 'Espionage', 'Political']
    cur = ['Mystery', 'Thriller', 'Polizei', 'Spionage', 'Politik', 'Historical Fiction']
    out = B.rebuild_genres(cur, DREIFACH)
    assert keys(out) == keys(['Mystery', 'Thriller', 'Police Procedurals', 'Espionage', 'Political', 'Historical Fiction'])
    bk = F.make_book('L_9', 'Dreifach', cur, language='German')
    res = series_pass([bk], {'L_9': DREIFACH})
    assert res['L_9'] == ['Mystery', 'Thriller', 'Police Procedurals', 'Espionage', 'Political', 'Historical Fiction']


def test_translation_respects_removed_and_lock():
    out = B.rebuild_genres(['Mystery', 'Thriller'], DREIFACH, extra_drop={'espionage'})
    assert 'espionage' not in keys(out) and 'spionage' not in keys(out)
    cur = ['Mystery', 'Thriller', 'Polizei', 'Spionage', 'Politik']
    bk = F.make_book('L_10', 'Dreifach locked', cur, language='German', tags={'lock_genres'})
    assert series_pass([bk], {'L_10': DREIFACH})['L_10'] == cur
