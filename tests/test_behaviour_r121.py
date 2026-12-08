"""Field loop 'genres' (2026-12-08): the offline genre audit tools/field_audit_genres.py - its groups on synthetic rows."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import field_audit_genres as F

L = 'L'
FILL = ['Fantasy', 'Epic Fantasy', 'LitRPG', 'Science Fiction', 'Space Opera', 'Horror', 'Thriller', 'Young Adult', 'Humorous']


def b(i, title, genres, **kw):
    return F.make_book(f'{L}_{i}', title, genres, **kw)


def flags(bk): return {f['flag'] for f in bk['flags']}


def helper(bk, name): return next(f['helper'] for f in bk['flags'] if f['flag'] == name)


def filler():
    """Other books so that the genres of the test rows are no 'single-book' genres."""
    return [b(900 + i, f'Filler {i}', FILL[i % len(FILL):] + FILL[:i % len(FILL)][:2]) for i in range(len(FILL) * 2)]


AUD = set(FILL) | {'Epic', 'Space Opera', 'Military Science Fiction', 'Light Novel', 'Manga', 'Classics', 'Dystopian', 'Cyberpunk', 'Time Travel',
                   "Children's Audiobooks"}


def run(*books, **side):
    side.setdefault('aud_genres', AUD)  # audible_genres.json: the names Audible gave
    return F.audit(list(books) + filler(), side)


def test_empty_placeholder_glued():
    e = b(1, 'Empty', [])
    p = b(2, 'Placeholder', ['Audiobook'])
    n = b(3, 'Next to', ['Fantasy', 'General', 'Epic Fantasy'])
    g = b(4, 'Glued', ['Fantasy, Horror', 'Thriller', 'Science Fiction'])
    s = b(5, 'Slash', ['Fantasy/Sci-Fi', 'LitRPG', 'Humorous'])
    run(e, p, n, g, s)
    assert flags(e) == {'empty:no_genres'} and F.error_flags(e)
    assert flags(p) == {'placeholder:only'}
    assert flags(n) == {'placeholder:next_to_genres'} and helper(n, 'placeholder:next_to_genres') == 'genre_cleanup'
    assert 'glued:list' in flags(g) and helper(g, 'glued:list') == 'genre_cleanup'
    assert 'glued:list' in flags(s)
    whole = b(6, 'Whole', ['Mystery, Thriller & Suspense', 'Fantasy'])
    run(whole)
    assert 'glued:list' not in flags(whole)


def test_vocabulary_synonym_theme_umbrella_language():
    syn = b(1, 'Syn', ['Sci-Fi', 'Space Opera', 'LitRPG'])
    dup = b(2, 'Dup', ['Science Fiction', 'Sci-Fi', 'Space Opera'])
    th = b(3, 'Theme', ['Fantasy', 'Dragons', 'Epic Fantasy'])
    um = b(4, 'Umbrella', ['Fantasy', 'Science Fiction & Fantasy', 'Epic Fantasy'])
    de_en = b(5, 'Krimi on English', ['Thriller', 'Polizei', 'Horror'])
    de_de = b(6, 'Dreifach', ['Thriller', 'Polizei', 'Horror'], language='German')
    jp = b(7, 'Kanji', ['Fantasy', '歴史', 'Epic Fantasy'])
    ab = b(8, 'Abenteuer on English', ['Fantasy', 'Abenteuer', 'Epic Fantasy'])
    run(syn, dup, th, um, de_en, de_de, jp, ab)
    assert flags(syn) == {'vocab:synonym'} and helper(syn, 'vocab:synonym') == 'genre_cleanup'
    assert 'dup:same_genre' in flags(dup)
    assert flags(th) == {'vocab:theme'} and F.error_flags(th)
    assert flags(um) == {'vocab:no_genre'}
    # 'Polizei': F622 added it to the cleanup's synonyms (was a GAP); 'Abenteuer' too
    assert flags(de_en) == {'lang:foreign_on_english'} and helper(de_en, 'lang:foreign_on_english') == 'genre_cleanup'
    assert flags(ab) == {'lang:foreign_on_english'} and helper(ab, 'lang:foreign_on_english') == 'genre_cleanup'
    assert flags(de_de) == {'lang:german_on_german'} and not F.error_flags(de_de)  # the cleanup keeps it on a German book: GAP, user decides
    assert flags(jp) == {'lang:non_latin'}


def test_english_names_shared_with_audible_de_are_no_german():
    ok = b(1, 'Horror', ['Horror', 'Thriller', 'Fantasy', 'Cyberpunk', 'Science Fiction'])
    run(ok)
    assert not {f for f in flags(ok) if f.startswith('lang:')}


def test_generic_next_to_specific_format_count_classics():
    ep = b(1, 'Epic', ['Fantasy', 'Epic', 'Epic Fantasy'])
    ln = b(2, 'LN', ['Fantasy', 'Light Novel', 'Manga', 'LitRPG'])
    many = b(3, 'Many', ['Fantasy', 'Epic Fantasy', 'LitRPG', 'Horror', 'Thriller', 'Young Adult', 'Humorous'])
    cl = b(4, 'Modern Classic', ['Classics', 'Fantasy', 'Epic Fantasy'], year='2015')
    old = b(5, 'Old Classic', ['Classics', 'Fantasy', 'Epic Fantasy'], year='1954')
    run(ep, ln, many, cl, old)
    assert flags(ep) == {'dup:generic_next_to_specific'} and helper(ep, 'dup:generic_next_to_specific') == 'genre_cleanup'
    assert 'dup:format_next_to_light_novel' in flags(ln)
    assert flags(many) == {'count:over_max'} and helper(many, 'count:over_max') == 'genre_cleanup'
    assert flags(cl) == {'rule:classics_modern'} and helper(cl, 'rule:classics_modern') == 'genre_series'
    assert not flags(old)


def test_user_drops_and_locks():
    u = b(1, 'Dropped', ['Fantasy', 'Young Adult', 'Epic Fantasy'])
    lk = b(2, 'Locked', ['Audiobook'], tags={'lock_genres'})
    run(u, lk, user_drops={f'{L}_1': ['youngadult']})
    assert 'rule:user_dropped' in flags(u) and F.error_flags(u)
    assert lk['locked'] and not flags(lk)


def test_against_audible_ladders():
    sf = [['Science Fiction & Fantasy', 'Science Fiction', 'Time Travel']]
    dis = b(1, 'One Day', ['Fantasy', 'Humorous', 'Dystopian'])
    lit = b(2, 'Bloodline', ['Fantasy', 'LitRPG', 'Epic Fantasy'])
    ya = b(3, 'Kill Order', ['Science Fiction', 'Young Adult', "Children's Audiobooks"])
    ad = b(4, 'Adult', ['Fantasy', 'Young Adult', 'Epic Fantasy'])
    lads = {f'{L}_1': sf, f'{L}_2': [['Science Fiction & Fantasy', 'Science Fiction', 'Cyberpunk']],
            f'{L}_3': [['Teen & Young Adult', 'Science Fiction & Fantasy', 'Science Fiction', 'Dystopian']],
            f'{L}_4': [['Science Fiction & Fantasy', 'Fantasy', 'Epic']]}
    run(dis, lit, ya, ad, ladders=lads, series_drops={f'{L}_1': ['sciencefiction']})
    assert 'vs_audible:main_disjoint' in flags(dis) and F.error_flags(dis)
    assert 'blocked by the drop lists' in next(f['note'] for f in dis['flags'] if f['flag'] == 'vs_audible:main_disjoint')
    assert 'vs_audible:litrpg_standin' in flags(lit) and 'vs_audible:main_disjoint' not in flags(lit)
    assert 'rule:children_next_to_ya_root' in flags(ya)
    # F626 (user 2026-12-08): an audience genre the ladders do not name goes - an error the series task's rebuild fixes
    assert 'rule:audience_unsupported' in flags(ad) and [f for f in F.error_flags(ad) if f['flag'] == 'rule:audience_unsupported']
    assert helper(ad, 'rule:audience_unsupported') == 'genre_series'


def test_series_consistency():
    vols = [b(10 + i, f'Vol {i}', ['Science Fiction', 'Space Opera', 'Military Science Fiction'], series=[{'name': 'Saga', 'sequence': str(i)}])
            for i in range(1, 5)]
    odd = b(20, 'Vol 5', ['Fantasy', 'Epic Fantasy'], series=[{'name': 'Saga', 'sequence': '5'}])
    run(*vols, odd)
    big = b(21, 'Vol 6', ['Fantasy', 'Science Fiction', 'Space Opera'], series=[{'name': 'Saga', 'sequence': '6'}])
    run(*vols, big)
    assert 'series:no_overlap' in flags(odd)
    assert 'series:big_genre_outlier' in flags(big) and not F.error_flags(big)
    assert not any(flags(v) for v in vols)


def test_adapter_contract_fields():
    e = b(1, 'Empty', [], series=[{'name': 'S', 'sequence': '1'}])
    run(e)
    f = F.error_flags(e)[0]
    assert set(f) >= {'flag', 'helper', 'note', 'genre'} and F.JUDGEMENT[f['flag']][0] == 'error'
