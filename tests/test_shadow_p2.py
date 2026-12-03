"""Shadow test 2026-12-03 (user: ABS stops reading the audio file tags - no tags at all): genres / tags of a folder-only book.
F420 LitRPG / Light Novel hint genres, F421 Hardcover's LitRPG votes, F422 series fill with one vote, F423 single-step Audible ladders,
F424 books without any genre + Audible.de audience roots, F425 no 'Magic' tag, F426 is_light_novel from its evidence."""
import os, sys, tempfile
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()  # F361: tests set it unconditionally (the image sets /config)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S
import abs_ratings as A

L = lambda *ls: [x.split(' > ') for x in ls]
SRC = open(A.__file__, encoding='utf-8').read()
STANDIN = L('Science Fiction & Fantasy > Fantasy > Epic', 'Science Fiction & Fantasy > Science Fiction > Cyberpunk')


def test_litrpg_from_audible_text():
    """F420: 'A LitRPG Adventure' in Audible's subtitle / 'GameLit' in the summary; the stand-in Science Fiction then goes."""
    assert S.genre_hints(['Defiance of the Fall 4', 'A LitRPG Adventure']) == ['LitRPG']
    assert S.genre_hints(['Dungeon World 3'], 'Contains litRPG/gamelit elements such as statistics') == ['LitRPG']
    assert S.genre_hints(['The Way of Kings'], 'Roshar is a world of stone and storms.') == []
    assert S.genre_hints(['Literary Fiction'], 'he lit up the room; an RPG fan') == []  # whole words only
    g = S.rebuild_genres(S.genre_hints(['Chains', 'A LitRPG Adventure']), STANDIN)
    assert g == ['Fantasy', 'Epic Fantasy', 'LitRPG'], g  # HEAD: Fantasy + Science Fiction + Cyberpunk for a folder-only import


def test_litrpg_from_hardcover_votes():
    """F421: LitRPG + GameLit votes summed >= 2; exactly 1 only with a second hint (stand-in ladders next to Fantasy, text, series)."""
    assert S.hint_votes([('LitRPG', 28), ('GameLit', 7), ('Fantasy', 40)]) == {'LitRPG': 35}
    assert S.hint_votes([('LitRPG (Literary Role-Playing Game)', 1), ('sci-fi; gamelit', 1)]) == {'LitRPG': 2}
    assert S.genre_hints(hc={'LitRPG': 2}) == ['LitRPG']
    assert S.genre_hints(hc={'LitRPG': 1}) == []  # one vote alone (The Perfect Run's 'litrpg' 1 without its 'gamelit' 1)
    assert S.genre_hints(hc={'LitRPG': 1}, ladders=STANDIN) == ['LitRPG']
    assert S.genre_hints(hc={'LitRPG': 1}, series={'litrpg'}) == ['LitRPG']
    assert S.genre_hints(hc={'LitRPG': 1}, ladders=L('Science Fiction & Fantasy > Science Fiction > Cyberpunk')) == []  # no Fantasy
    assert S.genre_hints(hc={'LitRPG': 0, 'Fantasy': 30}) == []  # Cradle / Mistborn
    gv = {'Fantasy': 3, 'Science Fiction': 1, 'LitRPG': 6}  # the cache's 'gv' keeps the votes for the next run (book step + series task)
    g = S.rebuild_genres([], STANDIN, hc=gv)
    assert g == ['LitRPG', 'Fantasy', 'Epic Fantasy'] or sorted(g) == sorted(['Fantasy', 'Epic Fantasy', 'LitRPG']), g
    assert S.rebuild_genres(g, STANDIN, hc=gv) == g  # idempotent
    assert 'LitRPG' not in S.rebuild_genres([], STANDIN, extra_drop={'litrpg'}, hc=gv)  # removed by you: never back
    assert "gv_.update({g_: n_ for g_, n_ in _hv3(hc_data.get('genre_votes')).items() if n_})" in SRC
    assert "hint2_ = [g_ for g_ in _gh2(hc=hv2_, ladders=lads2_, cur=base2_)" in SRC


def test_hint_genre_not_cut_at_genre_max():
    """F420: a hint genre is never the one cut off at GENRE_MAX (the order stays)."""
    lads = L('Science Fiction & Fantasy > Fantasy > Epic', 'Science Fiction & Fantasy > Fantasy > Historical', 'Science Fiction & Fantasy > Fantasy > Military',
             'Science Fiction & Fantasy > Fantasy > Dark Fantasy', 'Science Fiction & Fantasy > Fantasy > Sword & Sorcery', 'Science Fiction & Fantasy > Fantasy > Paranormal & Urban > Urban')
    g = S.rebuild_genres(['LitRPG'], lads, 6)
    assert len(g) == 6 and 'LitRPG' in g and g[0] == 'Fantasy', g


def test_series_fill_one_vote_and_one_volume():
    """F422: LitRPG from ONE other volume when Hardcover's readers vote it once for this book (the majority rule needed 3 of 5)."""
    rec = lambda i, g: {'id': str(i), 'lib': 'L', 'title': f'b{i}', 'genres': g, 'tags': set(), 'series': [{'name': 'S'}]}
    def run(hc):
        rs = [rec(1, ['Fantasy', 'Epic Fantasy', 'LitRPG'])] + [rec(i, ['Fantasy', 'Epic Fantasy']) for i in range(2, 7)]
        ctx = {'abs_update': lambda *a, **k: True, 'dry_run': True, 'genre_max': 6, 'genre_ladders': {}, 'genre_drops': {}, 'genre_hc': hc}
        S.series_genre_fill(ctx, rs)
        return rs
    rs = run({'L_6': {'Fantasy': 4, 'Science Fiction': 0, 'LitRPG': 1}})
    assert 'LitRPG' in rs[5]['genres'] and 'LitRPG' not in rs[4]['genres'], [r['genres'] for r in rs]
    assert not any('LitRPG' in r['genres'] for r in run({})[1:])  # no vote: the majority rule as before


def test_single_step_ladder_gives_its_genre():
    """F423: 'Comedy & Humor > Literature & Fiction > Satire' - the leaf is the only real step (Discworld lost Satire); it only fills free
    places of an existing list; never a theme / generic / topic / 'Genre Fiction > Urban'."""
    lads = L('Science Fiction & Fantasy > Fantasy > Humorous', 'Comedy & Humor > Literature & Fiction > Satire')
    assert 'Satire' in S.genres_from_audible(lads)[1]
    assert S.rebuild_genres([], lads) == ['Fantasy', 'Humorous', 'Satire'] or 'Satire' in S.rebuild_genres([], lads)
    full = ['Fantasy', 'Humorous', 'Epic Fantasy', 'Dark Fantasy', 'Sword & Sorcery', 'Thriller']
    assert 'Satire' not in S.rebuild_genres(full, lads) and 'Thriller' in S.rebuild_genres(full, lads)  # own genres first
    for lad in ('Literature & Fiction > Genre Fiction > Coming of Age', 'Literature & Fiction > Action & Adventure', 'Literature & Fiction > World Literature',
                'Literature & Fiction > Genre Fiction > Urban', "Children's Audiobooks > Fairy Tales, Folk Tales & Myths", 'Teen & Young Adult > Literature & Fiction'):
        assert S.single_step_genre(lad.split(' > ')) is None, lad
    assert S.single_step_genre('Literature & Fiction > Genre Fiction > Sagas'.split(' > ')) == 'Sagas'


def test_no_genre_book_and_german_roots():
    """F424: a new import has NO genre: Audible's category names also for an empty list; Audible.de's audience roots."""
    assert S.rebuild_genres([], L('Jugendliche & Heranwachsende > Science Fiction & Fantasy')) == ['Young Adult']  # German Eragon
    lads = L('Kinder-Hörbücher > Literature & Fiction', 'Science Fiction & Fantasy > Fantasy > Epic')
    assert "Children's Audiobooks" not in S.rebuild_genres([], lads)  # F316: bare next to a real ladder = no audience
    assert S.rebuild_genres([], L("Children's Audiobooks > Science Fiction & Fantasy")) == ["Children's Audiobooks"]  # alone: better than none
    assert "Children's Audiobooks" in S.rebuild_genres([], L('Kinder-Hörbücher > Action & Adventure'))
    assert S.rebuild_genres([], L('Education & Learning > Writing & Publishing')) == ['Education & Learning']  # On Writing, empty
    assert S.rebuild_genres(['Audiobook'], L('Education & Learning > Writing & Publishing')) == ['Education & Learning']  # F54 unchanged


def test_magic_is_no_tag():
    """F425 (user 2026-12-03): 'Magic' removed everywhere and never set again - by the journaled tag task; still no genre."""
    r = {'id': '1', 'lib': 'L', 'title': 'T', 'path': 'A/T', 'series': [], 'genres': ['Fantasy'], 'narrators': ['A B'], 'subtitle': '',
         'tags': set(), 'media_tags': ['Magic', 'Dragons', 'Favorite'], 'description': '', '_themes': {'Magic', 'Dragons'}}
    got = {}
    ctx = {'dry_run': True, 'abs_update': lambda iid, key, title, upd, old, src, tags=None, old_tags=None, **kw: got.__setitem__(iid, (src, tags)) or True}
    S.manage_tags(ctx, [r])
    assert got['1'] == ('tag_cleanup', ['Dragons', 'Favorite']), got
    assert S.canonical_genre('Magic') is None and S.tag_theme('Magic') is None and S.tag_theme('Dragons & Mythical Creatures') == 'Dragons'
    assert A.hc_fill_theme_tags([], [('Fantasy', 50), ('Magic', 40), ('Dragons', 20)]) == ['Dragons']
    rec = {'id': '2', 'lib': 'L', 'title': 'T', 'genres': ['Fantasy', 'Magic'], 'tags': set(), 'language': 'English', 'series': []}
    S.normalize_genres({'dry_run': True, 'abs_update': lambda *a, **k: True, 'genre_max': 6}, [rec])
    assert 'Magic' not in rec['_themes']


def test_light_novel_signals():
    """F420 / F426: Light Novel from 'light novel' in the text, a light-novel publisher (Yen only with a volume number), Hardcover votes."""
    assert S.genre_hints(['Berserk of Gluttony (Light Novel), Vol. 1']) == ['Light Novel']
    assert S.genre_hints(['Mushoku Tensei, Vol. 18'], publisher='Seven Seas Entertainment, Seven Seas Siren') == ['Light Novel']
    assert S.genre_hints(['The Saga of Tanya the Evil, Vol. 3'], publisher='Yen Audio') == ['Light Novel']
    assert S.genre_hints(['The Miracles of the Namiya General Store'], publisher='Yen Audio') == []  # Yen's general fiction
    assert S.genre_hints(['Sword Art Online 3: Fairy Dance'], publisher='Yen Audio', numbered=True) == ['Light Novel']  # a volume of an Audible series
    assert S.genre_hints(['Mistborn'], publisher='Tantor Media') == []
    assert A.is_light_novel(['Light Novel']) and not A.is_light_novel(['Fantasy'])  # F131 unchanged
    assert A.is_light_novel(['Fantasy'], {'genre_votes': [('Light Novel', 3), ('Fantasy', 9)]})
    assert not A.is_light_novel(['Fantasy'], {'genre_votes': [('Light Novel', 1)]})
    assert A.is_light_novel([], publisher='J-Novel Club') and A.is_light_novel([], titles=['Spice and Wolf (Light Novel)'])


def test_book_step_uses_the_hints():
    """F420: the book step joins the hint genres before Audible's rebuild (and next to genres the series task set last)."""
    assert "cur_h_ = hint_g_ + list(current_genres)" in SRC
    assert "rebuilt_ = _rg(cur_h_, lads_," in SRC and "m_, sp_, drop_ = _gfa(lads_, cur_h_, hcv_)" in SRC
    assert "abs_updates['genres'] = [x for x in hint_g_ if _gk(x) in {_gk(y) for y in rebuilt_}] + list(current_genres)" in SRC
    assert "from abs_series import tag_theme as _tt  # F425: not 'Magic'" in SRC


def test_both_hint_genres_survive_the_cut():
    """F427 (round 35): LitRPG AND Light Novel stay when the list is full (Spice and Wolf ladders)"""
    import abs_series as S
    L = [['Science Fiction & Fantasy', 'Fantasy', 'Historical'], ['Teen & Young Adult', 'Literature & Fiction'],
         ['Teen & Young Adult', 'Romance', 'Science Fiction & Fantasy', 'Fantasy']]
    g = S.rebuild_genres(['LitRPG', 'Light Novel'], L, 6)
    assert 'LitRPG' in g and 'Light Novel' in g and len(g) <= 6, g
    assert S.rebuild_genres(g, L, 6) == g  # stable
