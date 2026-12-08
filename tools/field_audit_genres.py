#!/usr/bin/env python3
"""OFFLINE genre audit of the main library (field loop 'genres', 2026-12-08).

Read-only, no network. Flags every suspicious genre entry and groups them by pattern, so one rule per group can be built.
For every flag it also says whether one of the script's own helpers would already fix it - a flag no helper covers is a GAP.
Helper coverage: the series task's genre passes run DRY on a copy of the books, in the task's order and with the live run's inputs:
  'genre_cleanup' = abs_series.normalize_genres (glued lists split, 'Audiobook' / 'General' out, one spelling per genre, synonyms,
      umbrellas / themes / origin names out, foreign names on English books out, Epic / Historical / Military next to their X, no Manga
      next to Light Novel, GENRE_MAX, single-book genres);
  'genre_series'  = abs_series.series_genre_fill afterwards (series check, fill from the series' majority, the book step's
      rebuild_genres on every book with stored Audible ladders, Classics cutoff) - so the book step's Audible rebuild is covered for
      books whose ladders are stored (genre_ladders.json); books without ladders need a live Audible match (not offline).
A flag counts as covered when the simulated result no longer has the flagged genre (or no longer has the flagged problem).

Inputs from the DB copy: books.genres (JSON list), tags (= locks), language, publishedYear; libraryItems; bookSeries / series.
From the abs_scripts dir: audible_genres.json (AUD_GENRES - every name that came from Audible), genre_ladders.json (Audible's category
ladders per book), genre_drops.json (genres Audible shows as off-genre), genre_series_drops.json (the series check's drops + 'hcfix|'
marks), user_drops.json (genres the user removed on the review list), hardcover_cache.json ('gv' = Hardcover's genre votes).

User rules (genres, CLAUDE.md + code): GENRE_MAX 6 (settings, user 2026-11-15); GENRE_LANGUAGE 'en' = English genre names (audible.de
names are translated, foreign names on English books go); one name per genre (_GENRE_SYN, no '&' names except established ones like
'Sword & Sorcery'); umbrellas (Science Fiction & Fantasy, Literature & Fiction, Fiction), origin / format names (German literature,
Novella) and placeholders ('Audiobook', 'General') are no genres; themes are TAGS, not genres (_THEME_TAG); 'Epic' next to 'Epic
Fantasy' goes (same for Historical / Military next to their X); no Manga / Graphic Novel next to Light Novel; 'Classics' only for
books first published before 2000 (F87); a genre the user removed never comes back (F128); an audience genre (Young Adult /
Children's / New adult) only when the book's own Audible ladders name it (F366; F626 user 2026-12-08: elsewhere it goes); Fantasy is never dropped when Audible names it, an off-genre
Science Fiction goes (genre rework 2026-11-16).

Args (or env): --db COPY of absdatabase.sqlite (a slim copy is enough), --data abs_scripts dir, --out dir -> genres_audit.json + .md,
--lib library id (default: main library).
  python tools/field_audit_genres.py --db /w/slim.sqlite --data /d --out tests/private/field_audit
"""
import argparse, copy, json, os, re, sqlite3, sys
from collections import defaultdict, Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/cfg')
import abs_ratings as A  # noqa: E402
import abs_series as B  # noqa: E402

MAIN_LIB = '114068f9-142d-4524-b0ef-a349354b5f88'
GENRE_LOCKS = {'lock_genres', 'lock_all', 'lock_metadata'}
GENRE_MAX = A.GENRE_MAX or 6
gk = B.genre_key
# normalize_genres' placeholder list (F405) - no genres at all
PLACEHOLDER_KEYS = {gk(x) for x in ('audiobook', 'audiobooks', 'hörbuch', 'hörbücher', 'general', 'unknown', 'books', 'genre', 'ebooks', 'ebook',
                                    'e-books', 'kindle', 'audible', 'audiobb')}
# whole names with a comma / slash that are ONE genre (imp3.py 'glued genre' check + Audible's own category names)
WHOLE_NAMES = {gk(x) for x in ('Mystery, Thriller & Suspense', 'Movie, TV & Video Game Tie-Ins', 'Politics & Social Sciences',
                               'Fairy Tales, Folk Tales & Myths', 'Words, Language & Grammar', 'Relationships, Parenting & Personal Development')}
RE_GLUE = re.compile(r'\s*;\s*|\s*\|\s*|\s*/\s*|,\s*|(?<=\S):(?=\S)')
# German genre words (GENRE_LANGUAGE 'en': audible.de names are translated - a German name is left over from file tags / an old run)
RE_GERMAN = re.compile(r"(?i)(?:\b(?:polizei\w*|spionage|politik|krimis?\b|kriminal\w*|abenteuer|romane?\b|geschicht\w*|kinder\w*|jugend\w*|liebes\w*|"
                       r"erotik|märchen|sagen\b|sachbuch|belletristik|literatur\b|zeitgenöss\w*|historisch\w*|militär\w*|dystopien|außerirdisch\w*|"
                       r"erstkontakt|zeitreisen|drachen|fabelwesen|wissenschaft\w*|hörspiel\w*|ratgeber|klassiker|psychothriller|heranwachsende|"
                       r"übernatürlich\w*|grusel\w*|humorvoll\w*|epische|magie\b|schwerter|erzählung\w*|unterhaltung)|ä|ö|ü|ß)")
BIG = ('fantasy', 'sciencefiction')

# my judgement per group - 'error' = likely real errors, 'check' = mixed / user decides, 'fine' = probably fine (informational)
JUDGEMENT = {
    'empty:no_genres': ('error', 'no genre at all (the book step / series fill never leave a book empty)'),
    'placeholder:only': ('error', "only a placeholder ('Audiobook', 'General', 'Unknown') - no real genre"),
    'placeholder:next_to_genres': ('error', "a placeholder ('Audiobook', 'General') next to real genres (F54 / F405)"),
    'glued:list': ('error', "several genres glued into one entry ('Fantasy, Horror', 'Fantasy/Sci-Fi', 'A; B') - the import check's 'glued genre'"),
    'glued:ampersand': ('check', "'X & Y' that is no known genre name and both halves are genres ('Fantasy & Horror')"),
    'lang:non_latin': ('error', "a genre in another script ('歴史') - normalize_genres drops it on English / German books"),
    'lang:foreign_on_english': ('error', "a foreign genre name on an English book ('Polizei', 'Acción y aventura') - GENRE_LANGUAGE en"),
    'lang:german_on_german': ('check', "a German genre name on a German book - GENRE_LANGUAGE 'en' translates audible.de names, the cleanup keeps it"),
    'vocab:no_genre': ('error', "a name the code says is no genre (umbrella 'Science Fiction & Fantasy', origin 'German literature', 'Fiction')"),
    'vocab:theme': ('error', "a theme as genre ('Dragons', 'Time Travel', 'Cozy') - themes are tags (_THEME_TAG)"),
    'vocab:synonym': ('error', "another spelling of a genre ('Sci-Fi', 'Action & Adventure', 'Humor') - one name per genre (_GENRE_SYN)"),
    'vocab:topic': ('error', "a non-fiction root / topic node as genre ('Education & Learning', 'Animals') - F316"),
    'vocab:topic_nonfiction': ('fine', "a non-fiction category on a book without any fiction genre (F54: On Writing keeps Audible's names)"),
    'vocab:unknown_rare': ('check', 'a name neither Audible (audible_genres.json) nor the synonym table knows, on at most 3 library books'),
    'vocab:unknown_common': ('fine', "a name only the library / Hardcover uses (4+ books: 'High Fantasy', 'Isekai') - the code keeps it"),
    'vocab:single_book': ('check', 'a genre only this book has (the cleanup drops it when >= 3 others stay and it is no Audible name)'),
    'dup:same_genre': ('error', "the same genre twice in one list (spelling / case / synonym: 'Sci-Fi' + 'Science Fiction')"),
    'dup:generic_next_to_specific': ('error', "'Epic' next to 'Epic Fantasy', 'Historical' next to 'Historical Fiction', 'Military' next to 'Military X'"),
    'dup:format_next_to_light_novel': ('error', "'Manga' / 'Graphic Novel' next to 'Light Novel' (user 2026-11-16)"),
    'count:over_max': ('error', f'more than GENRE_MAX ({GENRE_MAX}) genres'),
    'rule:classics_modern': ('error', "'Classics' on a book first published in 2000 or later (F87)"),
    'rule:user_dropped': ('error', 'a genre you removed on the review list is back (user_drops.json, F128)'),
    'rule:series_dropped': ('check', "a genre the series check removed (genre_series_drops.json) is on the book again"),
    'rule:audible_off_genre': ('check', "a genre Audible shows as off-genre for this book (genre_drops.json)"),
    'rule:subgenre_without_main': ('check', "a fantasy / SF sub-genre without its main genre ('Space Opera' without Science Fiction)"),
    'rule:children_next_to_ya_root': ('error', "Children's Audiobooks while Audible files the book under its Teen & Young Adult root - the narrower audience is the book's (F474)"),
    'rule:children_unsupported': ('error', "Children's Audiobooks while the book's own Audible ladders name no Children's root (F366: old file tags / series fill; F626 user 2026-12-08: it goes)"),
    'rule:audience_unsupported': ('error', "Young Adult / New adult while the book's own Audible ladders name no such audience (F366; F626 user 2026-12-08: it goes)"),
    'vs_audible:main_disjoint': ('error', "the book's main genres share nothing with Audible's main genres for the product (stored ladders)"),
    'vs_audible:main_missing': ('check', 'no main genre on the book, Audible names one'),
    'vs_audible:off_genre_main': ('check', "a main genre Audible's ladders show as off-genre (Science Fiction next to strong Fantasy)"),
    'vs_audible:litrpg_standin': ('fine', "a LitRPG book filed by Audible only under Science Fiction with stand-in leaves (Adventure, Cyberpunk, First Contact, "
                                         "Post-Apocalyptic, Steampunk) - the code keeps Fantasy (genre rework 2026-11-16, Second Chance Swordsman)"),
    'vs_audible:hcfix': ('fine', "Audible's only main genre was replaced by Hardcover's readers' (F464 'hcfix' mark)"),
    'series:no_overlap': ('check', 'a volume shares no genre with any other volume of its series (2+ others)'),
    'series:big_genre_outlier': ('check', 'Fantasy / Science Fiction of a volume differs from ALL other volumes (3+, all agree)'),
    'sim:pipeline_changes': ('fine', 'the series task (DRY) would change the genres, no other flag (order / fill)'),
}


# ---------------------------------------------------------------- helpers
def load_json(path, default):
    try:
        with open(path, encoding='utf-8') as fh: return json.load(fh)
    except Exception: return default


def load_json_str(s):
    try:
        v = json.loads(s) if s else []
        return [x if isinstance(x, str) else str(x) for x in v] if isinstance(v, list) else []
    except Exception: return []


def is_latin(s): return B.is_latin(s) if hasattr(B, 'is_latin') else all(ord(c) < 0x250 or not c.isalpha() for c in s)


def known_keys(side):
    """Genre names known without the library: Audible's names, the synonym table, themes, umbrellas."""
    k = {gk(x) for x in side.get('aud_genres') or ()} | set(B._GENRE_CANON) | set(B._THEME_KEYS) | set(B._GENRE_SYN_KEYS) \
        | {gk(x) for x in B.UMBRELLA_NODES} | WHOLE_NAMES
    k.discard('')
    return k


def ladders_of(side, key):
    v = (side.get('ladders') or {}).get(key)
    v = v.get('ladders') if isinstance(v, dict) else v
    return [l for l in v or [] if isinstance(l, list) and l]


def german_name(g, known=()):
    """A German genre word (RE_GERMAN) or an audible.de category name that is no English name too ('Krimis', not 'Thriller' / 'Horror')."""
    return bool(RE_GERMAN.search(g)) or gk(g) in {gk(k) for k in A.GENRE_MAP_DE} - set(known) - {gk(v) for v in A.GENRE_MAP_DE.values()}


# Audible's science-fiction leaves that say nothing on a LitRPG book (LITRPG_SF_PROXIES + WEAK_SF_LEAVES + the generic / stand-in leaves)
STANDIN_SF_LEAVES = B.LITRPG_SF_PROXIES | B.WEAK_SF_LEAVES | {gk(x) for x in ('Adventure', 'Action & Adventure', 'First Contact', 'Space Exploration',
                                                                            'Genetic Engineering', 'Time Travel', 'Post-Apocalyptic')}


def litrpg_standin(lads, keys):
    """A LitRPG / Light Novel book whose Audible science-fiction ladders have only stand-in leaves (or none) - Fantasy stays (code rule)."""
    if not ({'litrpg', 'lightnovel'} & set(keys)): return False
    for l in lads:
        core = B._core(l)
        if not core or gk(B.canonical_genre(core[0]) or core[0]) != 'sciencefiction': continue
        if len(core) >= 2 and gk(core[-1]) not in STANDIN_SF_LEAVES and gk(B.canonical_genre(core[-1]) or '') not in STANDIN_SF_LEAVES: return False
    return True


# ---------------------------------------------------------------- input
def load_books(con, lib, data_dir):
    """All books of library `lib` (DB COPY) -> (books, skipped, side)."""
    con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT li.id AS item_id, li.relPath, li.isMissing, b.id AS book_id, b.title, b.language, b.tags, b.genres, b.publishedYear
                          FROM libraryItems li JOIN books b ON b.id = li.mediaId WHERE li.libraryId = ? AND li.mediaType = 'book'""", (lib,)).fetchall()
    series_of = defaultdict(list)
    try:
        for r in con.execute("SELECT bs.bookId, bs.sequence, s.name FROM bookSeries bs JOIN series s ON s.id = bs.seriesId"):
            series_of[r['bookId']].append({'name': r['name'], 'sequence': r['sequence']})
    except sqlite3.Error: pass
    books, skipped = [], Counter()
    for r in rows:
        if r['isMissing']: skipped['missing'] += 1; continue
        try: tags = set(json.loads(r['tags'] or '[]'))
        except Exception: tags = set()
        books.append(make_book(f"{lib}_{r['item_id']}", r['title'] or '', load_json_str(r['genres']), language=r['language'] or '', tags=tags,
                               series=series_of.get(r['book_id'], []), year=r['publishedYear'], rel=r['relPath'] or ''))
    hc = load_json(os.path.join(data_dir, 'hardcover_cache.json'), {})
    ud = load_json(os.path.join(data_dir, 'user_drops.json'), {})
    side = {'aud_genres': set((load_json(os.path.join(data_dir, 'audible_genres.json'), {}) or {}).get('genres') or []),
            'ladders': load_json(os.path.join(data_dir, 'genre_ladders.json'), {}),
            'drops': load_json(os.path.join(data_dir, 'genre_drops.json'), {}),
            'series_drops': load_json(os.path.join(data_dir, 'genre_series_drops.json'), {}),
            'user_drops': {k: v.get('genres') for k, v in ud.items() if isinstance(v, dict) and v.get('genres')},
            'hc': {k: v['gv'] for k, v in hc.items() if isinstance(v, dict) and v.get('gv')}}
    return books, skipped, side


def make_book(key, title, genres, language='English', tags=(), series=(), year=None, rel=''):
    """A book dict like load_books builds (also for synthetic test rows)."""
    return dict(key=key, item_id=key.split('_', 1)[-1], title=title, genres=list(genres or []), language=language, tags=set(tags),
                series=[s if isinstance(s, dict) else {'name': s, 'sequence': None} for s in series or []], year=year, rel=rel)


def side_defaults(side=None):
    s = {'aud_genres': set(), 'ladders': {}, 'drops': {}, 'series_drops': {}, 'user_drops': {}, 'hc': {}}
    s.update(side or {})
    return s


# ---------------------------------------------------------------- helper coverage (the series task's genre passes, DRY)
def helper_runs(books, side):
    """normalize_genres -> series_genre_fill DRY on copies -> {key: {'genre_cleanup': list, 'genre_series': list}} (the list after each)."""
    recs = [{'id': bk['item_id'], 'lib': bk['key'].split('_', 1)[0], 'title': bk['title'], 'genres': list(bk['genres']), 'tags': B.expand_locks(set(bk['tags'])),
             'language': bk['language'], 'series': [{'name': x['name'], 'sequence': x.get('sequence')} for x in bk['series']], 'year': bk['year'],
             'media_tags': [], 'narrators': [], 'path': bk['rel'], 'description': ''} for bk in books]
    out = defaultdict(dict)
    cur = {'h': None}

    def upd(iid, key, title, u, old, src, *a, **k):
        if 'genres' in u: out[key][cur['h']] = list(u['genres'])
        return True
    ctx = {'abs_update': upd, 'dry_run': True, 'genre_max': GENRE_MAX, 'audible_genres': set(side.get('aud_genres') or ()),
           'genre_ladders': copy.deepcopy(side.get('ladders') or {}), 'genre_drops': copy.deepcopy(side.get('drops') or {}),
           'genre_series_drops': copy.deepcopy(side.get('series_drops') or {}), 'user_genre_drops': copy.deepcopy(side.get('user_drops') or {}),
           'genre_hc': copy.deepcopy(side.get('hc') or {})}
    import logging; logging.disable(logging.CRITICAL)
    try:
        for name, fn in (('genre_cleanup', B.normalize_genres), ('genre_series', B.series_genre_fill)):
            cur['h'] = name
            try: fn(ctx, recs)
            except Exception as e: out['_errors'][name] = f'{type(e).__name__}: {e}'
    finally: logging.disable(logging.NOTSET)
    return out


# ---------------------------------------------------------------- audit
def audit(books, side=None):
    """Flags every book in place (bk['flags'], bk['locked'], bk['sim']) -> {group: [(book, flag)]}."""
    side = side_defaults(side)
    groups = defaultdict(list)
    known = known_keys(side)
    sim = helper_runs(books, side)
    lib_cnt = Counter(gk(g) for bk in books for g in dict.fromkeys(bk['genres']) if isinstance(g, str))
    aud_keys = {gk(x) for x in side['aud_genres']}
    topic_keys = {gk(x) for x in B.NF_ROOTS | B.TOPIC_PARENTS}
    eng = known | B.MAIN_GENRES | B.FANTASY_SUBGENRES | B.SF_SUBGENRES  # English names an audible.de key may share ('Thriller', 'Horror')

    def final(bk):
        s = sim.get(bk['key']) or {}
        return s.get('genre_series', s.get('genre_cleanup'))

    def hlp(bk, gone=None, test=None):
        """Which simulated pass fixes it: gone = genre whose key must be absent; test = callable(list) -> True when fixed."""
        s = sim.get(bk['key']) or {}
        c = s.get('genre_cleanup')
        f = s.get('genre_series', c)
        ok = lambda lst: (gone is not None and gk(gone) not in {gk(x) for x in lst if isinstance(x, str)}) or (test is not None and test(lst))
        if f is None or not ok(f): return None  # the series task leaves it (or adds it back)
        return 'genre_cleanup' if c is not None and ok(c) else 'genre_series'

    def flag(bk, name, helper=None, note='', genre=''):
        if bk['locked']: return
        if any(x['flag'] == name and x['genre'] == genre for x in bk['flags']): return
        f = {'flag': name, 'helper': helper, 'note': note, 'genre': genre}
        bk['flags'].append(f); groups[name].append((bk, f))

    for bk in books:
        bk['flags'] = []
        bk['locked'] = bool(B.expand_locks(set(bk['tags'])) & GENRE_LOCKS)
        bk['sim'] = final(bk)

    for bk in books:
        gs = [g for g in bk['genres'] if isinstance(g, str)]
        lang = str(bk['language'] or '').strip().lower()
        en = lang in ('english', 'eng', 'en')
        de = lang in ('german', 'deu', 'ger', 'de')
        key = bk['key']
        real = [g for g in gs if g.strip() and gk(g) not in PLACEHOLDER_KEYS]

        # 1. empty / placeholders
        if not [g for g in gs if g.strip()]:
            flag(bk, 'empty:no_genres', hlp(bk, test=lambda l: bool(l)), 'no genres'); continue
        if not real:
            flag(bk, 'placeholder:only', hlp(bk, test=lambda l: not any(gk(x) in PLACEHOLDER_KEYS for x in l)), repr(gs), gs[0])
        for g in gs:
            if gk(g) in PLACEHOLDER_KEYS and real: flag(bk, 'placeholder:next_to_genres', hlp(bk, gone=g), repr(g), g)

        # 2. per entry: one group per genre, in this order
        for g in real:
            k = gk(g)
            parts = [p for p in RE_GLUE.split(g) if p.strip()]
            if len(parts) >= 2 and k not in WHOLE_NAMES and k not in known:
                flag(bk, 'glued:list', hlp(bk, gone=g), f"{g!r} -> {parts}", g); continue
            if not is_latin(g):
                flag(bk, 'lang:non_latin', hlp(bk, gone=g), repr(g), g); continue
            if (en and (B._FOREIGN_GENRE.search(g) or german_name(g, eng))) or (not en and not de and german_name(g, eng)):
                flag(bk, 'lang:foreign_on_english', hlp(bk, gone=g), f"{g!r} on a {bk['language'] or '?'} book", g); continue
            if de and german_name(g, eng):
                flag(bk, 'lang:german_on_german', hlp(bk, gone=g), repr(g), g); continue
            if ' & ' in g and k not in known:
                a_, b_ = g.split(' & ', 1)
                if (gk(a_) in known or lib_cnt.get(gk(a_))) and (gk(b_) in known or lib_cnt.get(gk(b_))):
                    flag(bk, 'glued:ampersand', hlp(bk, gone=g), repr(g), g); continue
            if B.theme_tag(g) is not None:
                flag(bk, 'vocab:theme', hlp(bk, gone=g), f"{g!r} -> tag {B.theme_tag(g)!r}", g); continue
            c = B.canonical_genre(g)
            if c is None:
                flag(bk, 'vocab:no_genre', hlp(bk, gone=g), repr(g), g); continue
            if c != g:
                flag(bk, 'vocab:synonym', hlp(bk, test=lambda l, g=g: g not in l), f"{g!r} -> {c!r}", g); continue
            if k in topic_keys:
                # F54: a non-fiction book (no fiction genre maps: On Writing) keeps Audible's category names - only an error on fiction
                fic_ = any(gk(B.canonical_genre(x) or x) in B.MAIN_GENRES | B.FANTASY_SUBGENRES | B.SF_SUBGENRES | set(B.HINT_KEYS) for x in real)
                flag(bk, 'vocab:topic' if fic_ else 'vocab:topic_nonfiction', hlp(bk, gone=g), repr(g), g); continue
            if k not in known:
                flag(bk, 'vocab:unknown_rare' if lib_cnt.get(k, 0) <= 3 else 'vocab:unknown_common', hlp(bk, gone=g), f"{g!r} ({lib_cnt.get(k, 0)} books)", g); continue
            if lib_cnt.get(k, 0) <= 1 and k not in aud_keys:
                flag(bk, 'vocab:single_book', hlp(bk, gone=g), repr(g), g)

        # 3. duplicates in one list
        seen = {}
        for g in real:
            c = B.canonical_genre(g) or g
            ck = gk(c)
            if ck in seen: flag(bk, 'dup:same_genre', hlp(bk, test=lambda l, ck=ck: sum(1 for x in l if gk(B.canonical_genre(x) or x) == ck) <= 1),
                                f"{seen[ck]!r} + {g!r}", g)
            else: seen[ck] = g
        keys = {gk(B.canonical_genre(g) or g) for g in real}
        for gen, specs in (('epic', {'epicfantasy'}), ('historical', {'historicalfiction', 'historicalfantasy', 'historicalromance', 'historicalmystery',
                                                                        'historicalthriller'}), ('military', {'militaryfantasy', 'militarysciencefiction'})):
            if gen in keys and keys & specs:
                g_ = next(g for g in real if gk(B.canonical_genre(g) or g) == gen)
                flag(bk, 'dup:generic_next_to_specific', hlp(bk, gone=g_), f"{g_!r} next to {sorted(keys & specs)}", g_)
        if 'lightnovel' in keys and keys & B.FORMAT_GENRES:
            for g in real:
                if gk(B.canonical_genre(g) or g) in B.FORMAT_GENRES: flag(bk, 'dup:format_next_to_light_novel', hlp(bk, gone=g), f"{g!r} next to Light Novel", g)

        # 4. count
        if len(gs) > GENRE_MAX:
            flag(bk, 'count:over_max', hlp(bk, test=lambda l: len(l) <= GENRE_MAX), f"{len(gs)} genres: {gs}", str(len(gs)))

        # 5. the code's per-book rules
        if 'classics' in keys and B.modern_book(bk['year']):
            flag(bk, 'rule:classics_modern', hlp(bk, gone='Classics'), f"Classics, first published {bk['year']}", 'Classics')
        ud = {str(x).lower() for x in side['user_drops'].get(key) or ()}
        for g in real:
            if gk(g) in ud: flag(bk, 'rule:user_dropped', hlp(bk, gone=g), f"{g!r} removed by you", g)
        sd = {str(x).lower() for x in side['series_drops'].get(key) or ()}
        hcfix = {str(x).lower() for x in side['series_drops'].get(B.HCFIX_PREFIX + key) or ()}
        for g in real:
            if gk(g) in sd or gk(g) in hcfix: flag(bk, 'rule:series_dropped', hlp(bk, gone=g), f"{g!r} in genre_series_drops" + (' (hcfix)' if gk(g) in hcfix else ''), g)
        ad = {str(x).lower() for x in side['drops'].get(key) or ()}
        for g in real:
            if gk(g) in ad: flag(bk, 'rule:audible_off_genre', hlp(bk, gone=g), f"{g!r} in genre_drops", g)
        for g in real:
            k = gk(B.canonical_genre(g) or g)
            if (k in B.FANTASY_SUBGENRES and 'fantasy' not in keys) or (k in B.SF_SUBGENRES and 'sciencefiction' not in keys):
                flag(bk, 'rule:subgenre_without_main', hlp(bk, test=lambda l, k=k: k not in {gk(x) for x in l} or
                                                         ('fantasy' if k in B.FANTASY_SUBGENRES else 'sciencefiction') in {gk(x) for x in l}), repr(g), g)

        # 6. against Audible's stored ladders
        lads = ladders_of(side, key)
        if lads:
            top_ = {gk(B.GENRE_TOP.get(str(l[0]).strip(), '')) for l in lads} - {''}
            for g in real:
                k = gk(B.canonical_genre(g) or g)
                if k in B.AUDIENCE_GENRES and k not in top_ and gk(g) not in {gk(x) for l in lads for x in l}:
                    grp_ = ('rule:children_next_to_ya_root' if 'youngadult' in top_ else 'rule:children_unsupported') if k == 'childrensaudiobooks' \
                        else 'rule:audience_unsupported'
                    flag(bk, grp_, hlp(bk, gone=g), f"{g!r}; Audible ladders: {[' > '.join(l) for l in lads][:3]}", g)
            try: mains, spec, drop = B.genres_from_audible(lads, real, side['hc'].get(key))
            except Exception: mains, spec, drop = [], [], set()
            am = {gk(m) for m in mains} - {'classics'}  # 'Classics' is a shelf, no content genre (F87 decides it by the year)
            bm = keys & B.MAIN_GENRES
            lad_s = '; '.join(' > '.join(l) for l in lads)[:160]
            if side['series_drops'].get(B.HCFIX_PREFIX + key):
                flag(bk, 'vs_audible:hcfix', None, f"book {sorted(bm)}, Audible {sorted(am)}; {lad_s}")
            elif am and bm and not (am & bm) and litrpg_standin(lads, keys):
                flag(bk, 'vs_audible:litrpg_standin', None, f"book {sorted(bm)}, Audible {sorted(am)}; {lad_s}", ', '.join(sorted(bm)))
            elif am and bm and not (am & bm):
                blk_ = am & ({str(x).lower() for x in side['series_drops'].get(key) or ()} | {str(x).lower() for x in side['drops'].get(key) or ()}
                             | {str(x).lower() for x in side['user_drops'].get(key) or ()})
                flag(bk, 'vs_audible:main_disjoint', hlp(bk, test=lambda l: bool(am & {gk(x) for x in l})),
                     f"book {sorted(bm)}, Audible {sorted(am)}" + (f" (blocked by the drop lists: {sorted(blk_)})" if blk_ else '') + f"; {lad_s}",
                     ', '.join(sorted(bm)))
            elif am and not bm:
                flag(bk, 'vs_audible:main_missing', hlp(bk, test=lambda l: bool(B.MAIN_GENRES & {gk(x) for x in l})), f"Audible {sorted(am)}; {lad_s}")
            for k in bm & set(drop):
                g_ = next(g for g in real if gk(B.canonical_genre(g) or g) == k)
                flag(bk, 'vs_audible:off_genre_main', hlp(bk, gone=g_), f"{g_!r}: Audible's ladders make it off-genre; {lad_s}", g_)

    # 7. series consistency (per library series key, 2+ / 3+ other volumes)
    by_series = defaultdict(list)
    for bk in books:
        for s in bk['series']:
            if s.get('name'): by_series[B.series_key(s['name'])].append(bk)
    for sk, vols in by_series.items():
        vols = list({id(v): v for v in vols}.values())
        if len(vols) < 3: continue
        for bk in vols:
            others = [o for o in vols if o is not bk and o['genres']]
            if len(others) < 2 or not bk['genres']: continue
            mine = {gk(B.canonical_genre(g) or g) for g in bk['genres'] if isinstance(g, str)}
            oth = {gk(B.canonical_genre(g) or g) for o in others for g in o['genres'] if isinstance(g, str)}
            sname = next((s['name'] for s in bk['series'] if B.series_key(s['name']) == sk), sk)
            if not (mine & oth):
                maj = Counter(gk(g) for o in others for g in dict.fromkeys(o['genres']))
                flag(bk, 'series:no_overlap', hlp(bk, test=lambda l: bool({gk(x) for x in l} & oth)),
                     f"{sname}: {bk['genres']} vs the others' {[g for g, _ in maj.most_common(4)]}", sname)
                continue
            if len(others) >= 3:
                big_o = {frozenset(k for k in BIG if k in {gk(g) for g in o['genres']}) for o in others}
                big_m = frozenset(k for k in BIG if k in mine)
                if len(big_o) == 1 and next(iter(big_o)) and big_m != next(iter(big_o)):
                    want = next(iter(big_o))
                    flag(bk, 'series:big_genre_outlier', hlp(bk, test=lambda l, want=want: frozenset(k for k in BIG if k in {gk(x) for x in l}) == want),
                         f"{sname}: this {sorted(big_m) or '-'}, all {len(others)} others {sorted(want)}", sname)

    # 8. what the series task would still change (no other flag)
    for bk in books:
        if bk['locked'] or bk['flags'] or bk['sim'] is None: continue
        if sorted(gk(x) for x in bk['sim']) != sorted(gk(x) for x in bk['genres'] if isinstance(x, str)):
            flag(bk, 'sim:pipeline_changes', 'genre_series', f"{bk['genres']} -> {bk['sim']}")
    if sim.get('_errors'): groups['_errors'] = [({'title': k, 'key': '-', 'genres': []}, {'flag': '_errors', 'helper': None, 'note': v, 'genre': ''})
                                                 for k, v in sim['_errors'].items()]
    return groups


def error_flags(bk):
    """The book's flags of the 'Likely real errors' groups (JUDGEMENT 'error') - what the nightly audit reports."""
    return [f for f in bk.get('flags') or [] if JUDGEMENT.get(f['flag'], ('check', ''))[0] == 'error']


def run_audit(db_path, data_dir, lib=MAIN_LIB):
    if os.path.basename(db_path) == 'absdatabase.sqlite' and '/audiobookshelf/' in db_path: raise SystemExit('refusing to open the live DB - make a copy')
    con = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    try: books, skipped, side = load_books(con, lib, data_dir)
    finally: con.close()
    groups = audit(books, side)
    return books, skipped, groups


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--db', default=os.getenv('FA_DB'))
    ap.add_argument('--data', default=os.getenv('FA_DATA', '/mnt/user/appdata/audiobookshelf/abs_scripts'))
    ap.add_argument('--out', default=os.getenv('FA_OUT', 'tests/private/field_audit'))
    ap.add_argument('--lib', default=os.getenv('FA_LIB', MAIN_LIB))
    a = ap.parse_args()
    if not a.db: sys.exit('--db (a COPY of absdatabase.sqlite) is required')
    books, skipped, groups = run_audit(a.db, a.data, a.lib)
    os.makedirs(a.out, exist_ok=True)
    flagged = [{k: (sorted(v) if isinstance(v, set) else v) for k, v in bk.items() if k != 'tags'} for bk in books if bk['flags']]
    sim_n = sum(1 for b in books if not b['locked'] and b['sim'] is not None and sorted(map(gk, b['sim'])) != sorted(gk(x) for x in b['genres'] if isinstance(x, str)))
    with open(os.path.join(a.out, 'genres_audit.json'), 'w', encoding='utf-8') as fh:
        json.dump({'library': a.lib, 'books': len(books), 'flagged': len(flagged), 'skipped': dict(skipped),
                   'groups': {g: len(v) for g, v in sorted(groups.items(), key=lambda x: -len(x[1]))},
                   'helper_changes': {'series_task_genres': sim_n}, 'items': flagged}, fh, ensure_ascii=False, indent=1, default=str)
    write_md(a, books, groups, skipped, sim_n)
    print(f"{len(books)} books, {len(flagged)} flagged, {len(groups)} groups -> {a.out}")
    for g, v in sorted(groups.items(), key=lambda x: -len(x[1])):
        print(f"{len(v):5d}  gap {sum(1 for _, f in v if not f['helper']):5d}  [{JUDGEMENT.get(g, ('check', ''))[0]}] {g}")


def write_md(a, books, groups, skipped, sim_n):
    cut = lambda x, n=60: (x[:n] + '…') if x and len(x) > n else (x or '-')
    rank = {'error': 0, 'check': 1, 'fine': 2}
    jd = lambda g: JUDGEMENT.get(g, ('check', ''))[0]
    order = sorted(groups.items(), key=lambda x: (rank[jd(x[0])], -len(x[1])))
    L = [f"# Genre audit - main library ({len(books)} books, {sum(1 for b in books if b.get('flags'))} flagged)", '',
         "Offline, read-only. 'GAP' = no script helper would change it. Books with lock_genres / lock_all / lock_metadata are skipped "
         f"({sum(1 for b in books if b.get('locked'))}). {dict(skipped) or ''}", '',
         f"Helpers DRY: the series task's genre passes (normalize_genres -> series_genre_fill, incl. rebuild_genres on stored Audible ladders) "
         f"would change {sim_n} books. GENRE_MAX {GENRE_MAX}.", '']
    for head, j in (('Likely real errors', 'error'), ('Mixed - needs a closer rule / user decision', 'check'), ('Probably fine', 'fine')):
        lst = [(g, v) for g, v in order if jd(g) == j]
        L.append(f"**{head}:** " + ('; '.join(f"{g} {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})" for g, v in lst) or '-'))
        L.append('')
    L.append('Examples: title | genres [helper -> result] note'); L.append('')
    for g, v in order:
        j = jd(g)
        L.append(f"## [{j}] {g} - {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})")
        if JUDGEMENT.get(g, ('', ''))[1]: L.append(f"_{JUDGEMENT[g][1]}_"); L.append('')
        seen_, pick = set(), []
        for bk, f in sorted(v, key=lambda x: (x[1]['helper'] is not None, x[1]['genre'].lower(), x[0]['title'])):
            if f['genre'] and f['genre'] in seen_ and j != 'error' and g.startswith('vocab:'): continue
            seen_.add(f['genre']); pick.append((bk, f))
            if len(pick) >= {'error': 40, 'check': 15, 'fine': 5}[j]: break
        for bk, f in pick:
            res = f" -> {cut(', '.join(bk['sim']), 70)}" if f['helper'] and bk.get('sim') is not None else ''
            L.append(f"- {cut(bk['title'], 45)} | {cut(', '.join(bk['genres']), 80)} [{f['helper'] or 'GAP'}{res}] {f['note']}")
        if len(v) > len(pick): L.append(f"- … {len(v) - len(pick)} more")
        L.append('')
    with open(os.path.join(a.out, 'genres_audit.md'), 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(L).rstrip() + '\n')


if __name__ == '__main__':
    main()
