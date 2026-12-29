"""F3327 - F3329 (count over all 10,739 kept Hardcover links, 2026-12-29): five of Hardcover's records were the comic or the manga made from our novel ('Magician: Apprentice Riftwar Saga #1', 'The Faraway Paladin, Vol. 4',
'That Time I Got Reincarnated as a Slime, Vol. 16', 'Konosuba ..., Vol. 3', 'Elric: The Dreaming City'), eight links. hc_acceptable reads 'comic', 'manga' and 'graphic novel' in the title and the subtitle only.
What proves nothing: a subtitle 'The Graphic Novel' (of another edition: 'Mort', 'The Giver'), genre votes ('86' is a light novel), a comics publisher among the editions ('Shatterpoint'), an 'Artist' (light novels), the row
'Marvel Classics Comics' on Wilkie Collins' 'The Moonstone'. Those links are right."""
import json, logging, os, re, sqlite3, zlib

FIRST = {}  # brought(): the journal's first genres of every book
RE_ROW3327 = re.compile(r'(?i)\((?:manga|comics?|graphic novels?)\)\s*$|\bgraphic novels?\b')  # the record's own row at Hardcover: 'The Faraway Paladin (Manga)', 'Marvel Graphic Novel'
RE_OURS3327 = re.compile(r'(?i)\b(?:comics?|manga|manhwa|webtoons?|graphic (?:novels?|audio|adaptation))\b|^white sand\b')  # user 2026-12-21: White Sand stays
KNOWN3327 = 150  # so many readers rated it: the row or the category alone may be a librarian's slip on the novel itself
RE_BOX3329 = re.compile(r"(?i)\b(?:gesamtausgabe|sammelband|omnibus)\b|\b(?:\d{1,2}|zwei|drei|vier|fünf|sechs|sieben|acht|neun|zehn|two|three|four|five|six|seven|eight|nine|ten)\s+(?:[\w'’-]+\s+){0,3}?(?:[\w'’]+-)?(?:romane|bände|bücher|novels|books|volumes)"
                        r"\s+in\s+(?:einem|einer|one|a single)\b")
RE_ALSO3329 = re.compile(r'(?i)\b(?:auch|ebenfalls|also|erhältlich|available|part of|teil (?:der|des|einer))\b')
RE_WHOLE3329 = re.compile(r"(?i)\b(?:gesamtausgabe|sammelband|omnibus|collection|collected|complete|compendium|trilog(?:y|ie)|tetralog(?:y|ie)|duology|quartet|saga|chronicles|box(?:ed)? ?set|bundle)\b|\d\s*[-–&]\s*\d")


def _row(b): return b.get('featured_series') or b.get('cached_featured_series') or {}


def kind(b):
    """Hardcover's record (its own answer, or hc_result) is a comic -> why, else ''. Only what the record says of itself."""
    b = b or {}; fs = _row(b); name = str(((fs.get('series') or {}) if isinstance(fs, dict) else {}).get('name') or b.get('series_raw') or '')
    big = int(b.get('ratings_count') or b.get('count') or 0) >= KNOWN3327
    if not big and RE_ROW3327.search(name): return f"a comic: its row there is '{name}' (F3327)"
    if not big and str(b.get('book_category_id') or b.get('cat') or '') == '4': return "a comic: Hardcover's category 'graphic novel' (F3327)"
    who = lambda *r: {str((c.get('author') or {}).get('name') or '').strip().lower() for c in b.get('contributions') or [] if isinstance(c, dict) and str(c.get('contribution') or '').strip().lower() in r} - {''}
    design, drawn = who('character design', 'character designer'), who('illustrator', 'artist')
    if who('original creator') and design and drawn - design: return "a comic: it names the novel's author as the original creator, and another artist than the one of the characters (F3327)"  # a light novel's illustrator IS the designer
    return ''


def ours(key, titles, genres=(), A=None):
    """Our own book is a comic, or stands in a library of its own rules: nothing is refused."""
    lib = str(key or '').split('_', 1)[0]
    if A and lib in (*getattr(A, 'MANGA_LIBRARY_IDS', ()), *getattr(A, 'GRAPHIC_AUDIO_LIBRARY_IDS', ())): return True
    if any(RE_OURS3327.search(str(t)) for t in titles or [] if t): return True
    g = [str(x) for x in genres or [] if x]; return any(RE_OURS3327.search(x) for x in g) and not any(re.search(r'(?i)light novel', x) for x in g)


def brought(A, key):
    """The genres the book had before our first write ('Deadworld: Volume 1' came with 'Comics & Graphic Novels'; ebook_fields733 takes such a genre off at the import): our own clean-up is no proof against a comic. The journal is read only when a record is a comic, and again when it has grown (a comic imported later in the same process)."""
    p = getattr(A, 'CHANGES_FILE', ''); now = (p, os.path.getsize(p) if os.path.isfile(p) else 0)
    if FIRST.get('at') != now:
        g = {}
        try:
            for l in __import__('abs_series').journal_lines(p, '"genres"'):
                try: e = json.loads(l)
                except ValueError: continue
                if isinstance(e, dict) and e.get('field') == 'genres' and not e.get('dry_run') and e.get('key') not in g: g[e.get('key')] = e['old'] if isinstance(e.get('old'), list) else []
        except OSError: pass
        FIRST.clear(); FIRST.update(at=now, g=g)
    return FIRST['g'].get(key) or []


def whole(titles, text):
    """F3329: our edition says of itself that it holds several novels: in the title, or in the first sentences of its own text (never 'also available as an omnibus')."""
    if any(RE_BOX3329.search(str(t)) for t in titles or [] if t): return True
    t = re.sub(r'\s+', ' ', re.sub(r'<[^>]*>', ' ', str(text or ''))).strip()[:300]
    return any(RE_BOX3329.search(s) and not RE_ALSO3329.search(s) for s in re.split(r'(?<=[.!?])\s+', t))


def single(A, titles, text, b):
    """F3329 ('Elric', eight novels in one volume): a record that is not called like ours and does not say that it is a collection is one of the novels -> why, else ''. Only for a NEW match, never against a kept link."""
    if not whole(titles, text): return ''
    ht = str(b.get('title') or ''); n = A.normalize_title_text
    if not ht or any(n(str(t)) == n(ht) for t in titles or [] if t) or b.get('compilation') or RE_WHOLE3329.search(f"{ht} {b.get('subtitle') or ''} {b.get('range') or ''} {(_row(b) or {}).get('details') or ''}"): return ''
    return 'ours holds several novels in one volume, this record is called otherwise and names no collection (F3329)'


def refuse(A, key, titles, b, genres=(), text='', kept=False):
    """The one question of all steps, for a record of Hardcover -> why it cannot be ours, else ''. Never against your manual link."""
    if not b or (A.OVERRIDES.get(key) or {}).get('hardcover') or ours(key, titles, genres, A): return ''
    if w := kind(b): return '' if ours(key, titles, brought(A, key), A) else w
    return ('' if kept else single(A, titles, A.strip_rating_block(str(text or '')), b))


def kept(A, key, m, e):
    """The same for a kept link, from the cache alone: 'cg' is what note849 found in Hardcover's last whole answer. Never from 'sp': it says nothing of the readers (KNOWN3327), a right link of a well-read novel could go."""
    why = e.get('cg') or ''
    return '' if not why or e.get('ro') or (A.OVERRIDES.get(key) or {}).get('hardcover') or any(ours(key, [m.get('title'), m.get('subtitle')], g, A) for g in (m.get('genres'), brought(A, key))) else why


def vague_only(A):
    """F3328 ('Frank Schätzing — Other' on his own 'Tod und Teufel'): names in role_credits.json that Audible gave only the word 'Other' (learned before F3311). Second on a new book such a writer would be left out.
    Dropped with proof only: the kept credits show the name with 'Other' and never with a real role, and no kept record of Hardcover names one -> the names."""
    S = __import__('abs_series'); vague, clear = set(), set()
    for v in list(A.SOURCE_STATE.values()):
        for a in ((v or {}).get('aud') or {}).get('authors_raw') or []:
            if S.is_role_credit(a): (vague if S.RE_VAGUE3311.search(a) else clear).add(S.role_base(a))
    out = {n for n in vague - clear if n in A.ROLE_NAMES}
    if not out: return out
    import contextlib
    p = os.path.join(A.SCRIPT_DIR, 'hardcover_answers.sqlite')
    if os.path.isfile(p):
        try:
            with contextlib.closing(sqlite3.connect(f'file:{p}?mode=ro', uri=True, timeout=10)) as c:
                for (v,) in c.execute("SELECT v FROM a WHERE k LIKE 'aut871:%'"):
                    try: r = json.loads(zlib.decompress(v)).get('r') or []
                    except Exception: continue
                    out -= {str(x[0]) for x in r if len(x) > 1 and str(x[1] or '').strip().lower() not in ('', 'author')}
        except sqlite3.Error as x:  # review: locked or damaged - no proof, no name goes, and the run goes on
            logging.warning(f"Role names: the kept Hardcover answers could not be read ({type(x).__name__}: {x}) - all names stay"); return set()
    for b in list(A.HC_PREFETCH.values()): out -= {str(((c or {}).get('author') or {}).get('name')) for c in b.get('contributions') or [] if str((c or {}).get('contribution') or 'Author').strip().lower() != 'author'}
    return out
