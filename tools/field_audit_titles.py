#!/usr/bin/env python3
"""OFFLINE title / subtitle audit of the main library (field loop 'title/subtitle', 2026-12-06).

Read-only, no network. Flags every suspicious title / subtitle and groups them by pattern, so one rule per group can be built.
For every flag it also says whether one of the script's own helpers would already fix it (abs_ratings / abs_series) - a flag
no helper covers is a GAP (the interesting part).

Inputs (args or env):
  --db      COPY of absdatabase.sqlite (never the live DB; a slim copy with books / libraryItems / bookSeries / series is enough)
  --data    abs_scripts dir (source_state.json, results.json, hardcover_cache.json, overrides.json)
  --out     output dir -> titles_audit.json + titles_audit.md
  --lib     library id (default: main library)
Run (repo root = /src, CONFIG_DIR=/tmp/cfg so the import touches no live config):
  python tools/field_audit_titles.py --db /w/slim.sqlite --data /d --out tests/private/field_audit
As a module (hourly import check, tests/private/import_check/imp3.py): audit_keys(db_copy, data_dir, keys) -> {key: (book, flags)}
with only the 'Likely real errors' flags (JUDGEMENT 'error'; F559's bare-label sibling rule respected).
"""
import argparse, json, os, re, sqlite3, sys, unicodedata
from collections import defaultdict, Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/cfg')
import abs_ratings as A  # noqa: E402
import abs_series as B  # noqa: E402

MAIN_LIB = '114068f9-142d-4524-b0ef-a349354b5f88'
TITLE_LOCKS = {'lock_title', 'lock_all', 'lock_metadata'}
SUB_LOCKS = {'lock_subtitle', 'lock_all', 'lock_metadata'}

WORDNUM = {'one': 1, 'two': 2, 'three': 3, 'four': 4, 'five': 5, 'six': 6, 'seven': 7, 'eight': 8, 'nine': 9, 'ten': 10,
           'eleven': 11, 'twelve': 12, 'thirteen': 13, 'fourteen': 14, 'fifteen': 15, 'sixteen': 16, 'seventeen': 17,
           'eighteen': 18, 'nineteen': 19, 'twenty': 20, 'first': 1, 'second': 2, 'third': 3, 'fourth': 4, 'fifth': 5,
           'sixth': 6, 'seventh': 7, 'eighth': 8, 'ninth': 9, 'tenth': 10,
           'eins': 1, 'zwei': 2, 'drei': 3, 'vier': 4, 'funf': 5, 'sechs': 6, 'sieben': 7, 'acht': 8, 'neun': 9, 'zehn': 10}
LABEL_WORDS = {'book', 'books', 'bk', 'vol', 'volume', 'band', 'teil', 'part', 'no', 'nr', 'number', 'folge', 'buch', 'tome', 'episode'}
ROMAN_RE = re.compile(r'^(?=[ivxl]+$)(x{0,3})(ix|iv|v?i{0,3})$')

RE_FORMAT_JUNK = re.compile(r'(?i)\(\s*(?:un)?abridged\s*\)|\bunabridged\b|\bungek(?:ü|ue)rzt\b|\baudiobook\b|\bh(?:ö|oe)rbuch\b|\bretail\b|\(\s*abridged\s*\)')
RE_EDITION_LABEL = re.compile(r'(?i)\bdramati[sz]ed\b|\bfull[- ]cast\b|\bgraphic\s?audio\b|\(\s*light novel\s*\)|\baudio ?drama\b|\bh(?:ö|oe)rspiel\b'
                              r'|\b(?:anniversary|collector\'?s|deluxe|special|illustrated|author\'?s preferred)\s+(?:text\s+)?edition\b|\[[^\]]*adaptation[^\]]*\]')
RE_FILE_JUNK = re.compile(r'_|[{}\[\]]|\b\d{2,3}\s?k(?:bps)?\b|\b(?:mp3|m4b|m4a|cd\s?\d+|track\s?\d+)\b|^\s*\d{1,3}(?:\.\d)?\s*[-–.)]\s+|^\s*0\d\s'
                          r'|\s[-–]\s\d{1,3}\s[-–]\s|^\s*[-–:,]|[-–:,]\s*$|\s{2,}', re.I)
RE_GENRE_TAGLINE = re.compile(r'(?i)^\s*an?\s+(?:[\w\'’-]+\s+){0,6}?(?:litrpg|gamelit|progression|cultivation|xianxia|wuxia|isekai|dungeon|apocalypse|'
                              r'apocalyptic|portal|harem|system|monster|crafting|base[- ]building|slice[- ]of[- ]life|kingdom[- ]building|'
                              r'fantasy|sci-?fi|space opera|thriller|mystery|romance|adventure|novel|novella|saga|series|epic)\b.*$')

# my judgement per group (filled in after looking at the first run) - 'error' = likely real errors, 'fine' = probably fine, 'check' = mixed
JUDGEMENT = {
    'title_series_label:end': ('error', "own 'Series N' tail after the real title (Pandora's Star, Of Blood and Bone) - title_series_tail misses the bare 'Name N' form"),
    'title_series_label:only:audible_has_volume_name': ('error', "title is only 'Series N', Audible names the volume ('Sword Art Online 5: Phantom Bullet', 'Chrysalis 6: ...')"),
    'title_zero_padded_number': ('error', "'Volume 08' / 'Vol. 05' - file-name padding, siblings use 'Volume 9'"),
    'sub_repeats_title': ('error', 'subtitle already in the title'),
    'sub_series_label': ('check', "own series label under an alias name (Pern = 'Dragonriders of Pern', 'Book One in the Dune Chronicles') = gap; Drizzt sub-series labels are kept on purpose (F373/F450)"),
    'sub_unmatched_label:own_series_other_number': ('check', "mostly Drizzt sub-series (fine); real: Golden Goblin #17.5 'Book One Of The Spellmonger Series', Bookshops & Bonedust #0 'Book 2'"),
    'sub_unmatched_label:other_series_label': ('check', 'labels of a series the book is not in / umbrella labels'),
    'sub_unmatched_label:tagline_with_number': ('error', "'A Xianxia Cultivation Series, Book 1' - tagline + own label (round 2: 3/3 real)"),
    # field loop titles rounds 3/4: what the last title / subtitle step removes - still there = a real error (new rule gap or a skipped book)
    'title_own_series_prefix': ('error', "F574 (user 2026-12-07): '<own series>: <volume name>' without a number ('Lockwood & Co.: The Hollow Boy') -> only the name"),
    'sub_own_series_tagline': ('error', "F558/F575: the own series without a number ('A Discworld Novel', 'The Final Book of The 5th Wave', 'The Fifth Chronicle of the Black Company')"),
    'sub_own_label_other_number': ('error', "F570: own-series label with another number than the series field ('Awaken Online, Book 12' on #8)"),
    'sub_own_label_plus_title': ('error', "F571: bare own label + the title ('Book 11 - The Titan of Baleros')"),
    'sub_own_number_tail': ('error', "F572/F573: own number glued to a real subtitle / tagline (' - Book 1', 'Series (A LitRPG Adventure, Book 3)')"),
    # field loop titles round 5 (confirmation round 2)
    'sub_own_label_range': ('error', "F577: own-series label with the series' number range ('Legend of the Arch Magus, Book 11-12' on #11-12); "
                                     "F608: a range label naming the own series when its entry has no number ('Die Chroniken von Waldsee Trilogie 1-3')"),
    'sub_universe_own_label': ('error', "F578 / F598: '<universe>: <own series>, Book N' ('Warformed: Stormweaver, Book 2' on Stormweaver Series #2, 'Forgotten Realms: War of the Spider Queen, Book 2')"),
    'title_genre_tagline': ('error', "F579: genre tagline in the title ('Stars Awoken (A LitRPG Apocalypse)', 'The House Witch: A Humorous Romantic Fantasy') -> subtitle"),
    'title_edition_marker': ('error', "F580: narrator / edition marker at the end of the title ('(Narrated by Stephen Fry)', '(Full-Cast Edition)', '(Dramatized Adaptation)', "
                                      "F580b 'Movie Tie-In Edition' / F591 'Omnibus Edition' without brackets, F599 ' - Gesprochen von Rufus Beck')"),
    # field loop titles round 6 (series-by-series review 2026-12-07)
    'series_form_inconsistent': ('error', "F581: label-only titles of one series in another form than most of its volumes (', Book Five' among ': Book One', 'Vol. 3' "
                                          "without comma, 'Primal Hunter 4' among 'The Primal Hunter N') - harmonize_series_titles (series task)"),
    'title_own_part_prefix': ('error', "F582: a ':'-part of the own series name ('Fate of the Jedi: Omen', 'Ciaphas Cain: Duty Calls') or the full name without ':' "
                                       "('Lockwood & Co. The Creeping Shadow') in front, the other volumes are bare"),
    'sub_own_label_in_chain': ('error', "F584/F585: own label joined to a sub-series label ('Chainfire Trilogy, Part 1, Sword of Truth, Book 9'), own tagline / name in "
                                        "front of the real subtitle ('A Chronicle of the Black Company: ...', 'Adenashire, A Cozy Fantasy Book Series')"),
    'sub_missing_genre_tagline': ('error', "F586 / F589: empty subtitle, Audible has a genre tagline the series' other volumes carry (Primal Hunter 7 / 15 'A LitRPG "
                                           "Adventure') or Audible has on most of them (Dungeon Tour Guide, The Ten Realms) - the book step's genre_tagline586"),
    # field loop titles round 9 (confirmation round 8)
    'sub_missing_subseries_label': ('error', "F594: empty subtitle, Audible gives the sub-series label in the form most of the series' volumes carry "
                                             "('Legend of Drizzt: Paths of Darkness, Book 2' on The Spine of the World) - the book step's subseries_label594; "
                                             "F607 the bare '<sub-series>, Book N' another volume carries (Thomas Covenant 8) - subseries_label607"),
    'title_bare_series_name': ('error', "F597: the title is only the series name ('Vigor Mortis' #1), Audible and most other volumes carry the label form "
                                        "('Vigor Mortis: Volume 1') - the book step's label_title597"),
    # field loop titles round 11 (confirmation round 10)
    'sub_own_label_edition_series': ('error', "F599: own label of a series named with its narrator ('Harry Potter 1' on 'Harry Potter - Gesprochen von Rufus Beck' #1)"),
    'title_series_name_volume_sub': ('error', "F601: the title is only the series name, the volume name is the subtitle, the other volumes are bare names "
                                              "(Infinity Blade 2 'Infinity Blade' + 'Redemption') - the book step's series_name_title601"),
    'sub_repeats_title_prefix': ('error', "F602: the subtitle repeats the title before ': ' ('I Had That Same Dream Again: The Complete Manga Collection')"),
    'quotes_broken': ('error', "F604: doubled / mismatched quote marks from Audible (`Includes 'Duel\"\" and \"\"Throttle\"\"`) - fix_quotes604"),
    'title_split_like_series': ('error', "F605: '<name>: <subtitle>' with an empty subtitle where the series' other volumes split it (Nevermoor 3 'Hollowpox') - split_title605"),
    'title_series_spelling': ('error', "F606: a label title spells the series name in another letter case ('A Practical Guide To Evil II') - title_case606"),
    'sub_tagline_case': ('error', "F609: a genre tagline spells LitRPG / GameLit otherwise ('A litRPG Saga', 'A LitRPG/Gamelit Adventure') - tagline_case609"),
    # field loop titles round 13
    'sub_generic': ('error', "F610: a subtitle that only says what kind of book it is ('A Novel', 'A Thriller', 'Roman') - RE_GENERIC_SUBTITLE"),
    'sub_bracket_own_label': ('error', "F611: the own series' label in brackets behind another series' label ('Light of Terra, Book 4 (The Duchy of Terra, Book 1)' on Duchy of Terra #4) - bracket_own_label611"),
    # field loop titles round 14
    'title_folder_sanitised': ('error', "F612: the title differs from Audible's (same recording) only by characters the folder naming replaces ('Enemy A[n]t the Gates' vs "
                                        "'Enemy A(n)t the Gates', 'Re-ZERO' vs 'Re:ZERO', ' - ' for ': ') - folder_title_spelling"),
    'sub_differs_audible': ('check', "real: Golden Goblin, Spice and Wolf 9 'Strife I' vs Audible 'II'"),
    'sub_missing_audible_has': ('check', "real: 86 Vol. 10 'Fragmental Neoteny', Overlord 'The Undead King'"),
    'sub_is_series_name': ('check', "series taglines 'A Discworld Novel' / 'A Mistborn Novel' (no number) - user decision needed"),
    'sub_marketing': ('check', 'shop / bestseller lines as subtitle'),
    'sub_edition_or_format': ('check', ''), 'sub_file_junk': ('check', ''),
    'title_series_label:start': ('check', "mostly Audible's 'Series N: Title' kept like the siblings (F466: Hell Divers); real: 'Ishura, Vol. 05: ...'"),
    'title_series_label:middle': ('check', 'tagline glued into the title'),
    'title_series_label:only:other': ('check', "label-only title in another spelling than Audible ('Defiance of the Fall 10' vs ', Book 10', 'Vol. 2' vs '2'), Mushoku Tensei LN"),
    'title_longer_than_folder': ('check', "taglines glued into the title ('Heretical Fishing 5: A Cozy Guide ...', 'Antimatter Blues: A Mickey7 Novel')"),
    'audible_differs:abs_has_extra': ('check', "ABS = Audible + extra ('(Binaural)', '(Rewrite)', ': Commonwealth Saga 1', ', Vol. N')"),
    'sibling_prefix_has_minority': ('check', "few volumes 'Series: Title' among plain titles"),
    'sibling_prefix_lacks_minority': ('check', "plain title among 'Series: Title' / label siblings"),
    'sibling_label_has_minority': ('check', ''), 'sibling_label_lacks_minority': ('check', ''),
    'folder_spelling_diff': ('check', ''), 'folder_differs': ('check', "real: 'Prydain 03 - The Castle of Llyr'"),
    'title_own_number_no_name': ('fine', "Audible's own light-novel style ('Weaponsmith Volume 3', 'The Cardsmith, Book 1')"),
    'title_series_label:only:audible_adds_tagline_or_subtitle': ('fine', "Audible glues the tagline / the subtitle ABS has in its own field"),
    'title_series_label:only:=audible': ('fine', "the volume has no other name ('1% Lifesteal, Volume 2', 'Shield Hero Volume 9')"),
    'title_is_series_name:vol1_or_unnumbered': ('fine', 'book 1 named like its series'),
    'title_is_series_name:later_volume': ('fine', "real titles ('Inheritance', 'The Dark Tower' #7)"),
    'sub_genre_tagline': ('fine', "user decision: 'A LitRPG Adventure' as SUBTITLE is OK"),
    'title_edition_label': ('fine', "edition words inside the title (Hörspiel); a marker in brackets at the END is F580's error group title_edition_marker"),
    'title_file_junk': ('fine', "brackets belong to the real title ('[Traveling] Merchant Crab'); '[]' for Audible's '()' is F612's title_folder_sanitised"),
    'title_whitespace_case': ('fine', "'your name.' is the real title"),
    'folder_longer_than_title': ('fine', 'folder still carries the old label, the title is clean (folder not re-synced)'),
    'title_longer_than_folder:extra_is_series': ('fine', "long LN names, 'Series N: Title' (a number-less own prefix is F574's error group)"),
    'audible_differs:audible_has_label': ('fine', "Audible's title carries a label, ABS is cleaner"),
    'audible_differs:audible_is_series_name': ('fine', "Audible's title is only the series name (Dragon Heart)"),
    'audible_differs:audible_longer_tagline': ('fine', "Audible glues the genre tagline"),
    'audible_differs:audible_longer_other': ('fine', "Audible's ': Star Wars (Fate of the Jedi)' / '(Dramatized Adaptation)' tails"),
    'audible_differs:audible_longer_subtitle': ('fine', ''),
    'audible_differs:spelling': ('fine', "'(Light Novel)' in Audible, Valour/Valor"),
    'audible_differs:other': ('fine', 'other edition title'),
}


def fold(s):
    return ''.join(c for c in unicodedata.normalize('NFKD', str(s or '')) if not unicodedata.combining(c))


def nz(s):
    """lower, accents folded, apostrophes dropped, punctuation -> space."""
    s = fold(s).lower().replace("'", '').replace('’', '').replace('&', ' and ')
    return re.sub(r'\s+', ' ', re.sub(r'[^a-z0-9]+', ' ', s)).strip()


def num_of(tok):
    """'03' -> 3.0, 'three' -> 3, 'iii' -> 3, '2.5' -> 2.5, else None."""
    if re.fullmatch(r'\d+(?:\.\d+)?', tok): return float(tok)
    if tok in WORDNUM: return float(WORDNUM[tok])
    if len(tok) <= 5 and ROMAN_RE.match(tok) and tok not in ('i',): return float(B._roman(tok))
    return None


def seqf(q):
    q = str(q or '').strip()
    return float(q) if re.fullmatch(r'\d+(?:\.\d+)?', q) else None


def name_variants(name):
    out = []
    for v in (nz(name), nz(B.series_key(name or '')), nz(re.sub(r'(?i)^(?:the|a|an|der|die|das)\s+', '', name or ''))):
        if v and len(v) >= 3 and v not in out: out.append(v)
    # first part of a two-part name ('Mushoku Tensei: Jobless Reincarnation')
    if ': ' in (name or ''):
        p = nz(name.split(': ')[0])
        if len(p.split()) >= 2 and p not in out: out.append(p)
    return out


def find_label(title, series):
    """Own series name (or short form) + own number inside the title -> (position, series name, span text) or None.
    position: only / start / middle / end. Forms: 'X: Series 2', 'Series Book Three: X', 'X (Series #2)', 'Book 2 of the Series', 'Series 03 - X'."""
    tw = nz(title).split()
    if not tw: return None
    for s in series:
        q = seqf(s.get('sequence'))
        if q is None: continue
        for v in name_variants(s.get('name')):
            vw = v.split()
            if len(vw) == 1 and v != nz(s.get('name')): continue  # a one-word short form ('destiny' of 'Destiny Cycle') is too loose
            for i in range(len(tw) - len(vw) + 1):
                if tw[i:i + len(vw)] != vw: continue
                j = i + len(vw)
                k = j
                while k < len(tw) and tw[k] in LABEL_WORDS | {'series', 'saga', 'trilogy', 'chronicles', 'cycle'}: k += 1
                if k < len(tw) and num_of(tw[k]) == q:
                    span = (i, k + 1)
                else:
                    # 'Book 2 of the Series' / 'Second Book of the X'
                    b = i - 1
                    while b >= 0 and tw[b] in ('the', 'of', 'in', 'der', 'des'): b -= 1
                    if b < i - 1 and b >= 0 and (num_of(tw[b]) == q or (b >= 1 and tw[b] in LABEL_WORDS and num_of(tw[b - 1]) == q)):
                        span = (b - 1 if tw[b] in LABEL_WORDS else (b - 1 if b >= 1 and tw[b - 1] in LABEL_WORDS else b), j)
                    else:
                        continue
                a, e = span
                if a == 1 and tw[0] in ('the', 'a', 'an', 'der', 'die', 'das'): a = 0  # 'The Rising of the Shield Hero Volume 9'
                pos = 'only' if a == 0 and e >= len(tw) else 'start' if a == 0 else 'end' if e >= len(tw) else 'middle'
                return pos, s.get('name'), ' '.join(tw[a:e])
    return None


def own_number_label(title, series):
    """', Book 3' / '(Book 3)' / ' - Volume 3' / '(Vol.5)' at the end with the book's own number but without a series name."""
    m = re.search(r'(?i)(?:\(\s*|,\s*|\s[-–]\s*|:\s*|\s)(?:book|vol\.?|volume|band|teil|part|#)\s*(\d+(?:\.\d+)?|[a-z]+)\s*\)?\s*$', title or '')
    if not m: return False
    n = num_of(m.group(1).lower())
    return n is not None and any(seqf(s.get('sequence')) == n for s in series)


def folder_title(rel):
    base = str(rel or '').replace('\\', '/').rstrip('/').split('/')[-1]
    t = re.sub(r'\{[^}]*\}', '', base).strip()
    t = re.sub(r'(?i)^\s*(?:book\s*)?\d+(?:\.\d+)?(?:-\d+(?:\.\d+)?(?=\s+-\s))?(?:\s+-\s*|\s*-\s+)', '', t).strip()
    return t or None


def safe(f, *a, **k):
    try: return f(*a, **k)
    except Exception as e: return f'ERR:{type(e).__name__}'


def load_json(path, default):
    try:
        with open(path, encoding='utf-8') as fh: return json.load(fh)
    except Exception: return default


def load_json_str(s):
    try: return json.loads(s) if s else []
    except Exception: return []


def load_books(con, lib, data_dir):
    """All books of library `lib` from an open sqlite connection (a DB COPY) + the abs_scripts JSON files in `data_dir` (missing files
    = empty; without source_state.json there are no Audible titles, so the Audible-based flags stay quiet). -> (books, skipped)."""
    con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT li.id AS item_id, li.relPath, li.isMissing, b.id AS book_id, b.title, b.subtitle, b.language, b.tags, b.asin, b.duration, b.narrators
                          FROM libraryItems li JOIN books b ON b.id = li.mediaId
                          WHERE li.libraryId = ? AND li.mediaType = 'book'""", (lib,)).fetchall()
    ser_rows = con.execute("""SELECT bs.bookId, bs.sequence, s.id AS sid, s.name FROM bookSeries bs JOIN series s ON s.id = bs.seriesId""").fetchall()
    series_of = defaultdict(list)
    for r in ser_rows: series_of[r['bookId']].append({'name': r['name'], 'sequence': r['sequence'], 'id': r['sid']})

    ss = load_json(os.path.join(data_dir, 'source_state.json'), {})
    res = load_json(os.path.join(data_dir, 'results.json'), {})
    hc = load_json(os.path.join(data_dir, 'hardcover_cache.json'), {})
    ov = load_json(os.path.join(data_dir, 'overrides.json'), {})

    books, skipped = [], Counter()
    for r in rows:
        if r['isMissing']: skipped['missing'] += 1; continue
        key = f"{lib}_{r['item_id']}"
        try: tags = set(json.loads(r['tags'] or '[]'))
        except Exception: tags = set()
        aud = (ss.get(key) or {}).get('aud') or {}
        # F592 round (Imaginary Friends: its wrong ASIN went 2026-11-26, source_state still holds 'Confessions of an Imaginary Friend'): the
        # stored product only while it is the book's ASIN (or the related edition of an 'other_edition' book) - the book step's F480 rule
        if aud and str(aud.get('asin') or '') != str(r['asin'] or '') and (res.get(key) or {}).get('status') != 'other_edition': aud = {}
        aser = [{'name': x.get('name'), 'sequence': x.get('part')} for x in ((aud.get('meta_raw') or {}).get('series') or []) if x.get('name')]
        books.append(dict(key=key, item_id=r['item_id'], title=(r['title'] or ''), subtitle=(r['subtitle'] or ''), language=r['language'] or '',
                          rel=r['relPath'], folder=folder_title(r['relPath']), series=series_of.get(r['book_id'], []),
                          aud_title=aud.get('title_raw') or '', aud_sub=aud.get('subtitle_raw') or '', aud_series=aser,
                          aud_domain=aud.get('domain') or '', asin=r['asin'] or '', tags=tags,
                          hc_slug=(hc.get(key) or {}).get('slug') or '', override=sorted((ov.get(key) or {}).keys()),
                          run_status=(res.get(key) or {}).get('status') or '',
                          # F588: the book step's 'same recording' inputs (runtime + narrators of both sides)
                          duration=r['duration'], narrators=load_json_str(r['narrators']), aud_rt=aud.get('runtime_sec'), aud_narr=aud.get('narrators_raw') or []))
    return books, skipped


def audit(books):
    """Flags every book of `books` in place (bk['flags'], bk['helpers'], bk['locks']) -> {group: [(book, flag)]}."""
    # ---- sibling forms per ABS series (prefix 'Series: X' / own label in title)
    by_series = defaultdict(list)
    for bk in books:
        for s in bk['series']: by_series[s['id']].append((bk, s))

    groups = defaultdict(list)

    def flag(bk, name, helper=None, note=''):
        f = {'flag': name, 'helper': helper, 'note': note,
             'eq_aud': bool(bk['aud_title']) and nz(bk['aud_title']) == nz(bk['title']), 'eq_folder': bool(bk['folder']) and nz(bk['folder']) == nz(bk['title'])}
        bk['flags'].append(f)
        groups[name].append((bk, f))

    for bk in books:
        bk['flags'] = []
        t, sub, ser, at, asub = bk['title'], bk['subtitle'], bk['series'], bk['aud_title'], bk['aud_sub']
        ser_all = ser + [x for x in bk['aud_series'] if nz(x['name']) not in {nz(y['name']) for y in ser}]
        lock_t, lock_s = bool(bk['tags'] & TITLE_LOCKS), bool(bk['tags'] & SUB_LOCKS)
        bk['locks'] = sorted(bk['tags'] & (TITLE_LOCKS | SUB_LOCKS))
        ser_names = [x['name'] for x in ser_all]

        # helper outputs (what the script would do with today's code)
        h = {
            'title_series_tail': safe(A.title_series_tail, t, ser, at or None),
            'audible_title_label_cut': safe(A.audible_title_label_cut, t, ser_all),
            'series_prefix_title': safe(A.series_prefix_title, t, bk['folder'], ser_all) if bk['folder'] else None,
            'parse_messy_title': safe(A.parse_messy_title, t, ser_names),
            'glued_subtitle': safe(A.glued_subtitle, t, sub, at, asub, ser_names) if at else None,
            'clean_series_label_subtitle': safe(B.clean_series_label_subtitle, sub, ser_all, bk['language']) if sub else None,
            'marketing_subtitle': safe(B.marketing_subtitle, sub) if sub else None,
        }
        if h['audible_title_label_cut'] == t: h['audible_title_label_cut'] = None
        bk['helpers'] = {k: v for k, v in h.items() if v not in (None, False, '') or (k == 'clean_series_label_subtitle' and v == '' and sub)}
        tfix = next((k for k in ('title_series_tail', 'audible_title_label_cut', 'series_prefix_title') if h[k]), None)
        if not tfix and isinstance(h['parse_messy_title'], dict): tfix = 'parse_messy_title'
        if not tfix and h['glued_subtitle'] in ('title', 'subtitle'): tfix = 'glued_subtitle'

        if not lock_t and t:
            # 1. own series label in the title
            lab = find_label(t, ser)
            if lab:
                pos, sname, span = lab
                same_aud = nz(at) == nz(t)
                kind = pos
                if pos == 'only':
                    m_ = re.match(r'^(.+?)\s*(?::|\s[-–])\s+(.+)$', at or '')
                    if same_aud: kind = 'only:=audible'
                    elif m_ and nz(m_.group(1)) == nz(t) and (RE_GENRE_TAGLINE.match(m_.group(2)) or B.marketing_subtitle(m_.group(2)) or (sub and nz(m_.group(2)) == nz(sub))):
                        kind = 'only:audible_adds_tagline_or_subtitle'
                    elif m_ and nz(m_.group(1)) == nz(t) and not RE_GENRE_TAGLINE.match(m_.group(2)) and not B.marketing_subtitle(m_.group(2)): kind = 'only:audible_has_volume_name'
                    else: kind = 'only:other'
                flag(bk, f'title_series_label:{kind}', tfix, f"'{span}'" + (' (=Audible)' if same_aud else '') + (f" aud='{at}'" if kind == 'only:audible_has_volume_name' else ''))
            elif own_number_label(t, ser):
                flag(bk, 'title_own_number_no_name', tfix)
            if isinstance(p574 := safe(A.own_prefix_title574, t, ser_all), str) and p574 and not p574.startswith('ERR:'):
                flag(bk, 'title_own_series_prefix', 'own_prefix_title574', f"-> '{p574}'")  # F574
            if re.search(r'(?i)(?:vol\.?|volume|book|band|teil|part|#)\s*0\d\b|\s0\d(?:\s*[:\-–]|$)', t): flag(bk, 'title_zero_padded_number', tfix)
            if B.fix_quotes604(t) != t: flag(bk, 'quotes_broken', 'fix_quotes604', f"'{t}' -> '{B.fix_quotes604(t)}'")  # F604
            if isinstance(e580 := safe(A.title_edition580, t), str) and e580 and not e580.startswith('ERR:'):
                flag(bk, 'title_edition_marker', 'title_edition580', f"-> '{e580}'")  # F580
            if at and isinstance(f612 := safe(A.folder_title_spelling, t, at, asub, {'relPath': bk.get('rel') or ''}, ser), str) and f612 and not f612.startswith('ERR:') \
                    and A.verified_recording(bk.get('duration'), bk.get('narrators'), None, {'runtime_sec': bk.get('aud_rt'), 'narrators_raw': bk.get('aud_narr')}):
                flag(bk, 'title_folder_sanitised', 'folder_title_spelling', f"'{t}' -> '{f612}'")  # F410 / F612 (the step's same-recording check)
            if isinstance(g579 := safe(A.title_tagline579, t, ser_all), tuple) and not lock_s \
                    and (not sub or B._subtitle_label(sub, ser_all) or safe(B.clean_series_label_subtitle, sub, ser_all, bk['language']) == '' or nz(sub) == nz(g579[1])):
                flag(bk, 'title_genre_tagline', 'title_tagline579', f"-> '{g579[0]}' + '{g579[1]}'")  # F579
            # 2. edition / format junk
            if RE_FORMAT_JUNK.search(t): flag(bk, 'title_format_junk', tfix, RE_FORMAT_JUNK.search(t).group(0))
            if RE_EDITION_LABEL.search(t): flag(bk, 'title_edition_label', tfix, RE_EDITION_LABEL.search(t).group(0))
            # 3. file-ish junk
            if m := RE_FILE_JUNK.search(t): flag(bk, 'title_file_junk', tfix, repr(m.group(0)))
            if t != t.strip() or (len(t) > 5 and t.isupper()) or (t.islower() and len(t) > 3):
                flag(bk, 'title_whitespace_case', tfix)
            # 4. title = series name only
            for s in ser:
                if nz(t) and (nz(t) == nz(s['name']) or B._same_series_name(t, s['name'])):
                    flag(bk, 'title_is_series_name:' + ('vol1_or_unnumbered' if (seqf(s.get('sequence')) or 1) <= 1 else 'later_volume'), tfix, f"#{s.get('sequence') or '-'}" + (f" folder='{bk['folder']}'" if bk['folder'] and nz(bk['folder']) != nz(t) else ''))
                    break
            # 5. folder title (the user's curated naming)
            fo = bk['folder']
            if fo and nz(fo) != nz(t):
                nt_, nf_ = nz(t), nz(fo)
                if nf_ and f' {nf_} ' in f' {nt_} ':
                    extra = (' ' + nt_ + ' ').replace(' ' + nf_ + ' ', ' ', 1).strip()
                    kind = 'title_longer_than_folder' + (':extra_is_subtitle' if sub and nz(sub) == extra else ':extra_is_series' if any(extra and set(extra.split()) <= set(nz(x).split()) | LABEL_WORDS | {'0', '1', '2', '3', '4', '5', '6', '7', '8', '9'} | set(re.findall(r'\d+', extra)) for x in ser_names) else '')
                    flag(bk, kind, tfix, f"+'{extra}'")
                elif nt_ and f' {nt_} ' in f' {nf_} ':
                    extra = (' ' + nf_ + ' ').replace(' ' + nt_ + ' ', ' ', 1).strip()
                    if sub and nz(sub) == extra: pass  # folder = 'Title - Subtitle': fine
                    else: flag(bk, 'folder_longer_than_title', tfix, f"+'{extra}'")
                else:
                    sim = A.title_similarity(t, fo)
                    flag(bk, 'folder_spelling_diff' if sim >= 0.85 else 'folder_differs', tfix, f'sim {sim:.2f}')
            # 6. Audible title (only when Audible's title is clean)
            if at:
                a_clean = (A.audible_title_label_cut(at, ser_all) == at and not A.title_series_tail(at, ser_all)
                           and not A.series_prefix_title(at, t, ser_all) and not RE_FORMAT_JUNK.search(at) and not find_label(at, ser_all))
                na, nt_ = nz(at), nz(t)
                if na != nt_ and any(na == nz(x['name']) or B._same_series_name(at, x['name']) for x in ser_all):
                    flag(bk, 'audible_differs:audible_is_series_name', None, f"aud='{at}'")
                elif na != nt_:
                    if not a_clean:
                        if nz(A.series_prefix_title(at, t, ser_all) or '') != nt_ and nz(A.title_series_tail(at, ser_all) or '') != nt_ \
                                and nz(A.audible_title_label_cut(at, ser_all)) != nt_:
                            flag(bk, 'audible_differs:audible_has_label', None, f"aud='{at}'")
                    elif asub and nz(f'{at} {asub}') == nt_:
                        flag(bk, 'audible_differs:abs_is_title+subtitle', tfix)
                    elif f' {na} ' in f' {nt_} ':
                        flag(bk, 'audible_differs:abs_has_extra', tfix, f"+'{(' ' + nt_ + ' ').replace(' ' + na + ' ', ' ', 1).strip()}'")
                    elif f' {nt_} ' in f' {na} ':
                        tail_ = re.sub(r'^[\s:,.\-–]+', '', at[len(t):]) if nz(at).startswith(nt_) and len(at) > len(t) else ''
                        tl = 'tagline' if tail_ and (RE_GENRE_TAGLINE.match(tail_) or B.marketing_subtitle(tail_)) else 'subtitle' if asub and nz(tail_) == nz(asub) or (sub and nz(tail_) == nz(sub)) else 'other'
                        flag(bk, f'audible_differs:audible_longer_{tl}', None, f"aud='{at}'")
                    else:
                        sim = A.title_similarity(t, at)
                        flag(bk, 'audible_differs:spelling' if sim >= 0.85 else 'audible_differs:other', None, f'sim {sim:.2f} {bk["aud_domain"]}')

        if not lock_s:
            csl = h['clean_series_label_subtitle']
            sfix = 'clean_series_label_subtitle' if (sub and isinstance(csl, str) and not csl.startswith('ERR') and csl != sub) else \
                   'marketing_subtitle' if h['marketing_subtitle'] is True else 'glued_subtitle' if h['glued_subtitle'] == 'subtitle' else None
            if sub:
                ns = nz(sub)
                if any(ns == nz(x) or B._same_series_name(sub, x) for x in ser_names): flag(bk, 'sub_is_series_name', sfix)
                elif find_label(sub, ser_all) or B._subtitle_label(sub, ser_all): flag(bk, 'sub_series_label', sfix, f"'{sub}'")
                elif re.search(r'(?i)\b(?:book|vol\.?|volume|band|teil|part|folge)\s*(?:\d+|[ivx]+|one|two|three|four|five|six|seven|eight|nine|ten)\b|#\s*\d', sub):
                    own_nm = any(f' {v} ' in f' {ns} ' for x in ser_all for v in name_variants(x['name']) if len(v.split()) > 1 or v == nz(x['name']))
                    kind = 'tagline_with_number' if RE_GENRE_TAGLINE.search(re.sub(r'(?i)^.*?(?:book|vol\.?|volume)\s*\w+\s*[:,]\s*', '', sub)) and not own_nm and re.search(r'(?i)litrpg|cultivation|xianxia|progression|isekai|fantasy|adventure', sub) \
                        else 'own_series_other_number' if own_nm else 'other_series_label'
                    flag(bk, f'sub_unmatched_label:{kind}', sfix, f"'{sub}'")
                if ns and (ns == nz(t) or (len(ns) >= 6 and f' {ns} ' in f' {nz(t)} ')): flag(bk, 'sub_repeats_title', sfix)
                elif (m602 := re.match(r'^(.+?)\s*:\s+(.+)$', sub.strip())) and nz(t) and nz(m602.group(1)) == nz(t) and len(nz(m602.group(2))) >= 3:
                    flag(bk, 'sub_repeats_title_prefix', None, f"-> '{m602.group(2)}'")  # F602
                if (efs_ := B.edition_free_series599(ser)) is not ser and B.series_label(B._label_text(sub), efs_) and not B.series_label(B._label_text(sub), ser):
                    flag(bk, 'sub_own_label_edition_series', 'clean_series_label_subtitle', f"'{sub}'")  # F599
                if B.fix_quotes604(sub) != sub: flag(bk, 'quotes_broken', 'fix_quotes604', f"'{sub}' -> '{B.fix_quotes604(sub)}'")  # F604
                if B.tagline_case609(sub) != sub: flag(bk, 'sub_tagline_case', 'tagline_case609', f"'{sub}' -> '{B.tagline_case609(sub)}'")  # F609
                if A.RE_GENERIC_SUBTITLE.fullmatch(sub.strip()): flag(bk, 'sub_generic', None, f"'{sub}' -> ''")  # F610
                if (b611_ := safe(B.bracket_own_label611, sub, ser)) and not b611_.startswith('ERR:'): flag(bk, 'sub_bracket_own_label', 'bracket_own_label611', f"'{sub}' -> '{b611_}'")  # F611 (ABS series, like the step)
                # F558 / F570-F573 / F575: the last subtitle step's own-series rules (ABS series for F570, like the step)
                if safe(B.series_tagline558, sub, ser_all) is True or safe(B.series_place575, sub, ser_all) is True:
                    flag(bk, 'sub_own_series_tagline', sfix, f"'{sub}'")
                elif safe(B.other_number_label570, sub, ser) is True: flag(bk, 'sub_own_label_other_number', 'other_number_label570', f"'{sub}'")
                elif safe(A.label_title_sub571, sub, t, ser_all) is True: flag(bk, 'sub_own_label_plus_title', 'label_title_sub571', f"'{sub}'")
                elif safe(B.range_label577, sub, ser_all) is True: flag(bk, 'sub_own_label_range', 'range_label577', f"'{sub}'")  # F577
                elif safe(B.own_range_label608, sub, ser_all) is True: flag(bk, 'sub_own_label_range', 'own_range_label608', f"'{sub}'")  # F608
                elif safe(B.universe_own_label598, sub, ser) is True:  # ABS series like the step: Drizzt's 'Forgotten Realms: The Sundering, Book 1' stays
                    flag(bk, 'sub_universe_own_label', 'clean_series_label_subtitle', f"'{sub}'")  # F578 / F598: any 1-4 word universe head
                elif isinstance(csl, str) and csl and not csl.startswith('ERR:') and nz(csl) != ns \
                        and re.search(r'(?i)\s[-–]\s*(?:books?|volume|vol\.)\s+\d+(?:\.\d+)?\s*$|,\s*(?:book|volume|vol\.)\s+\d+(?:\.\d+)?\s*\)\s*$', sub):
                    flag(bk, 'sub_own_number_tail', sfix, f"'{sub}' -> '{csl}'")
                elif isinstance(c58_ := safe(B.clean_series_label_subtitle, sub, ser, bk['language']), str) and c58_ and not c58_.startswith('ERR:') and nz(c58_) != ns \
                        and (B.joined_label_parts(sub) or re.match(r'(?i)^an?\s.+?\s*:\s+\S', sub) or re.match(r'(?i)^.+?\s*[,:]\s+an?\s', sub)):
                    flag(bk, 'sub_own_label_in_chain', 'clean_series_label_subtitle', f"'{sub}' -> '{c58_}'")  # F584 / F585 (ABS series, like the step)
                real_mk = bool(B._MARKETING.search(sub) or B.RE_DE_MARKETING.search(sub))
                if RE_GENRE_TAGLINE.match(sub) and not real_mk:
                    flag(bk, 'sub_genre_tagline', None, 'marketing_subtitle() would drop it (user: tagline as subtitle is OK)' if h['marketing_subtitle'] is True else '')
                elif real_mk or h['marketing_subtitle'] is True: flag(bk, 'sub_marketing', sfix, f"'{sub}'")
                if B._EDITION.search(sub) or RE_FORMAT_JUNK.search(sub) or re.fullmatch(r'(?i)\W*(?:light novel|novel|roman)\W*', sub):
                    flag(bk, 'sub_edition_or_format', sfix, f"'{sub}'")
                if re.search(r'_|[{}\[\]]|\b\d{2,3}\s?kbps\b|\b(?:mp3|m4b)\b|^\s*\d{1,3}\s*[-–.]\s|[-–:,]\s*$|\s{2,}', sub, re.I):
                    flag(bk, 'sub_file_junk', sfix, f"'{sub}'")
                if asub and nz(asub) != ns and B.clean_series_label_subtitle(asub, ser_all, bk['language']) == asub and not B.marketing_subtitle(asub):
                    flag(bk, 'sub_differs_audible', sfix, f"aud='{asub}'")
            elif asub and not lock_s:
                c = B.clean_series_label_subtitle(asub, ser_all, bk['language'])
                if c and c == asub and not B.marketing_subtitle(asub) and not RE_GENRE_TAGLINE.match(asub) and nz(asub) not in nz(t) \
                        and not A.RE_SERIES_LABEL_SUB.fullmatch(asub) and not A.RE_GENERIC_SUBTITLE.fullmatch(asub.strip()) and not re.search(r'\b\d+(?:-\d+)?\s*\]?\s*$', asub) \
                        and not any(B._same_series_name(asub, x['name']) or nz(x['name']) in nz(asub) for x in ser_all) and not re.search(r'(?i)\b(?:book|vol\.?|volume|band|teil|part|folge)\s*(?:\d+|[ivx]+|one|two|three|four|five|six|seven|eight|nine|ten)\b', asub):
                    flag(bk, 'sub_missing_audible_has', None, f"aud='{asub}'")

    # ---- siblings: same series, mixed 'Series: Title' prefix / own label
    for sid, lst in by_series.items():
        if len(lst) < 3: continue
        for kind, test in (('prefix', lambda bk, s: bool(A._prefix_named(bk['title'], s['name']) and nz(bk['title']) != nz(s['name']))),
                           ('label', lambda bk, s: bool(find_label(bk['title'], [s])))):
            has = [(bk, s) for bk, s in lst if test(bk, s)]
            if not has or len(has) == len(lst): continue
            minority_has = len(has) * 2 < len(lst)
            mino = has if minority_has else [x for x in lst if x not in has]
            for bk, s in mino:
                if bk['tags'] & TITLE_LOCKS: continue
                if not minority_has and kind == 'label' and (nz(bk['title']) == nz(s['name']) or B._same_series_name(bk['title'], s['name'])): continue  # vol 1 named like the series
                if any(f['flag'].startswith('sibling_') and f['note'].startswith(s['name']) for f in bk['flags']): continue
                tfix = next((k for k in ('title_series_tail', 'audible_title_label_cut', 'series_prefix_title') if bk['helpers'].get(k)), None)
                flag(bk, f"sibling_{kind}_{'has_minority' if minority_has else 'lacks_minority'}", tfix,
                     f"{s['name']}: {len(has)}/{len(lst)} with {kind}")
    audit_round6(books, flag)
    return groups


def audit_round6(books, flag):
    """Field loop titles round 6: F581 (one label form per series - the series task's harmonize_series_titles, dry), F582 / F586 (the last
    title / subtitle step's sibling rules; they read A.SERIES_BOOKS / A.SOURCE_STATE - filled from `books` for the call, then restored)."""
    by_key = {bk['key']: bk for bk in books}
    recs = [{'id': bk['key'], 'lib': bk['key'].split('_', 1)[0], 'title': bk['title'], 'series': [dict(x) for x in bk['series']], 'tags': set(bk['tags'])} for bk in books]
    ch = {}
    B.harmonize_series_titles({'abs_update': lambda iid, key, t, upd, old, src, *a, **k: ch.setdefault(iid, upd['title']) or True, 'dry_run': True}, recs)
    for k, new in ch.items(): flag(by_key[k], 'series_form_inconsistent', 'harmonize_series_titles', f"-> '{new}'")
    sb_, ss_ = dict(A.SERIES_BOOKS), dict(A.SOURCE_STATE)
    try:
        A.SERIES_BOOKS.clear(); A.SOURCE_STATE.clear()
        for bk in books:
            lib = bk['key'].split('_', 1)[0]
            A.SOURCE_STATE[bk['key']] = {'aud': {'title_raw': bk['aud_title'], 'subtitle_raw': bk['aud_sub']}}
            for s in bk['series']:
                A.SERIES_BOOKS.setdefault((lib, str(s['name']).strip().lower()), []).append({'key': bk['key'], 'title': bk['title'], 'num': s.get('sequence'), 'subtitle': bk['subtitle']})
        for bk in books:
            lib, t, sub = bk['key'].split('_', 1)[0], bk['title'], bk['subtitle']
            if t and not bk['tags'] & TITLE_LOCKS and not safe(A.own_prefix_title574, t, bk['series']) \
                    and isinstance(p := safe(A.own_part_prefix582, t, bk['series'], lib, bk['key']), str) and p and not p.startswith('ERR:'):
                flag(bk, 'title_own_part_prefix', 'own_part_prefix582', f"-> '{p}'")
            if not sub and not bk['tags'] & (SUB_LOCKS | TITLE_LOCKS):
                # F588: the book step's own F586 decision (the same function, the same inputs)
                cand = safe(A.genre_tagline586, lib, bk['key'], bk['series'], t, bk['aud_title'], bk['aud_sub'], bk.get('language'))
                if isinstance(cand, str) and cand and not cand.startswith('ERR:') \
                        and A.same_recording(bk.get('duration'), bk.get('narrators'), {'runtime_sec': bk.get('aud_rt'), 'narrators_raw': bk.get('aud_narr')}):
                    flag(bk, 'sub_missing_genre_tagline', None, f"aud='{cand}'")
            aser_ = [{'name': x['name'], 'part': x.get('sequence')} for x in bk.get('aud_series') or []]
            if not sub and not bk['tags'] & (SUB_LOCKS | TITLE_LOCKS) and bk['aud_title'] \
                    and isinstance(c594 := safe(A.subseries_label594, lib, bk['key'], bk['series'], t, bk['aud_title'], bk['aud_sub'], aser_), str) \
                    and c594 and not c594.startswith('ERR:'):
                flag(bk, 'sub_missing_subseries_label', 'subseries_label594', f"-> '{c594}'")  # F594
            elif not sub and not bk['tags'] & (SUB_LOCKS | TITLE_LOCKS) \
                    and isinstance(c607 := safe(A.subseries_label607, lib, bk['key'], bk['series'], bk['aud_sub'], aser_), str) and c607 and not c607.startswith('ERR:'):
                flag(bk, 'sub_missing_subseries_label', 'subseries_label607', f"-> '{c607}' (F607)")  # F607
            # F601 / F605 / F606: the book step's sibling title rules (the same functions, the same inputs)
            if t and not bk['tags'] & (TITLE_LOCKS | SUB_LOCKS) and isinstance(t601 := safe(A.series_name_title601, lib, bk['key'], bk['series'], t, sub), str) \
                    and t601 and not t601.startswith('ERR:'):
                flag(bk, 'title_series_name_volume_sub', 'series_name_title601', f"-> '{t601}'")
            elif t and not bk['tags'] & (TITLE_LOCKS | SUB_LOCKS) and not safe(A.own_prefix_title574, t, bk['series']) \
                    and isinstance(sp605 := safe(A.split_title605, lib, bk['key'], bk['series'], t, sub), tuple):
                flag(bk, 'title_split_like_series', 'split_title605', f"-> '{sp605[0]}' + '{sp605[1]}'")
            if t and not bk['tags'] & TITLE_LOCKS and isinstance(c606 := safe(A.title_case606, lib, bk['key'], bk['series'], t), str) and c606 and not c606.startswith('ERR:'):
                flag(bk, 'title_series_spelling', 'title_case606', f"-> '{c606}'")
            if t and not bk['tags'] & TITLE_LOCKS and bk['aud_title'] \
                    and isinstance(t597 := safe(A.label_title597, lib, bk['key'], bk['series'], t, bk['aud_title'], aser_), str) and t597 and not t597.startswith('ERR:'):
                flag(bk, 'title_bare_series_name', 'label_title597', f"-> '{t597}'")  # F597
            # F592: a prefix naming Audible's own name for the series ('Life Reset: Hobnobbing' on New Era Online #3) - F574's group
            if t and not bk['tags'] & TITLE_LOCKS and not any(f['flag'] == 'title_own_series_prefix' for f in bk.get('flags') or []) \
                    and (al_ := safe(A.aud_series_aliases592, lib, bk['key'], bk['series'], bk['aud_sub'])) and isinstance(al_, list) \
                    and isinstance(p592 := safe(A.own_prefix_title574, t, list(bk['series']) + al_), str) and p592 and not p592.startswith('ERR:'):
                flag(bk, 'title_own_series_prefix', 'own_prefix_title574', f"-> '{p592}' (F592: Audible's name of the series)")
    finally:
        A.SERIES_BOOKS.clear(); A.SERIES_BOOKS.update(sb_); A.SOURCE_STATE.clear(); A.SOURCE_STATE.update(ss_)


def bare_label_siblings(bk, books):
    """F559's sibling rule: the other library volumes of one of the book's series are mostly (>= half, at least one) titled with the
    bare label too (Sword Art Online 6.. with the arc as subtitle) - then a bare label title is the library's form, no error."""
    for s in bk['series']:
        oth = [b for b in books if b is not bk and any(x['id'] == s['id'] for x in b['series'])]
        lab = [b for b in oth if (fl := find_label(b['title'], [x for x in b['series'] if x['id'] == s['id']])) and fl[0] == 'only']
        if lab and len(lab) * 2 >= len(oth): return True
    return False


def error_flags(bk, books):
    """The book's flags of the 'Likely real errors' groups (JUDGEMENT 'error') - what the hourly import check reports for a new book."""
    out = []
    for f in bk.get('flags') or []:
        if JUDGEMENT.get(f['flag'], ('check', ''))[0] != 'error': continue
        if f['flag'] == 'title_series_label:only:audible_has_volume_name' and bare_label_siblings(bk, books): continue
        out.append(f)
    return out


def audit_keys(db_path, data_dir, keys):
    """Hourly import check: audit the libraries of `keys` ('<libraryId>_<itemId>') in the DB COPY at `db_path` (siblings need the whole
    library) -> {key: (book, [real-error flags])} for the keys with at least one real-error flag."""
    if os.path.basename(db_path) == 'absdatabase.sqlite' and '/audiobookshelf/' in db_path: raise SystemExit('refusing to open the live DB - make a copy')
    by_lib = defaultdict(set)
    for k in keys:
        if '_' in k: by_lib[k.split('_', 1)[0]].add(k)
    con = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    out = {}
    try:
        for lib, ks in by_lib.items():
            books, _ = load_books(con, lib, data_dir)
            audit(books)
            for bk in books:
                if bk['key'] in ks and (fl := error_flags(bk, books)): out[bk['key']] = (bk, fl)
    finally:
        con.close()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--db', default=os.getenv('FA_DB'))
    ap.add_argument('--data', default=os.getenv('FA_DATA', '/mnt/user/appdata/audiobookshelf/abs_scripts'))
    ap.add_argument('--out', default=os.getenv('FA_OUT', 'tests/private/field_audit'))
    ap.add_argument('--lib', default=os.getenv('FA_LIB', MAIN_LIB))
    a = ap.parse_args()
    if not a.db: sys.exit('--db (a COPY of absdatabase.sqlite) is required')
    if os.path.basename(a.db) == 'absdatabase.sqlite' and '/audiobookshelf/' in a.db: sys.exit('refusing to open the live DB - make a copy')
    con = sqlite3.connect(f'file:{a.db}?mode=ro', uri=True)
    try: books, skipped = load_books(con, a.lib, a.data)
    finally: con.close()
    groups = audit(books)

    # ---- output
    out_books = []
    os.makedirs(a.out, exist_ok=True)
    for bk in books:
        out_books.append({k: (sorted(v) if isinstance(v, set) else v) for k, v in bk.items() if k not in ('tags',)})
    flagged = [b for b in out_books if b['flags']]
    with open(os.path.join(a.out, 'titles_audit.json'), 'w', encoding='utf-8') as fh:
        json.dump({'library': a.lib, 'books': len(books), 'flagged': len(flagged), 'skipped': dict(skipped),
                   'groups': {g: len(v) for g, v in sorted(groups.items(), key=lambda x: -len(x[1]))}, 'items': flagged},
                  fh, ensure_ascii=False, indent=1)
    write_md(a, books, groups, skipped)
    print(f"{len(books)} books, {len(flagged)} flagged, {len(groups)} groups -> {a.out}")
    for g, v in sorted(groups.items(), key=lambda x: -len(x[1])):
        print(f"{len(v):5d}  gap {sum(1 for _, f in v if not f['helper']):5d}  {g}")


def write_md(a, books, groups, skipped):
    def ex(bk):
        sr = '; '.join(f"{s['name']} #{s.get('sequence') or '-'}" for s in bk['series']) or '-'
        cut = lambda x, n=60: (x[:n] + '…') if x and len(x) > n else (x or '-')
        return f"{cut(bk['title'])}{' / ' + cut(bk['subtitle'], 40) if bk['subtitle'] else ''} | {cut(bk['folder'])} | {cut(bk['aud_title'])} | {cut(sr, 50)}"
    rank = {'error': 0, 'check': 1, 'fine': 2}
    order = sorted(groups.items(), key=lambda x: (rank[JUDGEMENT.get(x[0], ('check', ''))[0]], -len(x[1])))
    L = [f"# Title/subtitle audit - main library ({len(books)} books, {sum(1 for b in books if b['flags'])} flagged)", '',
         f"Offline, read-only. 'gap' = no script helper would change it. Locked books skipped per field ({sum(1 for b in books if b['locks'])} with title/subtitle locks). {dict(skipped) or ''}", '']
    err = [(g, v) for g, v in order if JUDGEMENT.get(g, ('check', ''))[0] == 'error']
    fine = [(g, v) for g, v in order if JUDGEMENT.get(g, ('check', ''))[0] == 'fine']
    chk = [(g, v) for g, v in order if JUDGEMENT.get(g, ('check', ''))[0] == 'check']
    for head, lst in (('Likely real errors', err), ('Mixed - needs a closer rule', chk), ('Probably fine', fine)):
        L.append(f"**{head}:** " + ('; '.join(f"{g} {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})" + (f" - {JUDGEMENT[g][1]}" if g in JUDGEMENT and JUDGEMENT[g][1] else '') for g, v in lst) or '-'))
        L.append('')
    L.append('Examples: title / subtitle | folder | Audible | series [helper] note'); L.append('')
    for g, v in order:
        gap = sum(1 for _, f in v if not f['helper'])
        jd = JUDGEMENT.get(g, ('check', ''))[0]
        L.append(f"## [{jd}] {g} - {len(v)} (gap {gap}, =Audible {sum(1 for _, f in v if f['eq_aud'])}, =folder {sum(1 for _, f in v if f['eq_folder'])})")
        # most interesting first: no helper, not Audible's title, not the folder title; spread over series
        seen_, pick = set(), []
        for bk, f in sorted(v, key=lambda x: (x[1]['helper'] is not None, x[1]['eq_aud'], x[1]['eq_folder'], x[0]['title'])):
            sk_ = tuple(sorted(s_['name'] for s_ in bk['series'])) or (bk['title'],)
            if sk_ in seen_: continue
            seen_.add(sk_); pick.append((bk, f))
            if len(pick) == (1 if jd == 'fine' else 3 if jd == 'check' else 5): break
        for bk, f in pick:
            L.append(f"- {ex(bk)} [{f['helper'] or 'GAP'}] {f['note']}")
    with open(os.path.join(a.out, 'titles_audit.md'), 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(L).rstrip() + '\n')


if __name__ == '__main__':
    main()
