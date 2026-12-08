#!/usr/bin/env python3
"""OFFLINE publisher / language audit of the main library (field loop 'publisher / language' = books.publisher + books.language, 2026-12-08).

Read-only, no network. Flags every suspicious publisher and language and groups them by pattern, so one rule per group can be built.
For every flag it also says whether one of the script's own helpers would already fix it - a flag no helper covers is a GAP.

The user rules (CLAUDE.md / abs_ratings):
  - language: BOOK_LANGUAGES = the library's languages, English and German (user 2026-11-09: 'only German and English books, everything else
    is an error'); spelled out as LANGUAGE_MAP's names ('eng' / 'Deutsch' -> 'English' / 'German', round 7 + F553); Audible's product of the
    book's ASIN decides when ABS and Audible differ - language_verdict: title + narrator + series say whether the ABS language or the ASIN is
    wrong, nothing decides -> nothing changes; a series never mixes languages (language_consensus: 90 %, shared narrator); a book without a
    language takes Audible's, else its first author's (>= 3 books, all one language, F436). Store: English -> audible.com, German -> audible.de.
  - publisher: FILL ONLY WHEN EMPTY, from Audible's SAME recording (runtime within EDITION_FILL_MIN or same_recording_loose, F445); never from
    Hardcover (print edition). Repairs of a set value: HTML entities (F52), spaces ('Brilliance Audio '), Audible's placeholder text (F72), and
    an English recording carrying a foreign / comic edition's publisher (publisher loop 2026-11-15: "J'ai Lu", 'S. Fischer Verlag'). Another
    real publisher in ABS (file tags, an imprint) is NOT replaced - so a plain difference to Audible is 'check', not 'error'.

Helper coverage (abs_ratings' book step, simulated from the stored Audible product while it is the book's ASIN; library tasks):
  'book_step:language_from_audible'   empty / differing language -> Audible's (verdict 'abs_wrong' or empty), lock_language not set;
  'book_step:asin_other_language'     verdict 'asin_wrong': the step searches the edition in the book's language (the ASIN is what is wrong);
  'book_step:code_spelled_out'        'eng' / 'Deutsch' / 'en-US' -> LANGUAGE_MAP's name (also without Audible data);
  'book_step:author_language'         empty, no Audible language: the first author's >= 3 other books, all one language (F436);
  'series_task:language_consensus'    the series' language (>= 2 others, 90 %, shared narrator);
  'book_step:publisher_fill'          empty publisher -> Audible's of the same recording;
  'book_step:publisher_html' / 'book_step:publisher_spaces' / 'book_step:publisher_placeholder' / 'book_step:publisher_foreign_edition'.

Audible's publisher offline: source_state.json keeps no publisher, so (1) a stored product snapshot (tests/private/aud_products_*.json,
the newest, keyed by ASIN: publisher_name + language) and (2) the journal (changes.jsonl): the last 'audible_meta' publisher write of the
book - only while no ASIN change came after it. Language: source_state.json 'aud' (meta_raw.language, domain) while it is the book's ASIN,
else the snapshot.

Inputs from the DB copy: books (title, subtitle, language, publisher, tags = locks, asin, duration, narrators), libraryItems (relPath),
bookSeries / series, bookAuthors / authors.
Args (or env): --db COPY of absdatabase.sqlite (a slim copy is enough), --data abs_scripts dir, --products snapshot (optional), --out dir
-> pub_lang_audit.json + .md, --lib library id (default: main library).
  python tools/field_audit_pub_lang.py --db /w/slim.sqlite --data /d --out tests/private/field_audit
"""
import argparse, glob, html, json, os, re, sqlite3, sys
from collections import defaultdict, Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/cfg')
import abs_ratings as A  # noqa: E402
import abs_series as B  # noqa: E402

MAIN_LIB = '114068f9-142d-4524-b0ef-a349354b5f88'
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LANG_LOCKS = {'lock_language', 'lock_all', 'lock_metadata'}
PUB_LOCKS = {'lock_publisher', 'lock_all', 'lock_metadata'}
LIB_LANGS = tuple(x.strip() for x in os.getenv('FA_BOOK_LANGUAGES', 'English,German').split(',') if x.strip())  # user 2026-11-09
STORE = {'English': 'www.audible.com', 'German': 'www.audible.de'}
FILL_RT = int(getattr(A, 'EDITION_FILL_MIN', 10) * 60)
# the book step's foreign / comic edition test (abs_ratings, publisher loop 2026-11-15) - kept identical
FOREIGN_PUB_RE = re.compile(r"(?i)\b(?:verlag|editorial|[ée]ditions?|edizioni|j'ai lu|bastei|l[üu]bbe|heyne|goldmann|piper|carlsen|argon|comics?)\b")
FOREIGN_PUB_NEW_RE = re.compile(r"(?i)\b(?:verlag|editorial|[ée]ditions?|edizioni|comics?)\b")
FOREIGN_MARKET_RE = re.compile(r"(?i)\b(?:gmbh|deutschland|h[öo]rverlag|h[öo]rbuch\w*|verlag\w*|carlsen|hayabusa|l[üu]bbe|argon|osterwold\w*|espa[ñn]a|panini|ediciones|editora|editrice|uitgeverij|f[öo]rlag|bastei|heyne|goldmann|piper|cbj)\b")
# junk in a publisher value: a year, a copyright / phonogram sign, an edition / format word, a link
PRINT_PH_RE = re.compile(r'(?i)^\s*(?:independently published|independent publisher|createspace\b.*|self[- ]?published|unknown( publisher)?|n/?a|none|amazon digital services.*|kindle direct publishing|kdp)\s*$')
PUB_JUNK_RE = re.compile(r"(?i)©|℗|\(c\)|\(p\)|\bcopyright\b|(?<!\d)(?:1[89]|20)\d\d(?!\d)|\b(?:un)?abridged\b|\baudio\s*book\b|\bhörbuch\b|\(cd\)|\bcd\b|https?://|www\.|\.(?:com|de)\b")
# corporate / format words: two names equal without them are spellings of one publisher house ('Tantor Audio' / 'Tantor Media')
PUB_SUFFIX = {'inc', 'llc', 'ltd', 'limited', 'gmbh', 'co', 'company', 'corp', 'corporation', 'plc', 'kg', 'ag', 'the', 'and',
              'publishing', 'publishers', 'publisher', 'publications', 'audio', 'audiobooks', 'audiobook', 'media', 'books', 'press',
              'digital', 'studios', 'studio', 'entertainment', 'productions', 'group', 'verlag'}
GERMAN_TITLE_WORDS = {'der', 'das', 'dem', 'und', 'von', 'vom', 'zum', 'zur', 'unter', 'einer', 'eines', 'ein', 'eine', 'nicht', 'mit',
                      'auf', 'aus', 'über', 'für', 'gegen', 'zwischen', 'ist', 'sich', 'band', 'teil', 'buch', 'folge', 'chroniken',
                      'geschichte', 'reise', 'königin', 'könig', 'kinder', 'ende', 'macht', 'krieg', 'zeit', 'nacht', 'welt', 'schatten'}
ENGLISH_TITLE_WORDS = {'the', 'of', 'and', 'a', 'an', 'to', 'for', 'with', 'from', 'book', 'volume', 'part', 'chronicles', 'war', 'night'}

# my judgement per group - 'error' = likely real errors, 'check' = mixed / user decides, 'fine' = probably fine (informational)
JUDGEMENT = {
    'lang:empty': ('error', 'no language at all (the book step fills it from Audible, or from the first author\'s other books)'),
    'lang:non_canonical': ('error', "a language code / other spelling ('eng', 'en-US', 'Deutsch') instead of LANGUAGE_MAP's name"),
    'lang:not_library_language': ('error', 'a language outside BOOK_LANGUAGES (English, German) - user 2026-11-09: everything else is an error'),
    'lang:abs_wrong_vs_audible': ('error', "ABS language differs from Audible's product of the SAME ASIN, and title + narrator / series say the "
                                           "ABS language is the wrong one (language_verdict 'abs_wrong')"),
    'lang:asin_other_language': ('error', "ABS language differs from Audible's product of the ASIN and language_verdict says the ASIN is "
                                          "another language edition ('asin_wrong') - the ASIN is the error, the language is right"),
    'lang:series_mixed': ('error', "the book's language differs from its series (>= 2 other books, 90 % one language) and it shares a "
                                   "narrator with them - a series never mixes languages (language_consensus)"),
    'lang:german_title_on_english': ('error', 'a German title on a book marked English, and a second hint agrees (German subtitle / series / '
                                              "Audible title / book folder)"),
    'lang:vs_audible_unclear': ('check', "ABS and Audible's language differ, and nothing decides which is right (language_verdict 'unclear')"),
    'lang:german_title_on_english_maybe': ('check', 'a German-looking title on a book marked English with no second hint'),
    'lang:english_title_on_german': ('check', 'an English-looking title on a book marked German (German editions often keep the English '
                                              'title - Mistborn, Dune)'),
    'store:not_preferred': ('check', "the stored Audible product of the ASIN is not from the book language's store (English -> .com, "
                                     "German -> .de); the book step keeps another store only when the preferred one has no product"),
    'pub:empty_audible_has': ('error', "no publisher while Audible's product of the SAME ASIN names one (fill when empty)"),
    'pub:empty_no_source': ('check', 'no publisher, and no offline Audible publisher of the ASIN is known'),
    'pub:junk': ('error', "junk in the publisher (a year, ©/℗, 'Unabridged', 'Audiobook', a link)"),
    'pub:print_placeholder': ('error', "a print / self-publishing placeholder as publisher ('Independently Published', 'CreateSpace') while "
                                       "Audible's same product names the audiobook's publisher - the print edition's value (never from print)"),
    'pub:print_placeholder_no_source': ('check', "a print / self-publishing placeholder as publisher, Audible's publisher unknown offline"),
    'pub:people_list': ('error', "the publisher is a list of the book's narrators / authors (2+ of its people), not a company - unless "
                                 "Audible's product of the ASIN lists exactly that (Stain)"),
    'pub:html_or_spaces': ('error', 'HTML entity or extra spaces in the publisher (F52 / audit 2026-11-28)'),
    'pub:placeholder': ('error', "Audible's placeholder text as publisher ('ZZZ – Series Advisor Placeholder', F72)"),
    'pub:foreign_edition': ('error', "an English book with a foreign / comic / German-market edition's publisher ('Panini España', 'J'ai "
                                     "Lu', 'S. Fischer Verlag') while Audible's same product names another (publisher loop 2026-11-15)"),
    'pub:foreign_edition_no_source': ('check', "an English book with a foreign-market publisher, Audible's publisher of the ASIN unknown "
                                               "offline (Audible itself can list one: Atmende Bücher GmbH on The Griffin's Feather)"),
    'pub:from_replaced_asin': ('error', "the publisher was written from Audible for an EARLIER ASIN of the book, and Audible's product of the "
                                        "current ASIN names another publisher - another recording's detail"),
    'pub:vs_audible_other': ('check', "the publisher differs from Audible's product of the SAME ASIN (another house; by the user rule a set "
                                      "publisher stays - file tags / print imprint)"),
    'pub:vs_audible_spelling': ('check', "the same publisher as Audible's product of the ASIN, spelled differently (case / spaces / "
                                         "punctuation: 'HarperVoyager' vs 'Harper Voyager')"),
    'pub:vs_audible_imprint': ('fine', "the same house as Audible's product with another corporate word ('Tantor Media' vs 'Tantor Audio', "
                                       "'Blackstone Audio, Inc.' vs 'Blackstone Publishing')"),
    'pub:variant_spelling': ('error', "a spelling of a publisher that differs only by case / spaces / punctuation (plain_key, the code's own "
                                      "publisher comparison) from Audible's ONLY spelling of it (or, Audible unknown, the library's majority)"),
    'pub:variant_audible_consistent': ('check', "a variant of a publisher house ('Podium Publishing' next to 'Podium Audio') where Audible "
                                                "itself uses only the other spelling"),
    'pub:variant_audible_mixed': ('fine', 'a spelling Audible does not use, of a publisher house Audible itself spells in several ways '
                                          '(Tantor Audio / Tantor Media) - nothing to unify'),
    'pub:variant_unknown': ('check', 'a variant of a publisher house in the library; Audible\'s spelling of it is not known offline'),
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


def lang_name(raw):
    """abs_ratings.map_language (None for empty / 'und')."""
    try: return A.map_language(raw) if str(raw or '').strip() else None
    except Exception: return None


def clean_pub(p):
    return re.sub(r'\s+', ' ', html.unescape(str(p or ''))).strip()


def pub_key(p):
    """Spelling key: letters + digits, accents folded (abs_series.plain_key - the code's own publisher comparison, F99)."""
    return B.plain_key(clean_pub(p))


def house_key(p):
    """Publisher house: words without corporate / format words ('Tantor Audio' = 'Tantor Media' = 'tantor'). '' when nothing is left."""
    w = [x for x in re.findall(r'[a-z0-9äöüß]+', B.fold_accents(clean_pub(p).lower()) if hasattr(B, 'fold_accents') else clean_pub(p).lower())]
    k = ''.join(x for x in w if x not in PUB_SUFFIX)
    return k if len(k) >= 3 else pub_key(p)   # 'Ace Books' -> 'ace'; 'Der Hörverlag' keeps its whole name


def same_house(a, b):
    """One publisher house: equal house keys, one key the start of the other (>= 4 letters: 'GraphicAudio' / 'Graphic Audio LLC'), or one
    is a part of the other's list ('Seven Seas Entertainment' in 'Seven Seas Entertainment, Seven Seas Siren')."""
    ka, kb = house_key(a), house_key(b)
    if ka == kb: return True
    s, l = sorted((ka, kb), key=len)
    if len(s) >= 4 and l.startswith(s): return True
    parts = lambda p: {house_key(x) for x in re.split(r'\s*(?:,|;|&|\band\b)\s*', clean_pub(p)) if x.strip()}
    pa, pb = parts(a), parts(b)
    return (len(pa) > 1 or len(pb) > 1) and bool(pa & pb)


def words(t):
    return re.findall(r"[a-zäöüß]+", str(t or '').lower())


def german_signal(t):
    """A German-looking text: an umlaut / ß word or 2+ German function words, and no English function word."""
    w = words(t)
    if not w or any(x in ('the', 'of', 'and', 'an', 'to', 'for', 'with', 'from') for x in w): return False
    return any(re.search(r'[äöüß]', x) for x in w) or sum(x in GERMAN_TITLE_WORDS for x in w) >= 2 \
        or any(x in ('und', 'der', 'vom', 'zum', 'zur', 'einer', 'eines', 'nicht', 'über', 'für') for x in w)


def english_signal(t):
    """An English-looking text: 2+ English function words ('The Way of Kings') and no German one / umlaut."""
    w = words(t)
    if not w or german_signal(t) or any(x in GERMAN_TITLE_WORDS for x in w): return False
    return sum(x in ('the', 'of', 'and', 'to', 'for', 'with', 'from') for x in w) >= 2


# ---------------------------------------------------------------- input
def load_journal(data_dir):
    """changes.jsonl -> {key: [(ts, field, source, old, new)]} of publisher / language / asin writes (no dry runs), oldest first."""
    out = defaultdict(list)
    try:
        with open(os.path.join(data_dir, 'changes.jsonl'), encoding='utf-8') as fh:
            for line in fh:
                if '"publisher"' not in line and '"language"' not in line and '"asin"' not in line: continue
                try: d = json.loads(line)
                except Exception: continue
                if d.get('field') in ('publisher', 'language', 'asin') and not d.get('dry_run') and d.get('key'):
                    out[d['key']].append((str(d.get('ts') or ''), d['field'], str(d.get('source') or ''), d.get('old'), d.get('new')))
    except OSError: pass
    for v in out.values(): v.sort(key=lambda x: x[0])
    return out


def default_products():
    c = sorted(glob.glob(os.path.join(REPO, 'tests', 'private', 'aud_products_*.json')))
    return c[-1] if c else ''


def load_products(path):
    """Snapshot {asin: Audible product} -> {asin: {'publisher', 'language'}}. Missing file = {}."""
    out = {}
    for asin, p in (load_json(path, {}) if path else {}).items():
        if not isinstance(p, dict): continue
        pub = clean_pub(p.get('publisher_name'))
        if pub and A.placeholder_publisher(pub): pub = ''
        out[str(asin)] = {'publisher': pub, 'language': lang_name(p.get('language'))}
    return out


def load_books(con, lib, data_dir):
    """All books of library `lib` (DB COPY) + the stored sources -> (books, skipped)."""
    con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT li.id AS item_id, li.isMissing, li.relPath, b.id AS book_id, b.title, b.subtitle, b.language, b.publisher,
                                 b.tags, b.asin, b.duration, b.narrators FROM libraryItems li JOIN books b ON b.id = li.mediaId
                          WHERE li.libraryId = ? AND li.mediaType = 'book'""", (lib,)).fetchall()
    series_of = defaultdict(list)
    try:
        for r in con.execute("SELECT bs.bookId, bs.sequence, s.name FROM bookSeries bs JOIN series s ON s.id = bs.seriesId"):
            series_of[r['bookId']].append({'name': r['name'], 'sequence': r['sequence']})
    except sqlite3.Error: pass
    authors_of = defaultdict(list)
    try:
        for r in con.execute("SELECT ba.bookId, a.name FROM bookAuthors ba JOIN authors a ON a.id = ba.authorId"):
            authors_of[r['bookId']].append(r['name'] or '')
    except sqlite3.Error: pass
    ss = load_json(os.path.join(data_dir, 'source_state.json'), {})
    res = load_json(os.path.join(data_dir, 'results.json'), {})
    books, skipped = [], Counter()
    for r in rows:
        if r['isMissing']: skipped['missing'] += 1; continue
        key = f"{lib}_{r['item_id']}"
        try: tags = set(json.loads(r['tags'] or '[]'))
        except Exception: tags = set()
        aud = (ss.get(key) or {}).get('aud') or {}
        # F480 / F592: the stored product only while it is the book's ASIN (an 'other_edition' book: the related edition, not for language)
        if aud and str(aud.get('asin') or '') != str(r['asin'] or ''): aud = {}
        if aud and (res.get(key) or {}).get('status') == 'other_edition': aud = {}
        books.append(make_book(key, r['title'] or '', r['language'], r['publisher'], subtitle=r['subtitle'] or '', tags=tags,
                               asin=r['asin'] or '', duration=r['duration'], narrators=load_json_str(r['narrators']),
                               series=series_of.get(r['book_id'], []), authors=authors_of.get(r['book_id'], []), aud=aud,
                               path=r['relPath'] or '', pub_log=[x for x in (res.get(key) or {}).get('log') or [] if isinstance(x, str)
                                                                 and re.search(r'(?i)publisher(?!.s pack)', x)]))
    return books, skipped


def make_book(key, title, language='English', publisher='', subtitle='', tags=(), asin='', duration=3600, narrators=(), series=(),
              authors=(), aud=None, path='', aud_lang=None, aud_title=None, domain=None, runtime=None, pub_log=()):
    """A book dict like load_books builds (also for synthetic test rows). aud_lang / aud_title / domain build a minimal stored product."""
    if aud is None and (aud_lang is not None or aud_title is not None):
        aud = {'asin': asin, 'title_raw': aud_title if aud_title is not None else title, 'narrators_raw': list(narrators or []),
               'runtime_sec': runtime if runtime is not None else duration, 'domain': domain or 'www.audible.com',
               'meta_raw': {'language': aud_lang, 'series': []}}
    return dict(key=key, item_id=key.split('_', 1)[-1], title=title, subtitle=subtitle or '', language=language, publisher=publisher,
                tags=set(tags), asin=asin, duration=duration, narrators=list(narrators or []), authors=list(authors or []), aud=aud or {},
                path=path or '', pub_log=list(pub_log or []), series=[s if isinstance(s, dict) else {'name': s, 'sequence': None} for s in series or []])


def side_defaults(side=None):
    s = {'journal': {}, 'products': {}}
    s.update(side or {})
    return s


# ---------------------------------------------------------------- sources per book
def audible_language(bk, side):
    """(language, source) of Audible's product of the book's ASIN: the stored product, else the snapshot."""
    l = lang_name(((bk['aud'] or {}).get('meta_raw') or {}).get('language'))
    if l: return l, 'stored product'
    p = side['products'].get(bk['asin'] or '-')
    return (p['language'], 'snapshot') if p and p.get('language') else (None, '')


def audible_publisher(bk, side):
    """(publisher, source) of Audible's product of the book's ASIN: the snapshot, else the journal's last Audible write while no ASIN
    change came after it. ('', '') = unknown."""
    p = side['products'].get(bk['asin'] or '-')
    if p and p.get('publisher'): return p['publisher'], 'snapshot'
    j = side['journal'].get(bk['key']) or []
    last = None
    for ts, field, src, old, new in j:
        if field == 'publisher' and src == 'audible_meta' and new: last = (ts, clean_pub(new))
    if last and not any(f == 'asin' and ts > last[0] for ts, f, *_ in j): return last[1], 'journal'
    return '', ''


def publisher_from_old_asin(bk, side):
    """The journal wrote the CURRENT publisher from Audible, and the ASIN changed after that write -> (write ts, asin change) or None."""
    j = side['journal'].get(bk['key']) or []
    cur = clean_pub(bk['publisher'])
    w = [x for x in j if x[1] == 'publisher' and x[2] == 'audible_meta' and clean_pub(x[4]) == cur]
    if not w: return None
    later = [x for x in j if x[1] == 'asin' and x[0] > w[-1][0] and x[4]]
    return (w[-1][0], f"{later[-1][3] or '-'} -> {later[-1][4]}") if later else None


def same_rec_fill(bk):
    """abs_ratings' same_rec_fill_: runtime within EDITION_FILL_MIN (unknown runtime: yes) or same_recording_loose (F445)."""
    aud = bk['aud']
    if not aud: return False
    dur, rt = bk.get('duration'), aud.get('runtime_sec')
    if not (dur and rt) or abs(dur - rt) <= FILL_RT: return True
    try: return bool(A.same_recording_loose(dur, bk['narrators'], aud))
    except Exception: return False


# ---------------------------------------------------------------- audit
def audit(books, side=None):
    """Flags every book in place (bk['flags'], bk['lang_locked'], bk['pub_locked']) -> {group: [(book, flag)]}."""
    side = side_defaults(side)
    groups = defaultdict(list)

    def flag(bk, name, helper=None, note='', should=''):
        locked = bk['pub_locked'] if name.startswith('pub:') else bk['lang_locked']
        if locked or any(x['flag'] == name for x in bk['flags']): return
        f = {'flag': name, 'helper': helper, 'note': note, 'should': str(should or '')}
        bk['flags'].append(f); groups[name].append((bk, f))

    for bk in books:
        bk['flags'] = []
        lk = B.expand_locks(set(bk['tags']))
        bk['lang_locked'], bk['pub_locked'] = bool(lk & LANG_LOCKS), bool(lk & PUB_LOCKS)
        bk['lang'] = lang_name(bk['language'])
        bk['src_lang'], bk['src_pub'] = audible_language(bk, side)[1], audible_publisher(bk, side)[1]

    # first author -> Counter of library languages (F436's source, the canonical names only)
    by_author = defaultdict(Counter)
    for bk in books:
        if bk['authors'] and bk['lang'] in LIB_LANGS: by_author[B.name_key(bk['authors'][0])][bk['lang']] += 1

    def author_lang(bk):
        c = Counter(by_author.get(B.name_key(bk['authors'][0])) or {}) if bk['authors'] else Counter()
        if bk['lang'] in LIB_LANGS: c[bk['lang']] -= 1
        live = [l for l, n in c.items() if n > 0]
        return live[0] if len(live) == 1 and c[live[0]] >= 3 else None

    # ---------------- language
    for bk in books:
        raw = str(bk['language'] or '').strip()
        al, asrc = audible_language(bk, side)
        al_ok = al in LIB_LANGS
        if not raw or bk['lang'] is None:
            if al_ok and bk['aud']: hl, sh = 'book_step:language_from_audible', al
            elif author_lang(bk): hl, sh = 'book_step:author_language', author_lang(bk)
            else: hl, sh = None, (al if al_ok else '?')
            flag(bk, 'lang:empty', hl, f"language {raw!r}; Audible {al or '-'} ({asrc or 'no product'})", sh)
            continue
        if bk['lang'] not in LIB_LANGS:
            flag(bk, 'lang:not_library_language', 'book_step:asin_other_language' if al_ok and bk['aud'] else None,
                 f"language {raw!r}; Audible {al or '-'}", al if al_ok else '?')
            continue
        if raw != bk['lang']:
            hl = 'book_step:code_spelled_out' if raw.lower() in A.LANGUAGE_MAP else None
            flag(bk, 'lang:non_canonical', hl, f"language {raw!r}", bk['lang'])
        if al and al != bk['lang']:
            if bk['aud']:
                v = A.language_verdict(bk['title'], bk['narrators'], bk['aud'], False, [s.get('name') for s in bk['series']], abs_dur=bk['duration'])
            else: v = 'unclear'
            note = f"ABS {bk['lang']}, Audible {al} ({asrc}: {(bk['aud'] or {}).get('title_raw') or bk['asin']})"
            if v == 'abs_wrong': flag(bk, 'lang:abs_wrong_vs_audible', 'book_step:language_from_audible' if al_ok else None, note, al)
            elif v == 'asin_wrong': flag(bk, 'lang:asin_other_language', 'book_step:asin_other_language', note, f"{bk['lang']} (other ASIN)")
            else: flag(bk, 'lang:vs_audible_unclear', None, note, '?')
        dom = (bk['aud'] or {}).get('domain')
        if dom and STORE.get(bk['lang']) and dom != STORE[bk['lang']] and al in (bk['lang'], None):
            flag(bk, 'store:not_preferred', None, f"{bk['lang']} book, product {bk['asin']} from {dom}", STORE[bk['lang']])

    # a series never mixes languages (language_consensus: >= 2 others, 90 % one language, a shared real narrator)
    nk = lambda xs: {k for x in xs or [] if x and (k := B.name_key(x)) and k not in ('fullcast', 'various', 'variousnarrators', 'unknown', 'multiplenarrators')}
    by_series = defaultdict(list)
    for bk in books:
        for s in bk['series']:
            if s.get('name'): by_series[B.series_key(s['name'])].append(bk)
    for bk in books:
        if bk['lang'] not in LIB_LANGS: continue
        votes = []
        for s in bk['series']:
            o = [x for x in by_series.get(B.series_key(s.get('name') or ''), []) if x is not bk and x['lang'] in LIB_LANGS]
            if len(o) < 2: continue
            t, n = Counter(x['lang'] for x in o).most_common(1)[0]
            if n >= 0.9 * len(o): votes.append((t, s['name'], [x for x in o if x['lang'] == t]))
        if not votes or bk['lang'] in {v[0] for v in votes} or len({v[0] for v in votes}) > 1: continue
        t, sname, same = votes[0]
        shared = any(nk(x['narrators']) & nk(bk['narrators']) for x in same)
        if shared: flag(bk, 'lang:series_mixed', 'series_task:language_consensus', f"series '{sname}': {len(same)} other books {t}, shared narrator", t)

    # title language
    for bk in books:
        if bk['lang'] == 'English' and german_signal(bk['title']):
            hints = []
            if german_signal(bk['subtitle']): hints.append(f"subtitle '{bk['subtitle']}'")
            hints += [f"series '{s['name']}'" for s in bk['series'] if german_signal(s.get('name'))]
            if german_signal((bk['aud'] or {}).get('title_raw')): hints.append(f"Audible title '{bk['aud']['title_raw']}'")
            if german_signal(os.path.basename(bk['path'] or '')) and os.path.basename(bk['path'] or '') != bk['title']:
                hints.append(f"folder '{os.path.basename(bk['path'])}'")
            al, _ = audible_language(bk, side)
            hl = 'book_step:language_from_audible' if al == 'German' and bk['aud'] else None
            flag(bk, 'lang:german_title_on_english' if hints else 'lang:german_title_on_english_maybe', hl,
                 f"title '{bk['title']}'" + (f"; {'; '.join(hints)}" if hints else '') + f"; Audible {al or '-'}", 'German?')
        elif bk['lang'] == 'German' and english_signal(bk['title']):
            al, _ = audible_language(bk, side)
            flag(bk, 'lang:english_title_on_german', None, f"title '{bk['title']}'; Audible {al or '-'}", 'English?' if al != 'German' else 'German (ok?)')

    # ---------------- publisher
    aud_names = defaultdict(Counter)     # house key -> Audible's spellings (snapshot + journal Audible writes)
    for p in side['products'].values():
        if p.get('publisher'): aud_names[house_key(p['publisher'])][p['publisher']] += 1
    for j in side['journal'].values():
        for ts, field, src, old, new in j:
            if field == 'publisher' and src == 'audible_meta' and new and not A.placeholder_publisher(new):
                aud_names[house_key(new)][clean_pub(new)] += 1
    for bk in books:
        raw = bk['publisher'] if bk['publisher'] is not None else ''
        cur = clean_pub(raw)
        ap, psrc = audible_publisher(bk, side)
        why_log = f"; last run: {bk['pub_log'][-1].strip()[:90]}" if bk.get('pub_log') else ''
        if not cur:
            if ap:
                hl = 'book_step:publisher_fill' if bk['aud'] and same_rec_fill(bk) else None
                flag(bk, 'pub:empty_audible_has', hl, f"Audible ({psrc}) of {bk['asin']}: '{ap}'" + ('' if hl else
                     ' (no stored product of this ASIN / another recording: the step needs a live match)') + why_log, ap)
            else:
                flag(bk, 'pub:empty_no_source', None, f"ASIN {bk['asin'] or '-'}; no offline Audible publisher{why_log}", '?')
            continue
        if A.placeholder_publisher(cur):
            flag(bk, 'pub:placeholder', 'book_step:publisher_placeholder', f"publisher {raw!r}", ap or '(empty)'); continue
        if html.unescape(str(raw)) != str(raw):
            flag(bk, 'pub:html_or_spaces', 'book_step:publisher_html', f"publisher {raw!r}", cur)
        elif str(raw) != str(raw).strip() or re.search(r'\s{2,}', str(raw)):
            flag(bk, 'pub:html_or_spaces', 'book_step:publisher_spaces' if str(raw) != str(raw).strip() else None, f"publisher {raw!r}", cur)
        if PUB_JUNK_RE.search(cur):
            flag(bk, 'pub:junk', None, f"publisher {raw!r}" + (f"; Audible '{ap}'" if ap else ''), ap or re.sub(r'\s*[,;(]?\s*(?:©|℗)?\s*(?:1[89]|20)\d\d\)?', '', cur).strip() or '?')
        if PRINT_PH_RE.search(cur):
            if ap and not PRINT_PH_RE.search(ap): flag(bk, 'pub:print_placeholder', None, f"publisher '{cur}', Audible ({psrc}) of {bk['asin']}: '{ap}'", ap)
            else: flag(bk, 'pub:print_placeholder_no_source', None, f"publisher '{cur}'; ASIN {bk['asin'] or '-'}", '?')
            continue
        people = {B.name_key(x) for x in bk['narrators'] + bk['authors'] if x}
        parts = [x.strip() for x in re.split(r'\s*(?:,|;|&|\band\b)\s*', cur) if x.strip()]
        if len(parts) >= 2 and sum(B.name_key(x) in people for x in parts) >= 2 and ap != cur:   # Audible's own value stays
            flag(bk, 'pub:people_list', None, f"publisher '{cur}' = {sum(B.name_key(x) in people for x in parts)} of the book's narrators / authors",
                 ap or '?'); continue
        # an English book with a foreign-market edition's publisher (the code's test + German / Spanish market words it misses:
        # 'Panini España', 'Hayabusa'); Audible's own publisher of this ASIN in such a market (Atmende Bücher GmbH) is right
        if bk['lang'] in ('English', None) and (FOREIGN_PUB_RE.search(cur) or FOREIGN_MARKET_RE.search(cur)):
            if not ap: flag(bk, 'pub:foreign_edition_no_source', None, f"publisher '{cur}' on an English book; ASIN {bk['asin'] or '-'}", '?'); continue
            if ap == cur or FOREIGN_MARKET_RE.search(ap) or FOREIGN_PUB_NEW_RE.search(ap): continue
            same = bool(bk['aud']) and bool(A.same_recording(bk['duration'], bk['narrators'], bk['aud']))
            hl = 'book_step:publisher_foreign_edition' if same and FOREIGN_PUB_RE.search(cur) else None
            flag(bk, 'pub:foreign_edition', hl, f"publisher '{cur}', Audible ({psrc}) of {bk['asin']}: '{ap}'" +
                 ('' if hl else ' (the step\'s word list misses it)' if not FOREIGN_PUB_RE.search(cur) else ' (not the same recording offline)'), ap)
            continue
        if not ap or ap == cur: continue
        if pub_key(cur) == pub_key(ap):
            flag(bk, 'pub:vs_audible_spelling', None, f"publisher '{cur}', Audible ({psrc}) '{ap}'", ap)
        elif same_house(cur, ap):
            flag(bk, 'pub:vs_audible_imprint', None, f"publisher '{cur}', Audible ({psrc}) '{ap}'", ap)
        elif (old := publisher_from_old_asin(bk, side)):
            flag(bk, 'pub:from_replaced_asin', None, f"publisher '{cur}' written {old[0][:10]} for an earlier ASIN (ASIN {old[1]}); "
                                                     f"Audible ({psrc}) of {bk['asin']}: '{ap}'", ap)
        else:
            flag(bk, 'pub:vs_audible_other', None, f"publisher '{cur}', Audible ({psrc}) of {bk['asin']}: '{ap}'", ap + '?')

    # spelling variants of one publisher house across the library - only a spelling Audible itself does not use
    lib_names = defaultdict(Counter)
    for bk in books:
        cur = clean_pub(bk['publisher'])
        if cur and not PRINT_PH_RE.search(cur): lib_names[house_key(cur)][cur] += 1
    for bk in books:
        cur = clean_pub(bk['publisher'])
        if not cur or PRINT_PH_RE.search(cur) or A.placeholder_publisher(cur): continue
        if any(f['flag'] in ('pub:vs_audible_imprint', 'pub:people_list') for f in bk['flags']): continue   # judged against its own product
        hk = house_key(cur)
        au = aud_names.get(hk) or Counter()
        if cur in au: continue                                                  # Audible itself spells it so
        others = ', '.join(f"'{n}' {c}" for n, c in lib_names[hk].most_common() if n != cur)
        note = f"'{cur}' ({lib_names[hk][cur]}) next to {others or '-'}; Audible spells it: {', '.join(sorted(au)) or '-'}"
        same_key = sorted({n for n in au if pub_key(n) == pub_key(cur)})
        if len(same_key) == 1: flag(bk, 'pub:variant_spelling', None, note, same_key[0])
        elif same_key: flag(bk, 'pub:variant_audible_mixed', None, note)
        elif len(au) == 1: flag(bk, 'pub:variant_audible_consistent', None, note, next(iter(au)) + '?')
        elif au: flag(bk, 'pub:variant_audible_mixed', None, note)
        elif len(lib_names[hk]) >= 2:
            top, n_top = lib_names[hk].most_common(1)[0]
            if top == cur: continue
            if pub_key(top) == pub_key(cur) and n_top > lib_names[hk][cur]: flag(bk, 'pub:variant_spelling', None, note + ' (library majority)', top)
            else: flag(bk, 'pub:variant_unknown', None, note, top + '?')
    return groups


def error_flags(bk):
    """The book's flags of the 'Likely real errors' groups (JUDGEMENT 'error') - what the nightly audit reports."""
    return [f for f in bk.get('flags') or [] if JUDGEMENT.get(f['flag'], ('check', ''))[0] == 'error']


def run_audit(db_path, data_dir, lib=MAIN_LIB, products=None):
    if os.path.basename(db_path) == 'absdatabase.sqlite' and '/audiobookshelf/' in db_path: raise SystemExit('refusing to open the live DB - make a copy')
    con = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    try: books, skipped = load_books(con, lib, data_dir)
    finally: con.close()
    prod_path = default_products() if products is None else products
    side = {'journal': load_journal(data_dir), 'products': load_products(prod_path)}
    skipped['snapshot_products'] = len(side['products'])
    groups = audit(books, side)
    return books, skipped, groups


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--db', default=os.getenv('FA_DB'))
    ap.add_argument('--data', default=os.getenv('FA_DATA', '/mnt/user/appdata/audiobookshelf/abs_scripts'))
    ap.add_argument('--products', default=os.getenv('FA_PRODUCTS'))
    ap.add_argument('--out', default=os.getenv('FA_OUT', 'tests/private/field_audit'))
    ap.add_argument('--lib', default=os.getenv('FA_LIB', MAIN_LIB))
    a = ap.parse_args()
    if not a.db: sys.exit('--db (a COPY of absdatabase.sqlite) is required')
    books, skipped, groups = run_audit(a.db, a.data, a.lib, a.products)
    os.makedirs(a.out, exist_ok=True)
    flagged = [{k: (sorted(v) if isinstance(v, set) else v) for k, v in bk.items() if k not in ('tags', 'aud')} for bk in books if bk['flags']]
    with open(os.path.join(a.out, 'pub_lang_audit.json'), 'w', encoding='utf-8') as fh:
        json.dump({'library': a.lib, 'books': len(books), 'flagged': len(flagged), 'skipped': dict(skipped),
                   'groups': {g: len(v) for g, v in sorted(groups.items(), key=lambda x: -len(x[1]))}, 'items': flagged},
                  fh, ensure_ascii=False, indent=1, default=str)
    write_md(a, books, groups, skipped)
    print(f"{len(books)} books, {len(flagged)} flagged, {len(groups)} groups -> {a.out}")
    for g, v in sorted(groups.items(), key=lambda x: -len(x[1])):
        print(f"{len(v):5d}  gap {sum(1 for _, f in v if not f['helper']):5d}  [{JUDGEMENT.get(g, ('check', ''))[0]}] {g}")


def write_md(a, books, groups, skipped):
    cut = lambda x, n=60: (x[:n] + '…') if x and len(x) > n else (x or '-')
    rank = {'error': 0, 'check': 1, 'fine': 2}
    jd = lambda g: JUDGEMENT.get(g, ('check', ''))[0]
    order = sorted(groups.items(), key=lambda x: (rank[jd(x[0])], -len(x[1])))
    langs = Counter(str(b['language'] or '') or '(empty)' for b in books)
    L = [f"# Publisher / language audit - main library ({len(books)} books, {sum(1 for b in books if b.get('flags'))} flagged)", '',
         "Offline, read-only. Rules: language = English / German only, spelled out (LANGUAGE_MAP), Audible's product of the same ASIN decides "
         "(language_verdict), a series never mixes languages; publisher = fill only when empty from Audible's same recording, repairs only "
         "for HTML / spaces / placeholder / a foreign edition's publisher on an English book. 'GAP' = no script helper would change it offline. "
         f"Locked books skipped per field (language {sum(1 for b in books if b.get('lang_locked'))}, publisher "
         f"{sum(1 for b in books if b.get('pub_locked'))}). Languages: {dict(langs)}. {dict(skipped) or ''}",
         f"Offline Audible sources: language {dict(Counter(b.get('src_lang') or 'none' for b in books))}, publisher "
         f"{dict(Counter(b.get('src_pub') or 'none' for b in books))}.", '']
    for head, j in (('Likely real errors', 'error'), ('Mixed - needs a closer rule / user decision', 'check'), ('Probably fine', 'fine')):
        lst = [(g, v) for g, v in order if jd(g) == j]
        L.append(f"**{head}:** " + ('; '.join(f"{g} {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})" for g, v in lst) or '-'))
        L.append('')
    L.append('Examples: title | language | publisher -> should [helper] evidence'); L.append('')
    for g, v in order:
        j = jd(g)
        L.append(f"## [{j}] {g} - {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})")
        if JUDGEMENT.get(g, ('', ''))[1]: L.append(f"_{JUDGEMENT[g][1]}_"); L.append('')
        pick = sorted(v, key=lambda x: (x[1]['helper'] is not None, x[0]['title']))[:{'error': 40, 'check': 25, 'fine': 8}[j]]
        for bk, f in pick:
            L.append(f"- {cut(bk['title'], 50)} | {bk['language'] or '-'} | {cut(str(bk['publisher'] or '-'), 40)} -> {f['should'] or '-'} "
                     f"[{f['helper'] or 'GAP'}] {f['note']}")
        if len(v) > len(pick): L.append(f"- … {len(v) - len(pick)} more")
        L.append('')
    with open(os.path.join(a.out, 'pub_lang_audit.md'), 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(L).rstrip() + '\n')


if __name__ == '__main__':
    main()
