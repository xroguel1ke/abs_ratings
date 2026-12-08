#!/usr/bin/env python3
"""OFFLINE author audit of the main library (field loop 'authors', 2026-12-08).

Read-only, no network. Flags every suspicious author entry and groups them by pattern, so one rule per group can be built.
For every flag it also says whether one of the script's own helpers would already fix it - a flag no helper covers is a GAP.
Helper coverage:
  'series_task:author_normalize' = find_author_fixes (accent form / most used spelling per author_key, 'By:' prefix, Audible author
      record proof, middle initial in the same series - initials=NEW_RULES_LIBRARY) with merge_decisions.json, audible_authors.json and
      role_credits.json - run DRY offline on copies of the books;
  'series_task:role_credits' = remove_role_credits ('X - translator' / a role name that is nowhere the first author; never the last
      author; new_rules_library on) - run DRY offline;
  'book_step:...' = the book step's Audible author rules with their own conditions, simulated from the stored Audible product (the step
      needs a live match and cannot run offline): fill_empty (no ABS author), role_on_product (Audible credits this person with a role on
      THIS product), joined_split (F167 'A/B', 'A; B'), co_author (Audible's co-author of the same recording / runtime 5 min + narrator,
      not a role name, not one you removed - user 2026-11-24, F371 taken back), author_order (main_author_first: Audible's first author first).
  'review_list' = the book step puts it on the review list (same recording, no author in common) - nothing is written, still a GAP.
  Hardcover authors are not used: hardcover_cache.json keeps only id / slug / genre votes (no contributions).

Inputs from the DB copy: books (title, tags = locks, asin, duration, narrators), libraryItems.relPath (the first path part is the
author folder '<author>/...', renamed from ABS data on 2026-11-17 - it can be stale), bookAuthors (+ createdAt = ABS's author order,
the slim copy keeps it since field loop 'authors') / authors. From the abs_scripts dir: source_state.json (Audible's authors_raw /
narrators_raw / runtime_sec - only while the stored product is the book's ASIN, the F480 rule), results.json (other_edition),
merge_decisions.json, audible_authors.json, role_credits.json, user_drops.json.

User rules (authors): only real authors (no translator / illustrator / editor / narrator credit, REMOVE_ROLE_CREDITS); an anthology's
editor named first by Audible is its main author; the main author stands first (user 2026-11-29); Audible's co-authors of the same
recording are added (user 2026-11-24) unless you removed them; one spelling per author (accent form, else the most used one); a person
is never replaced automatically (review list).

Args (or env): --db COPY of absdatabase.sqlite (a slim copy is enough), --data abs_scripts dir, --out dir -> authors_audit.json + .md,
--lib library id (default: main library).
  python tools/field_audit_authors.py --db /w/slim.sqlite --data /d --out tests/private/field_audit
"""
import argparse, copy, json, os, re, sqlite3, sys
from collections import defaultdict, Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/cfg')
import abs_ratings as A  # noqa: E402
import abs_series as B  # noqa: E402

MAIN_LIB = '114068f9-142d-4524-b0ef-a349354b5f88'
AUTH_LOCKS = {'lock_authors', 'lock_all', 'lock_metadata'}
SAME_RT = 120     # same recording: runtime within 2 min (same_recording)
CLOSE_RT = 300    # the 'Lucifer's Hammer' co-author rule: runtime within 5 min + a shared narrator
RE_JOIN = re.compile(r'\s*;\s*|\s*/\s*|\s+&\s+|\s+(?:and|und)\s+')
RE_TRAIL = re.compile(r'[,;:\-–—/&+]\s*$|^\s*[.,;:\-–—/&+]')
RE_TRAIL_OK = re.compile(r'(?:\b[A-Z]|\b(?:Jr|Sr|St|Dr|Mr|Mrs|Ms|Prof))\.$')
RE_TITLE = re.compile(r'^(?:Dr|Prof|Professor|Sir|Mr|Mrs|Ms|Dame|Rev|Lord|Lady)\.?\s+(?=\S)', re.I)
RE_COMPANY = re.compile(r'(?i)\b(?:books|publishing|publishers?|press|studios?|media|audio|entertainment|productions|publications|llc|inc|ltd|gmbh|verlag)\b')
RE_ROLE_WORD = re.compile(r'(?i)\b(?:translat\w*|illustrat\w*|edited\s+by|editor|foreword|afterword|introduction|narrat\w*|read\s+by|'
                          r'übersetz\w*|herausgeb\w*|hrsg|sprecher\w*|vorwort|nachwort)\b')
RE_PAREN_ROLE = re.compile(r'(?i)[(\[]\s*(?:\w+\s+)?(?:translat\w*|illustrat\w*|editor|edited|foreword|afterword|introduction|preface|contributor|'
                           r'narrat\w*|adapt\w*|übersetz\w*|herausgeb\w*|vorwort|nachwort)\b[^)\]]*[)\]]')
SUFFIX_RE = re.compile(r'(?i),?\s+\b(?:jr|sr|iii|ii|iv)\b\.?$')

# my judgement per group - 'error' = likely real errors, 'check' = mixed / user decides, 'fine' = probably fine (informational)
JUDGEMENT = {
    'empty:audible': ('error', "no author, Audible's product of this ASIN names them (fill_empty)"),
    'empty:folder': ('error', "no author, the author folder names one (Audible does not)"),
    'empty:no_source': ('check', 'no author and no source names one'),
    'vs_audible:role_on_product': ('error', "an ABS author Audible credits with a ROLE on this product ('Ken Liu - translator')"),
    'vs_audible:narrator_as_author': ('error', "a narrator of the book (ABS or Audible) listed as author, Audible's product does not credit them as author"),
    'vs_audible:missing_coauthor': ('error', "Audible's same recording (or runtime 5 min + narrator) lists a co-author ABS lacks - no role name, not removed by you"),
    'vs_audible:missing_coauthor_other_recording': ('check', "Audible's product of this ASIN lists a co-author ABS lacks, another recording (runtime / narrator differ)"),
    'vs_audible:missing_user_dropped': ('fine', "Audible lists an author you removed (user_drops.json)"),
    'vs_audible:typo': ('error', "an author spelled one letter off from Audible's same product, Audible's form is the library's (or ABS's form is used once only)"),
    'vs_audible:spelling': ('check', "an author spelled differently from Audible's product (match_author agrees: initials / middle name / transliteration)"),
    'vs_audible:accent_missing_folder_agrees': ('error', "ABS lacks the accents Audible's product AND the author folder have ('Derek Kunsken' / 'Künsken')"),
    'vs_audible:accent_missing': ('check', "ABS lacks accents Audible's product has (the folder does not confirm)"),
    'vs_audible:accent_extra': ('fine', "ABS has accents Audible's product lacks ('Kurmaić' / 'Kurmaic') - the accent form wins (find_author_fixes)"),
    'vs_audible:romanised': ('fine', "ABS romanised name, Audible's product in another script ('Rifujin na Magonote' / '理不尽な孫の手')"),
    'vs_audible:missing_role_name': ('fine', "Audible lists a co-author ABS lacks who is a role name elsewhere (light-novel illustrators) - kept out on purpose (F74)"),
    'vs_audible:missing_company': ('fine', "Audible lists a company ('Portal Books') as co-author - never added"),
    'vs_audible:missing_coauthor_handle': ('check', "Audible lists a one-word / digit co-author ABS lacks ('Thundamoo', 'puddles4263') - pen name of the author or a real co-writer"),
    'vs_audible:style': ('fine',"only initials spacing / case / accents differ from Audible ('J.R.R.' / 'J. R. R.') - the library's one form wins"),
    'vs_audible:extra_name': ('check', "ABS names an author Audible's product does not (no role, no narrator)"),
    'vs_audible:disjoint_same_recording': ('check', "no author in common with Audible's SAME recording - the book step puts it on the review list"),
    'vs_audible:disjoint': ('check', "no author in common with Audible's product of this ASIN (another recording)"),
    'vs_audible:order': ('error', "Audible's first author is not ABS's first (main author first, user 2026-11-29; also when spelled otherwise)"),
    'role:suffix': ('error', "a role suffix in the name ('X - translator', '- illustrator', '- editor', 'author/editor')"),
    'role:known_role_name': ('error', "a name credited as translator / illustrator / editor elsewhere (role_credits.json), never a first author, next to a real author"),
    'role:known_role_name_check': ('check', "a role name (role_credits.json) as author - first author somewhere / the only author"),
    'role:role_credits_would_drop': ('check', "remove_role_credits (series task) would drop this name - a role name elsewhere, but Audible's product lists it as a plain author (illustrator credited as author?)"),
    'role:role_word':('error', "a role word inside the name ('Translated by', 'Foreword', 'Narrator')"),
    'dup:same_person': ('error', 'the same author twice on one book (same name up to initials / accents / case)'),
    'dup:variant': ('check', "two near-identical names on one book ('Michael T Anderle' + 'Michael Anderle')"),
    'spelling:minority_form': ('error', "another spelling of an author than the library's dominant one (initials spacing, case, accents)"),
    'spelling:tie': ('check', 'two spellings of one author, equally often'),
    'spelling:kept_apart': ('fine', "two spellings you decided to keep apart (merge_decisions 'keep')"),
    'spelling:typo_dominant': ('error', "one letter off from an author of 3+ books, the rare form is on 1 book ('Nora Roberst' / 'Roberts')"),
    'spelling:near_variant': ('check', "one word spelled differently, the other form dominates - maybe two people"),
    'spelling:middle_name': ('check', "with / without a middle initial or name ('James Hunter' / 'James A. Hunter')"),
    'spelling:initial_vs_first': ('check', "first name written out vs initial ('J. Smith' / 'John Smith') - the review list"),
    'spelling:name_order': ('check', "the same name in another order ('Isshiki Ichika' / 'Ichika Isshiki')"),
    'spelling:suffix': ('check', "'Jr.' / 'III' present on some books only"),
    'junk:joined_known': ('error', "'A & B' / 'A; B' / 'A/B' in ONE entry, both parts are authors elsewhere in the library"),
    'junk:joined': ('check', "'A & B' / 'A and B' in one entry - a writing team ('Ilona Andrews' style) or two people"),
    'junk:credit_prefix': ('error', "'By:' / 'Author:' glued to the name"),
    'junk:brackets': ('error', "brackets in the name ('Name (Author)', '[Translator]')"),
    'junk:punctuation': ('error', 'leading / trailing punctuation or separator'),
    'junk:whitespace': ('error', 'leading / trailing / double spaces'),
    'junk:title_inconsistent': ('error', "'Dr.' / 'Prof.' title on some books, the same name without it on others"),
    'junk:title': ('fine', "an author with a title ('Dr.') - the same everywhere"),
    'junk:company': ('check', "a company word in the name ('... Publishing', 'Audio', 'LLC') - publisher credit or pen name"),
    'junk:case': ('check', 'all lower case / ALL CAPS name'),
    'junk:digits': ('check', 'digits in the name (a pen name / user handle, or file-tag junk)'),
    'folder:other_author': ('error', "the author folder names an author of the book who is not first, Audible's first author is the folder's"),
    'folder:coauthor_first': ('check', "the author folder names an author of the book who is not first in ABS (Audible does not decide)"),
    'folder:spelling_folder_dominant': ('error', "folder and ABS spell the first author differently (one word), the folder's form is the library's form"),
    'folder:spelling': ('check', "folder and ABS spell the first author differently (one word / middle name / transliteration)"),
    'folder:accent': ('check', "folder and ABS differ only in accents / umlaut transliteration ('Künsken' / 'Kunsken')"),
    'folder:not_author': ('check', "the author folder names nobody of the book's authors (Audible does not decide)"),
    'folder:stale': ('fine', "the author folder differs, Audible's product agrees with ABS (folder stale / series editor folder)"),
    'series:lacks_main_author': ('check', "a series volume without the series' main author (an author of most other volumes)"),
    'series:lacks_coauthor': ('check', "a series volume lacks a co-author credited on 75 % of the other volumes (3+)"),
}


# ---------------------------------------------------------------- helpers
def fold(s): return A.fold_accents_s(str(s or ''))


def ak(n): return B.author_key(str(n or ''))


def nk(n): return B.name_key(n)


def load_json(path, default):
    try:
        with open(path, encoding='utf-8') as fh: return json.load(fh)
    except Exception: return default


def load_json_str(s):
    try:
        v = json.loads(s) if s else []
        return [str(x) for x in v] if isinstance(v, list) else []
    except Exception: return []


def folder_author(rel):
    """The first path part of the book folder ('<author>/<series>/<NN> - <title> {narr}') or None (book directly in the library root)."""
    parts = [p for p in str(rel or '').replace('\\', '/').strip('/').split('/') if p]
    return parts[0] if len(parts) >= 2 else None


def rt_diff(bk):
    a = bk['aud']
    if not (bk['duration'] and a.get('runtime_sec')): return None
    return abs(float(bk['duration']) - float(a['runtime_sec']))


def typo(a, b):
    """Same first names, last name one letter off (the book step's typo_ rule)."""
    ta, tb = fold(a).lower().split(), fold(b).lower().split()
    return len(ta) == len(tb) >= 2 and ta[:-1] == tb[:-1] and ta[-1] != tb[-1] and ta[-1][0] == tb[-1][0] and abs(len(ta[-1]) - len(tb[-1])) <= 1 \
        and sum(x != y for x, y in zip(ta[-1], tb[-1])) + abs(len(ta[-1]) - len(tb[-1])) <= 2


def one_word(a, b): return A.narr_variant(a, b) or typo(a, b)


def tokens(n): return re.findall(r'[a-z]+', fold(n).lower())


def middle_only(a, b):
    """The same first and last name, one form has extra middle names / initials ('James Hunter' / 'James A. Hunter')."""
    ta, tb = sorted((tokens(SUFFIX_RE.sub('', a)), tokens(SUFFIX_RE.sub('', b))), key=len)
    if len(ta) < 2 or len(tb) <= len(ta) or ta[0] != tb[0] or ta[-1] != tb[-1]: return False
    it = iter(tb[1:-1])
    return all(w in it for w in ta[1:-1])


def style_key(n):
    """Letters and digits, case-blind, accents KEPT ('J.R.R. Tolkien' = 'J. R. R. Tolkien', 'XKarnation' = 'Xkarnation', 'Künsken' != 'Kunsken')."""
    return re.sub(r'[\W_]+', '', str(n or '').casefold())


def translit_key(n):return re.sub(r'[^a-z]', '', A.fold_translit(str(n or '')).lower())


def accents(n): return sum(1 for c in str(n or '') if c != fold(c) or c in 'äöüÄÖÜß')


def edits1(a, b):
    """Exactly one letter differs (edit distance 1 on the folded, lower-case names); a swap of two neighbours ('Roberst' / 'Roberts')
    counts as one too."""
    x, y = fold(a).lower(), fold(b).lower()
    if A._edits(x, y) == 1: return True
    d = [i for i in range(min(len(x), len(y))) if x[i] != y[i]]
    return len(x) == len(y) and len(d) == 2 and d[1] == d[0] + 1 and x[d[0]] == y[d[1]] and x[d[1]] == y[d[0]]


def is_role_name(n, roles_tok):
    t = frozenset(re.findall(r'[a-z0-9]+', fold(B.role_base(n or '')).lower()))
    return bool(t) and t in roles_tok


# ---------------------------------------------------------------- input
def load_books(con, lib, data_dir):
    """All books of library `lib` (DB COPY) + Audible's authors from source_state.json -> (books, skipped)."""
    con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT li.id AS item_id, li.relPath, li.isMissing, b.id AS book_id, b.title, b.language, b.tags, b.asin,
                                 b.duration, b.narrators FROM libraryItems li JOIN books b ON b.id = li.mediaId
                          WHERE li.libraryId = ? AND li.mediaType = 'book'""", (lib,)).fetchall()
    series_of = defaultdict(list)
    try:
        for r in con.execute("SELECT bs.bookId, bs.sequence, s.name FROM bookSeries bs JOIN series s ON s.id = bs.seriesId"):
            series_of[r['bookId']].append({'name': r['name'], 'sequence': r['sequence']})
    except sqlite3.Error: pass
    authors_of = defaultdict(list)
    cols = {r[1] for r in con.execute("PRAGMA table_info(bookAuthors)")}
    order = 'ba.createdAt, ba.rowid' if 'createdAt' in cols else 'ba.rowid'  # ABS's author order = link order (createdAt)
    for r in con.execute(f"SELECT ba.bookId, a.name FROM bookAuthors ba JOIN authors a ON a.id = ba.authorId ORDER BY ba.bookId, {order}"):
        authors_of[r['bookId']].append(r['name'] or '')
    ss = load_json(os.path.join(data_dir, 'source_state.json'), {})
    res = load_json(os.path.join(data_dir, 'results.json'), {})
    books, skipped = [], Counter()
    if 'createdAt' not in cols: skipped['no_author_order'] = 1
    for r in rows:
        if r['isMissing']: skipped['missing'] += 1; continue
        key = f"{lib}_{r['item_id']}"
        try: tags = set(json.loads(r['tags'] or '[]'))
        except Exception: tags = set()
        aud = (ss.get(key) or {}).get('aud') or {}
        # F480 / F592: the stored product only while it is the book's ASIN (or the related edition of an 'other_edition' book)
        if aud and str(aud.get('asin') or '') != str(r['asin'] or '') and (res.get(key) or {}).get('status') != 'other_edition': aud = {}
        books.append(make_book(key, r['title'] or '', r['relPath'] or '', authors_of.get(r['book_id'], []),
                               aud_auth=aud.get('authors_raw') if aud else None, aud_narr=aud.get('narrators_raw') or [],
                               runtime=aud.get('runtime_sec'), duration=r['duration'], narrators=load_json_str(r['narrators']),
                               tags=tags, language=r['language'] or '', series=series_of.get(r['book_id'], []),
                               related=bool(aud.get('related_edition')), has_meta=bool(aud.get('meta_raw'))))
    return books, skipped


def make_book(key, title, rel, authors, aud_auth=None, aud_narr=(), runtime=None, duration=3600, narrators=(), tags=(),
              language='English', series=(), related=False, has_meta=True):
    """A book dict like load_books builds (also for synthetic test rows). aud_auth None = no stored Audible product."""
    aud = {} if aud_auth is None else {'authors_raw': list(aud_auth), 'narrators_raw': list(aud_narr or []),
                                       'runtime_sec': runtime if runtime is not None else duration,
                                       'related_edition': related, 'meta_raw': {'x': 1} if has_meta else None}
    return dict(key=key, item_id=key.split('_', 1)[-1], title=title, rel=rel, authors=list(authors or []), aud=aud, duration=duration,
                narrators=list(narrators or []), tags=set(tags), language=language, series=list(series), folder=folder_author(rel))


def load_side(data_dir):
    """merge decisions, Audible author links, role names, user drops from the abs_scripts dir (missing files = empty)."""
    dec = load_json(os.path.join(data_dir, 'merge_decisions.json'), {})
    links = load_json(os.path.join(data_dir, 'audible_authors.json'), {})
    roles = load_json(os.path.join(data_dir, 'role_credits.json'), [])
    drops = load_json(os.path.join(data_dir, 'user_drops.json'), {})
    return dict(decisions=dec if isinstance(dec, dict) else {}, links=links if isinstance(links, dict) else {},
                roles=[str(x) for x in roles] if isinstance(roles, list) else [],
                drops={k: {str(x).lower() for x in (v.get('authors') or [])} for k, v in (drops or {}).items() if isinstance(v, dict) and v.get('authors')})


# ---------------------------------------------------------------- helper coverage (DRY)
def records_of(books):
    return [{'id': bk['item_id'], 'lib': bk['key'].split('_', 1)[0], 'title': bk['title'], 'authors': list(bk['authors']),
             'narrators': list(bk['narrators']), 'series': list(bk['series']), 'tags': B.expand_locks(set(bk['tags'])),
             'added': 0} for bk in books]


def normalize_run(books, side):
    """find_author_fixes + the per-book rewrite of apply_author_fixes, DRY -> ({key: new list}, fixes, review)."""
    import logging; logging.disable(logging.CRITICAL)
    try:
        fixes, _, review = B.find_author_fixes(records_of(books), side['decisions'], side['links'], side['roles'], initials=True)
    except Exception as e:
        return {'_error': f'{type(e).__name__}: {e}'}, {}, []
    finally: logging.disable(logging.NOTSET)
    out = {}
    for bk in books:
        if not any(a in fixes for a in bk['authors']) or 'lock_authors' in B.expand_locks(set(bk['tags'])): continue
        new = list(dict.fromkeys(fixes.get(a, a) for a in bk['authors']))
        if new != bk['authors']: out[bk['key']] = new
    return out, fixes, review


def role_run(books, side, after=None):
    """remove_role_credits DRY on copies (on the author lists the normalize step leaves) -> {key: new list}."""
    recs = records_of(books)
    for r, bk in zip(recs, books):
        if after and bk['key'] in after: r['authors'] = list(after[bk['key']])
    out = {}

    def upd(iid, key, title, u, old, src, *a, **k):
        if 'authors' in u: out[key] = [x['name'] for x in u['authors']]
        return True
    import logging; logging.disable(logging.CRITICAL)
    try: B.remove_role_credits({'abs_update': upd, 'dry_run': True, 'new_rules_library': True}, recs, side['roles'])
    except Exception as e: out['_error'] = f'{type(e).__name__}: {e}'
    finally: logging.disable(logging.NOTSET)
    return out


# ---------------------------------------------------------------- audit
def audit(books, side=None):
    """Flags every book in place (bk['flags'], bk['locked'], bk['sim_*']) -> {group: [(book, flag)]}."""
    side = side or {'decisions': {}, 'links': {}, 'roles': [], 'drops': {}}
    saved = set(A.ROLE_NAMES)
    try:
        A.ROLE_NAMES.clear(); A.ROLE_NAMES.update(side['roles'])
        return _audit(books, side)
    finally: A.ROLE_NAMES.clear(); A.ROLE_NAMES.update(saved)


def _audit(books, side):
    groups = defaultdict(list)
    norm, fixes, review = normalize_run(books, side)
    roles_sim = role_run(books, side, norm)
    roles_tok = {frozenset(re.findall(r'[a-z0-9]+', fold(B.role_base(n)).lower())) for n in side['roles']} - {frozenset()}
    forms = Counter(a for bk in books for a in bk['authors'] if a)           # every spelling, how often
    by_key = defaultdict(Counter)
    for a, c in forms.items(): by_key[ak(a)][a] += c
    tot_key = {k: sum(v.values()) for k, v in by_key.items()}
    first_keys = {ak(bk['authors'][0]) for bk in books if bk['authors']}
    solo_names = {ak(a) for bk in books for a in bk['authors']}
    review_names = {r['series'] for r in review}

    def kept(a, b): return B.kept_apart(side['decisions'], 'author', '', a, b)

    def flag(bk, name, helper=None, note='', author=''):
        if bk['locked']: return
        if any(x['flag'] == name and x['author'] == author for x in bk['flags']): return
        f = {'flag': name, 'helper': helper, 'note': note, 'author': author}
        bk['flags'].append(f); groups[name].append((bk, f))

    for bk in books:
        bk['flags'] = []
        bk['locked'] = bool(B.expand_locks(set(bk['tags'])) & AUTH_LOCKS) or bool(bk['tags'] & AUTH_LOCKS)
        bk['sim_norm'] = norm.get(bk['key'])
        bk['sim_role'] = roles_sim.get(bk['key'])

    def h_norm(bk, a):
        return 'series_task:author_normalize' if bk['sim_norm'] is not None and a not in bk['sim_norm'] else None

    def h_role(bk, a):
        return 'series_task:role_credits' if bk['sim_role'] is not None and a not in bk['sim_role'] else None

    def h_spell(bk, a, aud_real):  # F621: the book step takes Audible's spelling (same product, author folder spelled like Audible)
        return 'book_step:author_spelling' if not bk['aud'].get('related_edition') and A.audible_author_spelling(bk['authors'], aud_real, bk['folder']) \
            else h_norm(bk, a)

    for bk in books:
        au, aud = bk['authors'], bk['aud']
        aud_raw = [x for x in (aud.get('authors_raw') or []) if isinstance(x, str) and x.strip()]
        ed0 = A.anthology_editor(aud_raw)
        if aud_raw and B.AUTHOR_NOTE_RE.search(aud_raw[0]): ed0 = B.AUTHOR_NOTE_RE.sub('', aud_raw[0]).strip()
        is_rc = lambda x: B.is_role_credit(x) or bool(RE_PAREN_ROLE.search(x))  # 'Charlie Jane Anders (Afterword By)' too
        aud_real = list(dict.fromkeys(([ed0] if ed0 else []) + [x for x in aud_raw if not is_rc(x) and not B.AUTHOR_NOTE_RE.search(x)]
                                      + [B.AUTHOR_NOTE_RE.sub('', x).strip() for x in aud_raw if B.AUTHOR_NOTE_RE.search(x)]))
        aud_roles = [x for x in aud_raw if is_rc(x) and B.role_base(x) != ed0]
        rt = rt_diff(bk) if aud else None
        same_rec = bool(aud) and A.same_recording(bk['duration'], bk['narrators'], aud)
        nn = lambda xs: {k for x in (xs or []) if x and (k := nk(x))}
        close = bool(aud) and rt is not None and rt <= CLOSE_RT and bool(nn(bk['narrators']) & nn(aud.get('narrators_raw')))
        bk['same_rec'] = same_rec
        narr_k = nn(bk['narrators']) | nn(aud.get('narrators_raw'))

        # 1. junk / role credits per entry
        for a in au:
            s = str(a)
            if not s.strip(): flag(bk, 'junk:whitespace', None, repr(s), s); continue
            if B.is_role_credit(s) or B.AUTHOR_NOTE_RE.search(s):
                flag(bk, 'role:suffix', h_role(bk, s) or h_norm(bk, s), repr(s), s); continue
            if B.CREDIT_PREFIX_RE.search(s): flag(bk, 'junk:credit_prefix', h_norm(bk, s), repr(s), s); continue
            if s != s.strip() or re.search(r'\s{2,}', s): flag(bk, 'junk:whitespace', h_norm(bk, s), repr(s), s)
            if re.search(r'[()\[\]{}<>]', s): flag(bk, 'junk:brackets', None, repr(s), s)
            elif RE_ROLE_WORD.search(s): flag(bk, 'role:role_word', None, repr(s), s)
            if RE_TRAIL.search(s.strip()) and not RE_TRAIL_OK.search(s.strip()): flag(bk, 'junk:punctuation', h_norm(bk, s), repr(s), s)
            parts = [p for p in RE_JOIN.split(s.strip()) if p.strip()]
            if len(parts) >= 2:
                sp_ = A.joined_authors_split(au, aud_real, bk['narrators'] + list(aud.get('narrators_raw') or [])) if aud_real else None
                h_ = 'book_step:joined_split' if sp_ else None
                if any(ak(s) == ak(x) for x in aud_real): pass  # Audible's own credit as one entry (a writing team)
                elif all(ak(p) in solo_names for p in parts): flag(bk, 'junk:joined_known', h_, f"{s!r}: {parts} are authors elsewhere", s)
                else: flag(bk, 'junk:joined', h_, repr(s), s)
            if RE_COMPANY.search(s): flag(bk, 'junk:company', None, repr(s), s)
            if re.search(r'\d', s): flag(bk, 'junk:digits', None, repr(s), s)
            letters = re.sub(r'[^A-Za-zÀ-ÿ]', '', s)
            if len(letters) > 3 and len(s.split()) >= 2 and (letters == letters.lower() or letters == letters.upper()):
                flag(bk, 'junk:case', h_norm(bk, s), repr(s), s)
            if RE_TITLE.search(s):
                bare = RE_TITLE.sub('', s).strip()
                if ak(bare) in tot_key: flag(bk, 'junk:title_inconsistent', None, f"{s!r} ({forms[s]}x) vs {bare!r} ({tot_key[ak(bare)]}x)", s)
                else: flag(bk, 'junk:title', None, repr(s), s)
            # a role name of role_credits.json (Audible / Hardcover credited them as translator / illustrator / editor somewhere)
            if is_role_name(s, roles_tok) and not any(ak(s) == ak(x) for x in aud_real):
                if h_role(bk, s): flag(bk, 'role:known_role_name', h_role(bk, s), f"{s!r} is a role name; authors {au}", s)
                else: flag(bk, 'role:known_role_name_check', None, f"{s!r} is a role name" + (' (first author somewhere)' if ak(s) in first_keys else '') + f"; authors {au}", s)

        # what remove_role_credits would drop that no flag above names (a role name Audible's product lists as a plain author)
        for a in au:
            if h_role(bk, a) and not any(f['author'] == a for f in bk['flags']):
                flag(bk, 'role:role_credits_would_drop', h_role(bk, a), f"{a!r} is a role name elsewhere; Audible {aud_raw or '-'}", a)

        # 2. duplicates within the book
        seen = {}
        for a in au:
            k = ak(a)
            if k in seen: flag(bk, 'dup:same_person', h_norm(bk, a) or ('series_task:author_normalize' if bk['sim_norm'] is not None and len(bk['sim_norm']) < len(au) else None),
                               f"{seen[k]!r} + {a!r}", a)
            else: seen[k] = a
        for i, a in enumerate(au):
            for b in au[i + 1:]:
                if ak(a) != ak(b) and (one_word(a, b) or middle_only(a, b)):
                    lo, hi = sorted((a, b), key=lambda x: (forms[x], x))
                    flag(bk, 'dup:variant', h_norm(bk, lo), f"{lo!r} ({forms[lo]}x) + {hi!r} ({forms[hi]}x)", lo)

        # 3. empty
        if not [a for a in au if str(a).strip()]:
            if aud_real: flag(bk, 'empty:audible', 'book_step:fill_empty', f"Audible {aud_real}")
            elif bk['folder']: flag(bk, 'empty:folder', None, f"folder {bk['folder']!r}")
            else: flag(bk, 'empty:no_source', None, 'Audible ' + ('not matched' if not aud else '-'))
            continue

        # 4. vs Audible's product of this ASIN (authors belong to the book; the recording decides co-author adds)
        if aud_real:
            role_k = {ak(B.role_base(x)) for x in aud_roles}
            role_t = {frozenset(tokens(B.role_base(x))) for x in aud_roles}
            matched = lambda a: any(A.match_author([a], x) for x in aud_real)
            extra = [a for a in au if not matched(a)]
            miss = [x for x in aud_real if not A.match_author(au, x)]
            # spelling: an ABS name that matches an Audible name, but spelled otherwise
            for a in au:
                for x in aud_real:
                    if a == x or not A.match_author([a], x): continue
                    if style_key(a) == style_key(x):
                        flag(bk, 'vs_audible:style', None, f"ABS {a!r} vs Audible {x!r}", a)
                    elif ak(a) == ak(x) or translit_key(a) == translit_key(x):
                        if accents(a) >= accents(x): flag(bk, 'vs_audible:accent_extra', None, f"ABS {a!r} vs Audible {x!r}", a)
                        elif bk['folder'] and style_key(bk['folder']) == style_key(x):
                            flag(bk, 'vs_audible:accent_missing_folder_agrees', h_spell(bk, a, aud_real), f"ABS {a!r} ({tot_key.get(ak(a), 0)}x) vs Audible + folder {x!r}", a)
                        else: flag(bk, 'vs_audible:accent_missing', h_norm(bk, a), f"ABS {a!r} ({tot_key.get(ak(a), 0)}x) vs Audible {x!r}", a)
                    elif typo(a, x) or (A.narr_variant(a, x) and not middle_only(a, x)):
                        if (tot_key.get(ak(x), 0) > tot_key.get(ak(a), 0) or tot_key.get(ak(a), 0) <= 1) and edits1(a, x):
                            flag(bk, 'vs_audible:typo', h_spell(bk, a, aud_real), f"ABS {a!r} ({tot_key.get(ak(a), 0)}x in library) vs Audible {x!r} ({tot_key.get(ak(x), 0)}x)", a)
                        else: flag(bk, 'vs_audible:spelling', h_norm(bk, a), f"ABS {a!r} ({tot_key.get(ak(a), 0)}x) vs Audible {x!r} ({tot_key.get(ak(x), 0)}x)", a)
                    elif (nk(a) != nk(x) and len(tokens(a)) >= 2 and len(tokens(x)) >= 2 and tokens(a)[-1] == tokens(x)[-1]) or middle_only(a, x):
                        flag(bk, 'vs_audible:spelling', h_norm(bk, a), f"ABS {a!r} vs Audible {x!r}", a)
                    break
            for a in extra:
                if ak(a) in role_k or frozenset(tokens(B.role_base(a))) in role_t:
                    keep_ = [b for b in au if ak(b) not in role_k and frozenset(tokens(b)) not in role_t]
                    h_ = 'book_step:role_on_product' if keep_ and len(keep_) < len(au) and any(matched(b) for b in keep_) else None
                    flag(bk, 'vs_audible:role_on_product', h_ or h_role(bk, a), f"{a!r}: Audible {aud_roles}", a)
                elif nk(a) in narr_k:
                    flag(bk, 'vs_audible:narrator_as_author', h_role(bk, a), f"{a!r} narrates; Audible authors {aud_real}" + ('' if same_rec else ' (other recording)'), a)
                elif not (B.is_role_credit(a) or is_role_name(a, roles_tok)):
                    if len(extra) == len(au):
                        tp = next((x for x in aud_real if edits1(a, x) and (typo(a, x) or A.narr_variant(a, x))), None)
                        if tp:  # 'Nora Roberst' / Audible 'Nora Roberts': match_author misses a one-letter typo
                            flag(bk, 'vs_audible:typo', h_spell(bk, a, aud_real), f"ABS {a!r} ({tot_key.get(ak(a), 0)}x in library) vs Audible {tp!r} ({tot_key.get(ak(tp), 0)}x)"
                                 + (f"; folder {bk['folder']!r}" if bk['folder'] else ''), a)
                        elif all(B.is_latin(a_) for a_ in au) and not any(B.is_latin(x) for x in aud_real):
                            flag(bk, 'vs_audible:romanised', 'review_list' if same_rec else None, f"ABS {au}, Audible {aud_real}", a)
                        else:
                            flag(bk, 'vs_audible:disjoint_same_recording' if same_rec else 'vs_audible:disjoint', 'review_list' if same_rec else None,
                                 f"ABS {au}, Audible {aud_real}" + (f", folder {bk['folder']!r}" if bk['folder'] else ''), a)
                    else:
                        flag(bk, 'vs_audible:extra_name', None, f"{a!r} not in Audible {aud_real}", a)
            drops = side['drops'].get(bk['key'], set())
            for x in miss:
                if any(one_word(a, x) or middle_only(a, x) for a in au): continue  # a spelling (flagged above)
                if x.lower() in drops or nk(x) in {nk(d) for d in drops}:
                    flag(bk, 'vs_audible:missing_user_dropped', None, f"{x!r} removed by you", x); continue
                if len(extra) == len(au): continue  # disjoint: flagged above
                if RE_COMPANY.search(x):
                    flag(bk, 'vs_audible:missing_company', None, f"{x!r}; ABS {au}", x)
                elif is_role_name(x, roles_tok):
                    flag(bk, 'vs_audible:missing_role_name', None, f"{x!r} (role name elsewhere); ABS {au}", x)
                elif len(x.split()) < 2 or re.search(r'\d', x):
                    flag(bk, 'vs_audible:missing_coauthor_handle', None, f"{x!r}: one word / digits (pen name, handle?); Audible {aud_real}; ABS {au}", x)
                elif same_rec or close:
                    ok_ = 2 <= len(x.split()) <= 4 and not aud.get('related_edition')
                    flag(bk, 'vs_audible:missing_coauthor', 'book_step:co_author' if ok_ else None,
                         f"Audible {aud_real} ({'same recording' if same_rec else f'runtime {rt:.0f}s + narrator'}); ABS {au}", x)
                else:
                    flag(bk, 'vs_audible:missing_coauthor_other_recording', None,
                         f"Audible {aud_real}" + (f" (runtime {rt / 60:.0f} min apart)" if rt is not None else '') + f"; ABS {au}", x)
            # order: Audible's first (main) author is not ABS's first
            if len(au) >= 2 and not aud.get('related_edition'):
                ord_ = A.main_author_first(list(au), aud_raw)
                if ord_ and ord_ != au:
                    flag(bk, 'vs_audible:order', 'book_step:author_order' if aud.get('meta_raw') else None,
                         f"ABS {au} -> {ord_} (Audible {aud_raw[:3]})", ord_[0])
                elif not ord_ and aud_real and not A.match_author([au[0]], aud_real[0]) and not B.is_role_credit(aud_raw[0]) \
                        and (hit := [b for b in au[1:] if A.match_author([b], aud_real[0])]):
                    # main_author_first wants the SAME spelling - 'James A. Hunter' (ABS, 2nd) / 'James Hunter' (Audible, 1st) stays behind
                    flag(bk, 'vs_audible:order', None, f"ABS {au}, Audible first {aud_real[0]!r} = ABS {hit[0]!r} (spelled otherwise: main_author_first does not move him)", hit[0])

        # 5. author folder (first path part) vs ABS's first author - the folder was named from ABS on 2026-11-17, it can be stale
        fo = bk['folder']
        has_flag = lambda *names: any(f['flag'] in names for f in bk['flags'])
        if fo and au and fo != au[0] and not has_flag('vs_audible:order', 'vs_audible:typo', 'vs_audible:accent_missing_folder_agrees'):  # the same issue, flagged in 4
            a0 = au[0]
            aud_first = aud_real[0] if aud_real else None
            if style_key(fo) == style_key(a0): pass  # initials spacing / case: the folder's style ('J. K. Rowling')
            elif ak(fo) == ak(a0) or nk(fo) == nk(a0) or translit_key(fo) == translit_key(a0):
                if aud_first and style_key(aud_first) == style_key(a0): flag(bk, 'folder:stale', None, f"folder {fo!r} vs ABS = Audible {a0!r}", a0)
                else: flag(bk, 'folder:accent', None, f"folder {fo!r} vs ABS {a0!r}" + (f"; Audible {aud_first!r}" if aud_first else ''), a0)
            elif any(ak(fo) == ak(b) for b in au[1:]):
                if aud_first and A.match_author([fo], aud_first) and not A.match_author([a0], aud_first):
                    flag(bk, 'folder:other_author', 'book_step:author_order' if A.main_author_first(list(au), aud_raw) else None,
                         f"folder {fo!r}, ABS {au}, Audible first {aud_first!r}", a0)
                elif not (aud_first and A.match_author([a0], aud_first)):
                    flag(bk, 'folder:coauthor_first', None, f"folder {fo!r}, ABS {au}" + (f", Audible {aud_real}" if aud_real else ''), a0)
            elif one_word(fo, a0) or middle_only(fo, a0) or ak(SUFFIX_RE.sub('', fo)) == ak(SUFFIX_RE.sub('', a0)):
                if aud_first and A.match_author([a0], aud_first) and ak(a0) == ak(aud_first): pass  # Audible = ABS
                elif tot_key.get(ak(fo), 0) > tot_key.get(ak(a0), 0) or (aud_first and ak(fo) == ak(aud_first)):
                    flag(bk, 'folder:spelling_folder_dominant', h_norm(bk, a0), f"folder {fo!r} ({tot_key.get(ak(fo), 0)}x as author) vs ABS {a0!r} ({tot_key.get(ak(a0), 0)}x)"
                         + (f"; Audible {aud_first!r}" if aud_first else ''), a0)
                else: flag(bk, 'folder:spelling', None, f"folder {fo!r} vs ABS {a0!r}" + (f"; Audible {aud_first!r}" if aud_first else ''), a0)
            elif not any(A.match_author([fo], b) or A.match_author([b], fo) for b in au):
                if aud_real and any(A.match_author(au, x) for x in aud_real) and not any(A.match_author([fo], x) for x in aud_real):
                    flag(bk, 'folder:stale', None, f"folder {fo!r}, ABS {au}, Audible {aud_real}", a0)
                elif not (aud_real and any(A.match_author([fo], x) for x in aud_real)):  # Audible = folder: flagged in 4
                    flag(bk, 'folder:not_author', None, f"folder {fo!r}, ABS {au}" + (f", Audible {aud_real}" if aud_real else ''), a0)

    # 6. spelling variants across the library (same author_key: initials spacing, case, accents)
    for k, cnt in by_key.items():
        if len(cnt) < 2: continue
        top = sorted(cnt.items(), key=lambda x: (0 if fold(x[0]) != x[0] else 1, -x[1], x[0]))[0]  # find_author_fixes' choice
        vals = sorted(cnt.values())
        for bk in books:
            for a in bk['authors']:
                if a in cnt and a != top[0]:
                    if kept(a, top[0]): kind = 'kept_apart'
                    elif vals[-1] == vals[-2] and fold(top[0]) == top[0]: kind = 'tie'
                    else: kind = 'minority_form'
                    flag(bk, f'spelling:{kind}', h_norm(bk, a), f"{a!r} ({cnt[a]}x) vs {top[0]!r} ({top[1]}x)", a)
    # different author_keys: near variants, middle names, initials, order, suffix - flagged on the rarer form's books
    canon = {k: max(c.items(), key=lambda kv: (kv[1], kv[0]))[0] for k, c in by_key.items()}
    names = [canon[k] for k in by_key]
    tot = {canon[k]: tot_key[k] for k in by_key}
    by_part = defaultdict(list)
    for n in names:
        t = tokens(SUFFIX_RE.sub('', n))
        if t: by_part[t[-1]].append(n); by_part['#first:' + t[0]].append(n)
    seen_p, pairs = set(), []
    for lst in by_part.values():
        if len(lst) > 400: continue
        for i, a in enumerate(lst):
            for b in lst[i + 1:]:
                if (a, b) in seen_p or (b, a) in seen_p or ak(a) == ak(b): continue
                seen_p.add((a, b))
                kind = None
                if nk(SUFFIX_RE.sub('', a)) == nk(SUFFIX_RE.sub('', b)): kind = 'suffix'
                elif sorted(tokens(a)) == sorted(tokens(b)) and len(tokens(a)) >= 2: kind = 'name_order'
                elif middle_only(a, b): kind = 'middle_name'
                elif one_word(a, b): kind = 'near_variant'
                else:
                    ta, tb = ak(a).split(), ak(b).split()
                    if len(ta) == len(tb) >= 2 and ta[-1] == tb[-1] and ta[0] != tb[0] and ta[0][0] == tb[0][0] and min(len(ta[0]), len(tb[0])) <= 2:
                        kind = 'initial_vs_first'
                if kind: pairs.append((kind, a, b))
    for kind, a, b in pairs:
        minor, major = (a, b) if (tot[a], a) < (tot[b], b) else (b, a)
        if kept(minor, major) or kept(a, b): continue
        if kind == 'near_variant':
            if tot[major] < 2 * tot[minor]: continue  # neither form dominates: two people, most likely
            if any(style_key(minor) in {style_key(x) for x in bk['aud'].get('authors_raw') or []} for bk in books if minor in bk['authors']):
                continue  # Audible's product credits the rare form itself ('Jonathan Swift' / 'Jonathan Smidt'): two people
            if tot[minor] == 1 and tot[major] >= 3 and typo(minor, major) and edits1(minor, major): kind = 'typo_dominant'
        mk = ak(minor)
        for bk in books:
            for n in bk['authors']:
                if n and ak(n) == mk:
                    h_ = h_norm(bk, n) or ('review_list' if kind == 'initial_vs_first' and n in review_names else None)
                    flag(bk, f'spelling:{kind}', h_, f"{n!r} ({tot[minor]}x) vs {major!r} ({tot[major]}x)", n)

    # 7. series: a volume whose authors differ from the rest without reason
    by_series = defaultdict(list)
    for bk in books:
        for s in bk['series']:
            if s.get('name'): by_series[str(s['name']).strip().lower()].append(bk)
    for sname, vols in by_series.items():
        vols = list({id(v): v for v in vols}.values())
        if len(vols) < 4: continue
        cnt = Counter(ak(a) for v in vols for a in dict.fromkeys(v['authors']))
        for v in vols:
            keys = {ak(a) for a in v['authors']}
            others = [o for o in vols if o is not v]
            o_cnt = Counter(ak(a) for o in others for a in dict.fromkeys(o['authors']))
            main = {k for k, c in o_cnt.items() if c * 4 >= len(others) * 3}  # on 75 % of the other volumes
            if main and not (keys & main) and not any(one_word(a, m) or middle_only(a, m) for a in v['authors'] for m in main):
                # Audible's product of this ASIN agrees with ABS: a real guest author (shared world) - not flagged
                if v['aud'].get('authors_raw') and A.match_author(v['authors'], ', '.join(v['aud']['authors_raw'])): continue
                flag(v, 'series:lacks_main_author', None, f"{sname!r}: ABS {v['authors']}, {len(others)} other volumes mostly {sorted(main)}"
                     + (f"; Audible {v['aud'].get('authors_raw')}" if v['aud'] else ''), ', '.join(v['authors']))
            elif len(others) >= 3:
                lack = main - keys  # a co-author of 75 % of the other volumes
                if lack and keys & main and not any(one_word(a, m) or middle_only(a, m) for a in v['authors'] for m in lack):
                    if v['aud'].get('authors_raw') and not any(A.match_author([k], ', '.join(v['aud']['authors_raw'])) for k in lack) \
                            and A.match_author(v['authors'], ', '.join(v['aud']['authors_raw'])): continue  # Audible: not on this volume
                    flag(v, 'series:lacks_coauthor', None, f"{sname!r}: lacks {sorted(lack)} (on {min(o_cnt[k] for k in lack)}+ of {len(others)} other volumes); ABS {v['authors']}"
                         + (f"; Audible {v['aud'].get('authors_raw')}" if v['aud'] else ''), ', '.join(sorted(lack)))
    return groups


def error_flags(bk):
    """The book's flags of the 'Likely real errors' groups (JUDGEMENT 'error') - what the nightly audit reports."""
    return [f for f in bk.get('flags') or [] if JUDGEMENT.get(f['flag'], ('check', ''))[0] == 'error']


def run_audit(db_path, data_dir, lib=MAIN_LIB):
    if os.path.basename(db_path) == 'absdatabase.sqlite' and '/audiobookshelf/' in db_path: raise SystemExit('refusing to open the live DB - make a copy')
    con = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    try: books, skipped = load_books(con, lib, data_dir)
    finally: con.close()
    groups = audit(books, load_side(data_dir))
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
    with open(os.path.join(a.out, 'authors_audit.json'), 'w', encoding='utf-8') as fh:
        json.dump({'library': a.lib, 'books': len(books), 'flagged': len(flagged), 'skipped': dict(skipped),
                   'groups': {g: len(v) for g, v in sorted(groups.items(), key=lambda x: -len(x[1]))},
                   'helper_changes': {'series_task:author_normalize': sum(1 for b in books if b['sim_norm'] is not None and not b['locked']),
                                      'series_task:role_credits': sum(1 for b in books if b['sim_role'] is not None and not b['locked'])},
                   'items': flagged}, fh, ensure_ascii=False, indent=1, default=str)
    write_md(a, books, groups, skipped)
    print(f"{len(books)} books, {len(flagged)} flagged, {len(groups)} groups -> {a.out}")
    for g, v in sorted(groups.items(), key=lambda x: -len(x[1])):
        print(f"{len(v):5d}  gap {sum(1 for _, f in v if f['helper'] in (None, 'review_list')):5d}  [{JUDGEMENT.get(g, ('check', ''))[0]}] {g}")


def is_gap(f): return f['helper'] in (None, 'review_list')


def write_md(a, books, groups, skipped):
    cut = lambda x, n=60: (x[:n] + '…') if x and len(x) > n else (x or '-')

    def ex(bk):
        au = ', '.join(bk['aud'].get('authors_raw') or []) if bk['aud'] else 'no Audible'
        return f"{cut(bk['title'], 45)} | {cut(bk['folder'] or '-', 30)}/ | ABS: {cut(', '.join(bk['authors']), 60)} | Aud{'=' if bk.get('same_rec') else ''}: {cut(au, 60)}"
    rank = {'error': 0, 'check': 1, 'fine': 2}
    jd = lambda g: JUDGEMENT.get(g, ('check', ''))[0]
    order = sorted(groups.items(), key=lambda x: (rank[jd(x[0])], -len(x[1])))
    L = [f"# Author audit - main library ({len(books)} books, {sum(1 for b in books if b['flags'])} flagged)", '',
         "Offline, read-only. 'GAP' = no script helper would change it ('review_list' counts as GAP: nothing is written). Books with "
         f"lock_authors / lock_all / lock_metadata are skipped ({sum(1 for b in books if b['locked'])}). {dict(skipped) or ''}", '',
         f"Helpers DRY (would change): series_task:author_normalize {sum(1 for b in books if b['sim_norm'] is not None and not b['locked'])}, "
         f"series_task:role_credits {sum(1 for b in books if b['sim_role'] is not None and not b['locked'])}. "
         "'Aud=' = Audible's product is the same recording (runtime 2 min + a shared narrator). Hardcover authors: not cached (not used).", '']
    for head, j in (('Likely real errors', 'error'), ('Mixed - needs a closer rule / user decision', 'check'), ('Probably fine', 'fine')):
        lst = [(g, v) for g, v in order if jd(g) == j]
        L.append(f"**{head}:** " + ('; '.join(f"{g} {len(v)} (gap {sum(1 for _, f in v if is_gap(f))})" for g, v in lst) or '-'))
        L.append('')
    L.append('Examples: title | author folder/ | ABS authors (ABS order) | Audible authors [helper] note'); L.append('')
    for g, v in order:
        j = jd(g)
        L.append(f"## [{j}] {g} - {len(v)} (gap {sum(1 for _, f in v if is_gap(f))})")
        if JUDGEMENT.get(g, ('', ''))[1]: L.append(f"_{JUDGEMENT[g][1]}_"); L.append('')
        seen_, pick = set(), []
        for bk, f in sorted(v, key=lambda x: (not is_gap(x[1]), x[1]['author'].lower(), x[0]['title'])):
            if f['author'] and f['author'] in seen_ and j != 'error': continue
            seen_.add(f['author']); pick.append((bk, f))
            if len(pick) >= {'error': 40, 'check': 15, 'fine': 5}[j]: break
        for bk, f in pick:
            L.append(f"- {ex(bk)} [{f['helper'] or 'GAP'}] {f['note']}")
        if len(v) > len(pick): L.append(f"- … {len(v) - len(pick)} more")
        L.append('')
    with open(os.path.join(a.out, 'authors_audit.md'), 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(L).rstrip() + '\n')


if __name__ == '__main__':
    main()
