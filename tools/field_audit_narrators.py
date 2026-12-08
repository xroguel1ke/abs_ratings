#!/usr/bin/env python3
"""OFFLINE narrator audit of the main library (field loop 'narrators', 2026-12-08).

Read-only, no network. Flags every suspicious narrator entry and groups them by pattern, so one rule per group can be built.
For every flag it also says whether one of the script's own helpers would already fix it - a flag no helper covers is a GAP.
Helper coverage:
  split_joined_narrators (series task) runs DRY on a copy of the books;
  'book_step:one_spelling' = the book step's last narrator pass (narrator_canonical with the library's spelling counts, role suffix off,
      'Full Cast' spelling, the same person twice goes) - simulated offline; the book step needs a stored Audible match (aud_ok);
  'book_step:...' = the book step's Audible narrator rules with their own conditions (fill_empty: no ABS narrator, same_rec_fill_;
      F431: only the cast placeholder, Audible's recording within 2 min; author_as_narrator; folder_audible_agree; respell; F435 add the
      names Audible's same recording AND the folder name). The step itself needs a live Audible match and cannot run offline.

Inputs from the DB copy: books.narrators (JSON list), duration, tags (= locks), asin, language; libraryItems.relPath (book folder
'<NN> - <title> {Narrator, Narrator}'); bookAuthors / authors. From the abs_scripts dir: source_state.json (Audible's narrators_raw,
authors_raw, runtime_sec - only while the stored product is the book's ASIN, the F480 rule), results.json (other_edition).

User rules (narrators): placeholders are spelled 'Full Cast' (library convention, F370); 'Full Cast' stays next to names when it is
Audible's own credit; 'Various' & co. never next to names; a folder '{Full Cast}' names a cast of more than 3 (folder rename 2026-11-17);
ABS only 'Full Cast' + Audible's same recording lists the cast = runtime decides (user 2026-11-24 / F431 2026-12-03); one spelling per
narrator (the library's most used one); recording details only from the SAME recording.

Args (or env): --db COPY of absdatabase.sqlite (a slim copy is enough), --data abs_scripts dir, --out dir -> narrators_audit.json + .md,
--lib library id (default: main library).
  python tools/field_audit_narrators.py --db /w/slim.sqlite --data /d --out tests/private/field_audit
"""
import argparse, copy, json, os, re, sqlite3, sys
from collections import defaultdict, Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/cfg')
import abs_ratings as A  # noqa: E402
import abs_series as B  # noqa: E402

MAIN_LIB = '114068f9-142d-4524-b0ef-a349354b5f88'
NARR_LOCKS = {'lock_narrators', 'lock_all', 'lock_metadata'}  # abs_apply: narrators -> lock_narrators; expand_locks: lock_all / lock_metadata
SAME_RT = 120  # same recording: runtime within 2 min (same_recording, F431)
CAST_KEYS = {'fullcast', 'afullcast'}
VARIOUS_KEYS = {'various', 'variousnarrators', 'multiplenarrators', 'variousreaders'}
UNKNOWN_KEYS = {'unknown', 'unknownnarrator', 'libraryofcongressrecording', 'uncredited', 'anonymous', 'anon', 'notcredited', 'unbekannt',
                'na', 'none', 'narrator', 'sprecher'}
RE_ROLE_WORD = re.compile(r'(?i)\b(?:narrat(?:or|ors|ed\s+by|ion)|read\s+by|performed\s+by|erz(?:ä|ae)hler(?:in)?|sprecher(?:in)?|'
                          r'gelesen\s+von|gesprochen\s+von|introduction|intro|foreword|afterword|translator|übersetz\w*)\b')
RE_FILE_PART = re.compile(r'(?i)\d|\.(?:mp3|m4b|m4a|aac|flac)\b|\b(?:unabridged|abridged|ungek(?:ü|ue)rzt|audiobook|h(?:ö|oe)rbuch|chapter|track|'
                          r'cd|disc|part|kbps|retail)\b|_')
RE_JOIN = re.compile(r'\s*;\s*|\s+&\s+|\s+(?:and|und)\s+|\s*,\s*|\s*/\s*')
RE_TRAIL = re.compile(r'[.,;:\-–—/&+]\s*$|^\s*[.,;:\-–—/&+]')
RE_TRAIL_OK = re.compile(r'(?:\b[A-Z]|\b(?:Jr|Sr|St|Dr|Mr|Mrs|Ms|Prof))\.$')
SUFFIX_RE = re.compile(r'(?i),?\s+\b(?:jr|sr|iii|ii|iv)\b\.?$')

# my judgement per group - 'error' = likely real errors, 'check' = mixed / user decides, 'fine' = probably fine (informational)
JUDGEMENT = {
    'empty:audible_same_recording': ('error', "no narrator, Audible's product of this ASIN runs within 2 min (same recording) and names the narrators"),
    'empty:audible_near_runtime': ('check', "no narrator, Audible's product runs within the fill window (10 min) but not 2 min"),
    'empty:folder_names': ('error', "no narrator, the book folder '{...}' names them (Audible does not decide) - folder_narrators never fills ABS"),
    'empty:folder_full_cast': ('check', "no narrator, the folder says '{Full Cast}' only"),
    'empty:no_source': ('fine', 'no narrator and no source names one (informational)'),
    'vs_audible:placeholder_vs_cast': ('error', "ABS only 'Full Cast' / 'Various', Audible's same recording (2 min) lists the cast - F431 writes it"),
    'vs_audible:spelling': ('error', "a name spelled differently from Audible's same recording ('Stephen' / 'Steven Kaplan')"),
    'vs_audible:spelling_library_form': ('check', "ABS has the library's dominant spelling, Audible spells this product's narrator otherwise ('Colleen Delany' / 'Delaney')"),
    'vs_audible:cast_differs': ('check', "a full cast (5+ names / folder '{Full Cast}'): ABS and Audible's cast lists differ - Audible's list is often shortened (GraphicAudio)"),
    'vs_audible:missing_folder_agrees': ('error', "Audible's same recording names a narrator ABS lacks, the folder (or the book's author) names it too (F435)"),
    'vs_audible:missing_name': ('check', "Audible's same recording names a narrator ABS lacks, the folder does not"),
    'vs_audible:author_extra': ('error', "an AUTHOR of the book listed as narrator, Audible's same recording does not credit them (file tags)"),
    'vs_audible:translator_extra': ('error', "a translator / role credit of Audible's product listed as narrator"),
    'vs_audible:extra_name': ('check', "ABS names a narrator Audible's same recording does not"),
    'vs_audible:disjoint_folder_agrees': ('error', "no shared narrator with Audible's product of the same runtime (2 min), the folder names Audible's narrators (wrong ASIN's narrator, Fool's Errand)"),
    'vs_audible:disjoint_author': ('error', "the narrator field holds the author, Audible's product of the same runtime names others"),
    'vs_audible:disjoint_same_runtime': ('check', "no shared narrator with Audible's product of the same runtime (2 min) - another recording or wrong ABS narrator"),
    'vs_audible:full_cast_extra': ('fine', "ABS 'Full Cast' next to names, Audible's same recording lists only the names"),
    'junk:joined_plus': ('error', "'A + B' as one narrator (the folder's list syntax) - split_joined_narrators"),
    'junk:joined_known': ('error', "'A & B' / 'A; B' / 'A, B' in ONE entry, both parts are narrators elsewhere in the library"),
    'junk:joined': ('check', "'A & B' / 'A and B' in one entry - a joint credit ('Bridget & Jake Bordeaux') or two narrators"),
    'junk:role_suffix': ('error', "'X - introduction' / '- translator' role suffix (the book step strips it, audit 2026-11-28)"),
    'junk:role_word': ('error', "a role word in the name ('Narrator', 'read by', 'Sprecher', 'Introduction')"),
    'junk:brackets': ('error', "brackets in the name ('Name (Narrator)', '[Unabridged]')"),
    'junk:file_part': ('error', "digits / file-name parts ('Track', '.mp3', 'Unabridged', '_') in the name"),
    'junk:punctuation': ('error', 'leading / trailing punctuation or separator'),
    'junk:whitespace': ('error', 'leading / trailing / double spaces'),
    'junk:case': ('check', "all lower case / ALL CAPS name"),
    'placeholder:full_cast_spelling': ('error', "'full cast' / 'A Full Cast' / 'Full cast' - library convention 'Full Cast'"),
    'placeholder:various_alone': ('error', "'Various' / 'Multiple Narrators' alone - library convention 'Full Cast' (F370)"),
    'placeholder:various_next_to_names': ('error', "'Various' & co. next to real names (F370: no placeholder next to names)"),
    'placeholder:unknown': ('check', "'Unknown' / 'Anonymous' / 'uncredited' / 'Library of Congress recording' - one unnamed reader"),
    'placeholder:cast_credit': ('fine', "'the Full Cast Family' - a production credit (Audible's own)"),
    'dup:same_name': ('error', 'the same narrator twice on one book (same name up to accents / case / punctuation)'),
    'dup:variant_dominant': ('error', "two spellings of one name on one book, one of them is the library's dominant form ('Joy Osmanski' 3x + 'Joy Osmanksi' 1x)"),
    'dup:variant': ('check', "two spellings of one name on one book ('Stephen Kaplan' + 'Steven Kaplan'), neither dominates"),
    'spelling:minority_form': ('error', "another spelling of a narrator than the library's dominant one (same letters: case, accents, initials 'R.C.' / 'R. C.')"),
    'spelling:tie': ('check', 'two spellings of one narrator, equally often'),
    'spelling:near_variant': ('check', "one word spelled differently ('Steven' / 'Stephen'), the other form dominates - maybe two people"),
    'spelling:suffix': ('check', "'Jr.' / 'Sr.' / 'III' present on some books only"),
    'spelling:name_order': ('check', "the same name in another order ('Ichika Isshiki' / 'Isshiki Ichika')"),
    'spelling:middle_name': ('check', "with / without a middle initial or name ('Will M. Watt' / 'Will Watt', 'Bradley Foster Smith' / 'Bradley Smith')"),
    'folder:abs_placeholder': ('check', "ABS only 'Full Cast', the folder names people"),
    'folder:disjoint': ('check', "folder '{...}' and ABS share no narrator, Audible does not decide"),
    'folder:stale': ('fine', "folder '{...}' differs, Audible's same recording agrees with ABS (folder stale)"),
    'folder:abs_lacks': ('check', 'the folder names a narrator ABS lacks (Audible does not confirm it)'),
    'folder:abs_has_more': ('fine', 'ABS names more narrators than the folder (folder made earlier / shortened)'),
    'folder:partial': ('check', 'folder and ABS overlap only partly'),
    'folder:spelling': ('check', 'folder and ABS spell a name differently (one word)'),
    'folder:full_cast_few': ('check', "folder '{Full Cast}' (a cast of 4+), ABS names only 1-2 people"),
}


# ---------------------------------------------------------------- helpers
def fold(s): return A.fold_accents_s(str(s or '')) if hasattr(A, 'fold_accents_s') else B.fold_accents(str(s or ''))


def nk(n): return B.name_key(n)


def is_ph(n): return nk(n) in A.NARR_PLACEHOLDERS or nk(n) in UNKNOWN_KEYS


def people(xs): return [x for x in xs or [] if x and str(x).strip() and not is_ph(x)]


def pkeys(xs):
    """Person keys of a narrator list (role suffix off, joint credits per person too - like narr_keys; narr_fold keys, so a doubled word
    from file tags is the same person - F370 'Patricia Rodriguez Rodriguez')."""
    out = set()
    for x in people(xs):
        x = B.role_base(x) if B.is_role_credit(x) else x
        if k := A.narr_fold(x): out.add(k)
        parts = re.split(r'\s+(?:&|and|und)\s+', x)
        if len(parts) > 1: out |= {A.narr_fold(p) for p in parts if len(p.strip()) >= 3}
    return out - UNKNOWN_KEYS


def load_json(path, default):
    try:
        with open(path, encoding='utf-8') as fh: return json.load(fh)
    except Exception: return default


def load_json_str(s):
    try:
        v = json.loads(s) if s else []
        return [str(x) for x in v] if isinstance(v, list) else []
    except Exception: return []


def folder_raw(rel):
    """The '{...}' narrator part at the end of the book folder -> the raw names (placeholders kept), or None (no braces)."""
    base = str(rel or '').replace('\\', '/').rstrip('/').split('/')[-1]
    br = re.search(r'(?:\{[^{}]+\}\s*)+$', base)
    if not br: return None
    return [x.strip() for g in re.findall(r'\{([^{}]+)\}', br.group(0)) for x in re.split(r'\s*\+\s*|\s*,\s*|\s+&\s+', g) if x.strip()]


def rt_diff(bk):
    a = bk['aud']
    if not (bk['duration'] and a.get('runtime_sec')): return None
    return abs(float(bk['duration']) - float(a['runtime_sec']))


# ---------------------------------------------------------------- input
def load_books(con, lib, data_dir):
    """All books of library `lib` (DB COPY) + Audible's narrators from source_state.json -> (books, skipped)."""
    con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT li.id AS item_id, li.relPath, li.isMissing, b.id AS book_id, b.title, b.subtitle, b.language, b.tags, b.asin,
                                 b.duration, b.narrators FROM libraryItems li JOIN books b ON b.id = li.mediaId
                          WHERE li.libraryId = ? AND li.mediaType = 'book'""", (lib,)).fetchall()
    series_of = defaultdict(list)
    try:
        for r in con.execute("SELECT bs.bookId, bs.sequence, s.name FROM bookSeries bs JOIN series s ON s.id = bs.seriesId"):
            series_of[r['bookId']].append({'name': r['name'], 'sequence': r['sequence']})
    except sqlite3.Error: pass
    authors_of = defaultdict(list)
    try:
        for r in con.execute("SELECT ba.bookId, a.name FROM bookAuthors ba JOIN authors a ON a.id = ba.authorId"):
            authors_of[r['bookId']].append(r['name'])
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
        # F480 / F592: the stored product only while it is the book's ASIN (or the related edition of an 'other_edition' book)
        if aud and str(aud.get('asin') or '') != str(r['asin'] or '') and (res.get(key) or {}).get('status') != 'other_edition': aud = {}
        books.append(make_book(key, r['title'] or '', r['relPath'] or '', load_json_str(r['narrators']),
                               aud_narr=aud.get('narrators_raw') if aud else None, aud_authors=aud.get('authors_raw') or [],
                               runtime=aud.get('runtime_sec'), duration=r['duration'], authors=authors_of.get(r['book_id'], []),
                               tags=tags, language=r['language'] or '', series=series_of.get(r['book_id'], []), aud_ok=bool(aud)))
    return books, skipped


def make_book(key, title, rel, narrators, aud_narr=None, aud_authors=(), runtime=None, duration=3600, authors=('Author',), tags=(),
              language='English', series=(), aud_ok=None):
    """A book dict like load_books builds (also for synthetic test rows). aud_narr None = no stored Audible product."""
    aud = {} if aud_narr is None else {'narrators_raw': list(aud_narr), 'authors_raw': list(aud_authors or []),
                                       'runtime_sec': runtime if runtime is not None else duration}
    return dict(key=key, item_id=key.split('_', 1)[-1], title=title, rel=rel, narrators=list(narrators or []), aud=aud,
                aud_ok=bool(aud) if aud_ok is None else aud_ok, duration=duration, authors=list(authors), tags=set(tags),
                language=language, series=list(series), folder=folder_raw(rel))


# ---------------------------------------------------------------- helper coverage (DRY)
def library_spellings(books):
    """NARR_SPELL like note_listing_item builds it (the listing's narratorName split at ', ') -> fills A.NARR_SPELL, returns it."""
    A.NARR_SPELL.clear()
    for bk in books:
        for n in [x.strip() for x in ', '.join(bk['narrators']).split(', ') if x.strip()]:
            A.NARR_SPELL.setdefault(A.narr_fold(n), Counter())[n] += 1
    return A.NARR_SPELL


def one_spelling(bk):
    """The book step's 'one spelling per narrator' pass (lib_ok_ on) -> the new list or None (no change / no Audible match / locked)."""
    if not bk['aud_ok'] or 'lock_narrators' in B.expand_locks(set(bk['tags'])) or not bk['narrators']: return None
    new = []
    for n in bk['narrators']:
        c = A.narrator_canonical(B.role_base(n) if B.is_role_credit(n) else n)
        if nk(c) in CAST_KEYS: c = 'Full Cast'
        if not any(A.narr_fold(c) == A.narr_fold(x) for x in new): new.append(c)
    return new if new != list(bk['narrators']) else None


def split_runs(books):
    """split_joined_narrators DRY on copies -> {key: new list}."""
    recs = [{'id': bk['item_id'], 'lib': bk['key'].split('_', 1)[0], 'title': bk['title'], 'narrators': list(bk['narrators']),
             'tags': B.expand_locks(set(bk['tags']))} for bk in books]
    out = {}

    def upd(iid, key, title, u, old, src, *a, **k):
        if 'narrators' in u: out[key] = list(u['narrators'])
        return True
    import logging; logging.disable(logging.CRITICAL)
    try: B.split_joined_narrators({'abs_update': upd, 'dry_run': True}, copy.deepcopy(recs))
    except Exception as e: out['_error'] = f'{type(e).__name__}: {e}'
    finally: logging.disable(logging.NOTSET)
    return out


def typo(a, b):
    """The book step's typo_ rule: same first names, last name one letter off."""
    ta, tb = fold(a).lower().split(), fold(b).lower().split()
    return len(ta) == len(tb) >= 2 and ta[:-1] == tb[:-1] and ta[-1] != tb[-1] and ta[-1][0] == tb[-1][0] and abs(len(ta[-1]) - len(tb[-1])) <= 1 \
        and sum(x != y for x, y in zip(ta[-1], tb[-1])) + abs(len(ta[-1]) - len(tb[-1])) <= 2


def tokens(n): return [w for w in re.findall(r'[a-z]+', fold(n).lower())]


def middle_only(a, b):
    """The same first and last name, one form has extra middle names / initials ('Will M. Watt' / 'Will Watt')."""
    ta, tb = sorted((tokens(SUFFIX_RE.sub('', a)), tokens(SUFFIX_RE.sub('', b))), key=len)
    if len(ta) < 2 or len(tb) <= len(ta) or ta[0] != tb[0] or ta[-1] != tb[-1]: return False
    it = iter(tb[1:-1])
    return all(w in it for w in ta[1:-1])


# ---------------------------------------------------------------- audit
def audit(books):
    """Flags every book in place (bk['flags'], bk['locked']) -> {group: [(book, flag)]}. A.NARR_SPELL is restored afterwards."""
    saved = copy.deepcopy(A.NARR_SPELL)
    try: return _audit(books)
    finally: A.NARR_SPELL.clear(); A.NARR_SPELL.update(saved)


def _audit(books):
    groups = defaultdict(list)
    spell = library_spellings(books)
    split = split_runs(books)
    solo_keys = Counter(nk(n) for bk in books for n in bk['narrators'] if n)  # names standing alone as an entry
    lib_forms = Counter(n for bk in books for n in bk['narrators'] if n)  # every spelling, how often

    def flag(bk, name, helper=None, note='', narr=''):
        if bk['locked']: return
        f = {'flag': name, 'helper': helper, 'note': note, 'narrator': narr}
        if any(x['flag'] == name and x['narrator'] == narr for x in bk['flags']): return
        bk['flags'].append(f); groups[name].append((bk, f))

    for bk in books:
        bk['flags'] = []
        bk['locked'] = bool(B.expand_locks(set(bk['tags'])) & {'lock_narrators'}) or bool(bk['tags'] & NARR_LOCKS)
        bk['sim_one'] = one_spelling(bk)
        bk['sim_split'] = split.get(bk['key'])

    def h_one(bk, n):
        """book_step:one_spelling when the simulated pass changes this entry."""
        return 'book_step:one_spelling' if bk['sim_one'] is not None and n not in bk['sim_one'] else None

    for bk in books:
        ns, aud = bk['narrators'], bk['aud']
        aud_n = list(dict.fromkeys(B.role_base(n) if B.is_role_credit(n) else n for n in (aud.get('narrators_raw') or []) if n))
        aud_p = people(aud_n)
        rt = rt_diff(bk) if aud else None
        rt_same = rt is not None and rt <= SAME_RT
        rt_fill = aud and (rt is None or rt <= A.EDITION_FILL_MIN * 60)
        fold_people = [x for x in (bk['folder'] or []) if not is_ph(x) and not re.search(r'(?i)full\s*cast', x)]
        f_cast = any(re.search(r'(?i)full\s*cast|^various$', x) for x in (bk['folder'] or []))
        fk, ak, audk = pkeys(fold_people), pkeys(ns), pkeys(aud_p)
        auth_k = {nk(a) for a in bk['authors']} | A.narr_keys(bk['authors'])
        bk['same_rec'] = bool(aud) and (bool(A.same_recording(bk['duration'], ns, {'runtime_sec': aud.get('runtime_sec'), 'narrators_raw': aud_n}))
                                        or (rt_same and bool(ak & audk)))  # narr_fold: a doubled word is the same person

        # 1. junk / placeholders per entry
        for n in ns:
            k = nk(n)
            s = str(n)
            if k in CAST_KEYS:
                if s != 'Full Cast': flag(bk, 'placeholder:full_cast_spelling', h_one(bk, n), repr(s), s)
                continue
            if k == 'thefullcastfamily': flag(bk, 'placeholder:cast_credit', None, repr(s), s); continue
            if k in VARIOUS_KEYS:
                if people(ns): flag(bk, 'placeholder:various_next_to_names', None, f"{s!r} next to {people(ns)}", s)
                else: flag(bk, 'placeholder:various_alone', None, repr(s), s)
                continue
            if k in UNKNOWN_KEYS or re.fullmatch(r'(?i)\s*(?:un|not\s+)credited\s*|\s*anonymous\s*|\s*n/?a\s*', s):
                flag(bk, 'placeholder:unknown', None, repr(s), s); continue
            if s != s.strip() or re.search(r'\s{2,}', s): flag(bk, 'junk:whitespace', h_one(bk, n), repr(s), s)
            if ' + ' in s: flag(bk, 'junk:joined_plus', 'split_joined_narrators' if bk['sim_split'] else None, repr(s), s); continue
            if B.is_role_credit(s): flag(bk, 'junk:role_suffix', h_one(bk, n), repr(s), s); continue
            if re.search(r'[()\[\]{}<>]', s): flag(bk, 'junk:brackets', None, repr(s), s)
            elif RE_ROLE_WORD.search(s): flag(bk, 'junk:role_word', None, repr(s), s)
            if RE_FILE_PART.search(s): flag(bk, 'junk:file_part', None, repr(s), s)
            if RE_TRAIL.search(s.strip()) and not RE_TRAIL_OK.search(s.strip()): flag(bk, 'junk:punctuation', h_one(bk, n), repr(s), s)
            parts = [p for p in RE_JOIN.split(s.strip()) if p.strip()]
            if len(parts) >= 2 and not SUFFIX_RE.search(s):
                if any(re.fullmatch(re.escape(n_), s.strip(), re.I) for n_ in aud_n):
                    pass  # Audible's same credit as one entry (a joint credit)
                elif all(solo_keys.get(nk(p), 0) >= 1 for p in parts):
                    flag(bk, 'junk:joined_known', None, f"{s!r}: {parts} are narrators elsewhere", s)
                else:
                    flag(bk, 'junk:joined', None, repr(s), s)
            letters = re.sub(r'[^A-Za-zÀ-ÿ]', '', s)
            if len(letters) > 3 and (letters == letters.lower() or (letters == letters.upper() and len(s.split()) >= 2)):
                flag(bk, 'junk:case', h_one(bk, n), repr(s), s)

        # 2. duplicates within the book
        seen = {}
        for n in ns:
            f_ = A.narr_fold(n)
            if f_ and f_ in seen: flag(bk, 'dup:same_name', h_one(bk, n) or ('book_step:one_spelling' if bk['sim_one'] is not None and len(bk['sim_one']) < len(ns) else None),
                                     f"{seen[f_]!r} + {n!r}", n)
            else: seen[f_] = n
        pp = people(ns)
        for i, a in enumerate(pp):
            for b in pp[i + 1:]:
                if A.narr_fold(a) != A.narr_fold(b) and (A.narr_variant(a, b) or typo(a, b)):
                    lo, hi = sorted((a, b), key=lambda x: (lib_forms[x], x))
                    flag(bk, 'dup:variant_dominant' if lib_forms[hi] > lib_forms[lo] else 'dup:variant', None,
                         f"{lo!r} ({lib_forms[lo]}x in library) + {hi!r} ({lib_forms[hi]}x)", lo)

        # 3. empty narrators
        if not people(ns) and not any(nk(n) in CAST_KEYS | VARIOUS_KEYS for n in ns):
            if aud_p and rt_same: flag(bk, 'empty:audible_same_recording', 'book_step:fill_empty' if not ns else None, f"Audible {aud_p} (runtime {rt:.0f} s apart)")
            elif aud_p and rt_fill: flag(bk, 'empty:audible_near_runtime', 'book_step:fill_empty' if not ns else None,
                                         f"Audible {aud_p}" + (f" (runtime {rt / 60:.0f} min apart)" if rt is not None else ''))
            elif fold_people: flag(bk, 'empty:folder_names', None, f"folder {bk['folder']}" + (f"; Audible (other recording, {rt / 60:.0f} min) {aud_p}" if aud_p and rt is not None else ''))
            elif f_cast: flag(bk, 'empty:folder_full_cast', None, f"folder {bk['folder']}")
            elif not ns: flag(bk, 'empty:no_source', None, 'Audible ' + ('not matched' if not aud else f"{aud_p or '-'}"))
            continue

        # 4. vs Audible (only the same recording)
        only_ph = bool(ns) and all(nk(n) in CAST_KEYS | VARIOUS_KEYS for n in ns)
        if aud_p and only_ph:
            if rt_same: flag(bk, 'vs_audible:placeholder_vs_cast', 'book_step:F431', f"ABS {ns}, Audible {aud_p}")
        elif aud_p and bk['same_rec']:
            aud_role_k = {nk(B.role_base(a)) for a in aud.get('authors_raw') or [] if B.is_role_credit(a)}
            resp = A.narr_respell(ns, aud.get('narrators_raw') or [])
            miss = [n for n in aud_p if not (pkeys([n]) & ak)]
            extra = [n for n in people(ns) if not (pkeys([n]) & audk)]
            sp_pairs = [(e, m) for e in extra for m in miss if A.narr_variant(e, m) or typo(e, m)]
            for e, m in sp_pairs:
                # the library's own dominant form against a one-off Audible spelling ('Colleen Delany' 40x, Audible 'Delaney' on one product)
                kind = 'spelling_library_form' if lib_forms[e] > max(lib_forms[m], 1) else 'spelling'
                flag(bk, f'vs_audible:{kind}', 'book_step:respell' if resp else None, f"ABS {e!r} ({lib_forms[e]}x in library) vs Audible {m!r} ({lib_forms[m]}x)", e)
            sp_e, sp_m = {e for e, _ in sp_pairs}, {m for _, m in sp_pairs}
            extra = [e for e in extra if e not in sp_e]
            miss_r = [m for m in miss if m not in sp_m]
            cast = len(people(ns)) >= 5 or len(aud_p) >= 5 or f_cast
            for e in list(extra):
                if pkeys([e]) & auth_k: flag(bk, 'vs_audible:author_extra', None, f"{e!r} is an author; Audible narrators {aud_p}", e); extra.remove(e)
                elif nk(B.role_base(e) if B.is_role_credit(e) else e) in aud_role_k:
                    flag(bk, 'vs_audible:translator_extra', None, f"{e!r} is a role credit on Audible: {[a for a in aud['authors_raw'] if B.is_role_credit(a)]}", e); extra.remove(e)
            if cast and (extra or miss_r):
                # a full cast: Audible's cast list is often shortened / other (GraphicAudio) - one flag per book, not per name
                flag(bk, 'vs_audible:cast_differs', None, f"{len(people(ns))} ABS / {len(aud_p)} Audible names; ABS only {extra or '-'}; Audible only {miss_r or '-'}",
                     f"{len(extra)}+/{len(miss_r)}-")
            else:
                for e in extra: flag(bk, 'vs_audible:extra_name', None, f"{e!r} not in Audible {aud_p}" + (f"; folder {bk['folder']}" if bk['folder'] else ''), e)
                if miss_r:
                    f435 = bool(fold_people) and ak < audk and all(pkeys([m]) & (fk | auth_k) for m in miss_r)
                    if all(pkeys([m]) & (fk | auth_k) for m in miss_r):
                        flag(bk, 'vs_audible:missing_folder_agrees', 'book_step:F435' if f435 else None, f"missing {miss_r}; folder {bk['folder']}", ', '.join(miss_r))
                    else: flag(bk, 'vs_audible:missing_name', None, f"missing {miss_r} (Audible {aud_p})" + (f"; folder {bk['folder']}" if bk['folder'] else ''), ', '.join(miss_r))
            if any(nk(n) in CAST_KEYS for n in ns) and not any(nk(n) in CAST_KEYS for n in aud_n):
                flag(bk, 'vs_audible:full_cast_extra', None, f"ABS {ns}, Audible {aud_p}", 'Full Cast')
        elif aud_p and rt_same and people(ns) and not (ak & audk):
            resp = A.narr_respell(ns, aud.get('narrators_raw') or [])
            same_len_typo = len(ns) == len(aud_n) and all(any(typo(a, b) for b in aud_n) for a in ns)
            if resp or same_len_typo:
                for e in people(ns): flag(bk, 'vs_audible:spelling', 'book_step:respell', f"ABS {ns} vs Audible {aud_p}", e)
            elif ak <= auth_k and not (audk & auth_k):
                flag(bk, 'vs_audible:disjoint_author', 'book_step:author_as_narrator', f"ABS {ns} = author, Audible {aud_p}")
            elif fk & audk and not (ak & (audk | fk)):
                flag(bk, 'vs_audible:disjoint_folder_agrees', 'book_step:folder_audible_agree', f"ABS {ns}, Audible {aud_p}, folder {bk['folder']}")
            else:
                flag(bk, 'vs_audible:disjoint_same_runtime', None, f"ABS {ns}, Audible {aud_p}" + (f", folder {bk['folder']}" if bk['folder'] else ''))

        # 5. folder '{...}' vs ABS (the folder was named from ABS on 2026-11-17 - it can be stale; Audible's same recording decides)
        if bk['folder'] is not None and people(ns):
            aud_conf = bool(aud_p) and rt_same
            if fold_people:
                lack = [x for x in fold_people if not (pkeys([x]) & ak)]   # folder names, ABS not
                more = [x for x in people(ns) if not (pkeys([x]) & fk)]    # ABS names, folder not
                sp = [(a, b) for a in more for b in lack if A.narr_variant(a, b) or typo(a, b)]
                lack = [x for x in lack if x not in {b for _, b in sp}]
                more = [x for x in more if x not in {a for a, _ in sp}]
                aud_has = lambda xs: aud_conf and all(pkeys([x]) & audk for x in xs)
                if only_ph: flag(bk, 'folder:abs_placeholder', None, f"ABS {ns}, folder {bk['folder']}")
                elif not lack and not more and not sp: pass
                elif not lack and not more:
                    a, b = sp[0]
                    kind = 'stale' if aud_conf and pkeys([a]) & audk else 'spelling'
                    if not (aud_conf and pkeys([b]) & audk):  # Audible = folder: flagged in 4 already
                        flag(bk, f'folder:{kind}', None, f"ABS {a!r} vs folder {b!r}" + (f"; Audible {aud_p}" if aud_p else ''), a)
                elif not (fk & ak) and not sp:
                    if aud_conf and ak & audk: flag(bk, 'folder:stale', None, f"ABS {ns}, folder {bk['folder']}, Audible {aud_p}")
                    elif not (aud_conf and fk & audk):  # Audible = folder: flagged in 4 already
                        flag(bk, 'folder:disjoint', None, f"ABS {ns}, folder {bk['folder']}" + (f", Audible {aud_p}" if aud_p else ''))
                elif not lack:
                    flag(bk, 'folder:abs_has_more', None, f"ABS also {more}; folder {bk['folder']}" + (f"; Audible {aud_p}" if aud_p else ''), ', '.join(more))
                elif not more:
                    if not aud_has(lack):  # Audible confirms: flagged in 4 (missing_folder_agrees)
                        flag(bk, 'folder:abs_lacks', None, f"ABS lacks {lack}; folder {bk['folder']}" + (f"; Audible {aud_p}" if aud_p else ''), ', '.join(lack))
                else:
                    flag(bk, 'folder:partial', None, f"ABS {ns}, folder {bk['folder']}" + (f", Audible {aud_p}" if aud_p else ''))
            elif f_cast and len(people(ns)) <= 2 and not only_ph and not (aud_conf and len(aud_p) <= 2):
                flag(bk, 'folder:full_cast_few', None, f"ABS {ns}, folder {bk['folder']}" + (f", Audible {aud_p}" if aud_p else ''))

    # 6. spelling variants across the library
    forms = Counter(n for bk in books for n in bk['narrators'] if n and not is_ph(n) and nk(n) not in CAST_KEYS)
    by_fold = defaultdict(Counter)
    for n, c in forms.items(): by_fold[A.narr_fold(n)][n] += c
    canon = {}
    for f_, cnt in by_fold.items():
        top = max(cnt.items(), key=lambda kv: (kv[1], re.sub(r'(?i)\b(\w+)(?:\s+\1\b)+', r'\1', kv[0]) == kv[0], kv[0] != B.fold_accents(kv[0]), kv[0].count('.'), kv[0]))
        canon[f_] = top[0]
        if len(cnt) < 2: continue
        tie = sorted(cnt.values())[-1] == sorted(cnt.values())[-2]
        for bk in books:
            for n in bk['narrators']:
                if n in cnt and n != top[0]:
                    flag(bk, 'spelling:tie' if tie else 'spelling:minority_form', h_one(bk, n), f"{n!r} ({cnt[n]}x) vs {top[0]!r} ({top[1]}x)", n)
    # forms of different fold keys: near variants, Jr. suffix, name order, middle initial - flagged on the rarer form's books
    tot = Counter()
    for f_, cnt in by_fold.items(): tot[canon[f_]] = sum(cnt.values())
    names = list(tot)
    pairs = []
    by_last = defaultdict(list)
    for n in names:
        t = tokens(SUFFIX_RE.sub('', n))
        if t: by_last[t[-1]].append(n); by_last['#first:' + t[0]].append(n)
    seen_p = set()
    for lst in by_last.values():
        if len(lst) > 400: continue
        for i, a in enumerate(lst):
            for b in lst[i + 1:]:
                if (a, b) in seen_p or A.narr_fold(a) == A.narr_fold(b): continue
                seen_p.add((a, b))
                kind = None
                if nk(SUFFIX_RE.sub('', a)) == nk(SUFFIX_RE.sub('', b)): kind = 'suffix'
                elif sorted(tokens(a)) == sorted(tokens(b)) and len(tokens(a)) >= 2: kind = 'name_order'
                elif middle_only(a, b): kind = 'middle_name'
                elif A.narr_variant(a, b) or typo(a, b): kind = 'near_variant'
                if kind: pairs.append((kind, a, b))
    for kind, a, b in pairs:
        if tot[a] == tot[b] and kind == 'near_variant': minor, major = (a, b) if a > b else (b, a)
        else: minor, major = (a, b) if tot[a] < tot[b] else (b, a)
        if kind == 'near_variant' and tot[major] < 2 * tot[minor]: continue  # neither form dominates: two people, most likely
        mf = A.narr_fold(minor)
        for bk in books:
            for n in bk['narrators']:
                if n and A.narr_fold(n) == mf:
                    flag(bk, f'spelling:{kind}', None, f"{n!r} ({tot[minor]}x) vs {major!r} ({tot[major]}x)", n)
    return groups


def error_flags(bk):
    """The book's flags of the 'Likely real errors' groups (JUDGEMENT 'error') - what the nightly audit reports."""
    return [f for f in bk.get('flags') or [] if JUDGEMENT.get(f['flag'], ('check', ''))[0] == 'error']


def run_audit(db_path, data_dir, lib=MAIN_LIB):
    if os.path.basename(db_path) == 'absdatabase.sqlite' and '/audiobookshelf/' in db_path: raise SystemExit('refusing to open the live DB - make a copy')
    con = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    try: books, skipped = load_books(con, lib, data_dir)
    finally: con.close()
    groups = audit(books)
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
    with open(os.path.join(a.out, 'narrators_audit.json'), 'w', encoding='utf-8') as fh:
        json.dump({'library': a.lib, 'books': len(books), 'flagged': len(flagged), 'skipped': dict(skipped),
                   'groups': {g: len(v) for g, v in sorted(groups.items(), key=lambda x: -len(x[1]))},
                   'helper_changes': {'book_step:one_spelling': sum(1 for b in books if b['sim_one'] is not None and not b['locked']),
                                      'split_joined_narrators': sum(1 for b in books if b['sim_split'] is not None and not b['locked'])},
                   'items': flagged}, fh, ensure_ascii=False, indent=1, default=str)
    write_md(a, books, groups, skipped)
    print(f"{len(books)} books, {len(flagged)} flagged, {len(groups)} groups -> {a.out}")
    for g, v in sorted(groups.items(), key=lambda x: -len(x[1])):
        print(f"{len(v):5d}  gap {sum(1 for _, f in v if not f['helper']):5d}  [{JUDGEMENT.get(g, ('check', ''))[0]}] {g}")


def write_md(a, books, groups, skipped):
    cut = lambda x, n=60: (x[:n] + '…') if x and len(x) > n else (x or '-')

    def ex(bk):
        au = ', '.join(bk['aud'].get('narrators_raw') or []) if bk['aud'] else 'no Audible'
        rt = rt_diff(bk) if bk['aud'] else None
        rts = '' if rt is None else (f" ({rt:.0f}s)" if rt < 600 else f" ({rt / 60:.0f}min)")
        fo = ', '.join(bk['folder']) if bk['folder'] is not None else 'no {}'
        return f"{cut(bk['title'], 45)} | {{{cut(fo, 50)}}} | ABS: {cut(', '.join(bk['narrators']), 60)} | Aud{'=' if bk.get('same_rec') else ''}: {cut(au, 50)}{rts}"
    rank = {'error': 0, 'check': 1, 'fine': 2}
    jd = lambda g: JUDGEMENT.get(g, ('check', ''))[0]
    order = sorted(groups.items(), key=lambda x: (rank[jd(x[0])], -len(x[1])))
    L = [f"# Narrator audit - main library ({len(books)} books, {sum(1 for b in books if b['flags'])} flagged)", '',
         "Offline, read-only. 'GAP' = no script helper would change it. Books with lock_narrators / lock_all / lock_metadata are skipped "
         f"({sum(1 for b in books if b['locked'])}). {dict(skipped) or ''}", '',
         f"Helpers DRY (would change): book_step:one_spelling {sum(1 for b in books if b['sim_one'] is not None and not b['locked'])}, "
         f"split_joined_narrators {sum(1 for b in books if b['sim_split'] is not None and not b['locked'])}. "
         "'Aud=' = Audible's product is the same recording (same_recording: runtime 2 min + a shared narrator); (Ns) = runtime difference.", '']
    for head, j in (('Likely real errors', 'error'), ('Mixed - needs a closer rule / user decision', 'check'), ('Probably fine', 'fine')):
        lst = [(g, v) for g, v in order if jd(g) == j]
        L.append(f"**{head}:** " + ('; '.join(f"{g} {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})" for g, v in lst) or '-'))
        L.append('')
    L.append('Examples: title | {folder} | ABS narrators | Audible narrators [helper] note'); L.append('')
    for g, v in order:
        j = jd(g)
        L.append(f"## [{j}] {g} - {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})")
        if JUDGEMENT.get(g, ('', ''))[1]: L.append(f"_{JUDGEMENT[g][1]}_"); L.append('')
        seen_, pick = set(), []
        for bk, f in sorted(v, key=lambda x: (x[1]['helper'] is not None, x[1]['narrator'].lower(), x[0]['title'])):
            if f['narrator'] and f['narrator'] in seen_ and j != 'error': continue
            seen_.add(f['narrator']); pick.append((bk, f))
            if len(pick) >= {'error': 40, 'check': 15, 'fine': 5}[j]: break
        for bk, f in pick:
            L.append(f"- {ex(bk)} [{f['helper'] or 'GAP'}] {f['note']}")
        if len(v) > len(pick): L.append(f"- … {len(v) - len(pick)} more")
        L.append('')
    with open(os.path.join(a.out, 'narrators_audit.md'), 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(L).rstrip() + '\n')


if __name__ == '__main__':
    main()
