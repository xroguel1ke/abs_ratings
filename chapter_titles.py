"""F3615 (owner 2027-01-01): the better name wins. Chapters that lie right get better names, no time moves (the times come from the pauses of the file, never from an e-book).
Three lists: the book's own, Audible's, the table of contents of its e-book (same folder, title and language). A list with real names stays, Audible's before the e-book's; the e-book's comes when there are only numbers
('Chapter 5' against 'Chapter 5: The Long Road') or when the names are visibly worse: cut off, capitals, file names. One list for the whole book, never mixed; Audible's opening and end credits stay.
The proof is the length of every chapter: a mark of the file and an entry of the source belong together when 9 of 10 chapters have the length the source gives them (Audible: seconds, e-book: letters of text at one reading speed)
and no other way to lay the two lists beside each other comes near - or the numbers of both say the same. In doubt everything stays. Pieces of a file ('Part 001 of 233') are no names, a list you set yourself or locked is left alone."""
import json, logging, os, re, time

SOURCE, STATE = 'chapter_names3615', 'chapter_names3615.json'  # journal source; cache/: {library_item: what was asked}
ENOUGH, RIVAL, LEAST, SHIFT = 0.9, 0.25, 5, 4
SPEED = (8.0, 26.0)  # letters of text in a second of recording (the stock: 7,667 - 11,724 words an hour)
PER_RUN = 40  # e-books asked in one chapter check
RE_PIECE = re.compile(r'(?i)\b\d+\s*(?:of|von|/)\s*\d+\b')
RE_FILE = re.compile(r'(?i)\.(?:mp3|m4[ab]|x?html?|wav|flac|ogg)\b|^[\w-]*\d_[\w-]*$|^\S*_\S*_\S*$')
RE_PAGE = re.compile(r'(?i)^\W*(?:copyright|cover|title ?page|titelseite|(?:table of )?contents?|inhalt\w*|impressum|toc|also by|about the author|(?:other )?books by|newsletter)\b')  # a page nobody reads aloud
RE_PART = re.compile(r'(?i)^\W*(?:book|part|volume|vol|buch|teil|band)\b')  # 'Book One' is no chapter one
RE_CUT = re.compile(r'(?:\.\.\.|…)\s*$')
flat = lambda t: re.sub(r'\s+', ' ', str(t or '')).strip()


def real(t):
    """The name says more than a number."""
    import chapter_audio as CA, ebook_content as EC
    t = flat(t); rest = re.sub(r'^\d{1,4}\s*[.:)–—-]\s+', '', t)
    if rest != t: return real(rest) and not re.fullmatch(r'(?i)\W*(?:chapter|kapitel|teil|part|track|cd|disc|section|abschnitt|chapitre|cap[ií]tulo)\W*', rest)  # '3. Smoke' is one, '3. Kapitel' is none
    return 1 < len(t) <= 100 and bool(re.search(r'[^\W\d_]{2}', t)) and not any(r.match(t) for r in (CA.RE_GENERIC, CA.RE_WORD_NUMBER, CA.RE_CREDITS, EC.RE_GENERIC)) and not re.fullmatch(rf'(?i)\W*{CA._NW_}\W*', t) and not RE_PIECE.search(t) and not RE_FILE.search(t)


def named(ts):
    """At least half of the names are real ones, and they differ."""
    import chapter_audio as CA
    ts = [flat(t) for t in ts if not CA.RE_CREDITS.match(flat(t))]; r = [t.lower() for t in ts if real(t)]
    return len(r) >= max(3, len(ts) / 2) and max(map(r.count, r)) <= len(r) / 2 and not CA.numbered_parts([{'title': t} for t in ts])


def ugly(ts):
    """Visibly worse: half of the real names in capitals, or a quarter of them cut off."""
    r = [flat(t) for t in ts if real(t)]; w = [t for t in r if len(re.findall(r'[^\W\d_]', t)) > 3]
    return bool(w) and (sum(t.isupper() for t in w) >= len(w) / 2 or sum(bool(RE_CUT.search(t)) for t in r) >= len(r) / 4)


def grade(ts): return 0 if not named(ts) else 1 if ugly(ts) else 2
def poor(chs): return len(chs or []) >= LEAST and grade([c.get('title') for c in chs]) < 2


def _number(t):
    import ebook_content as EC
    return EC.chapter_number(flat(t))


def match(marks, entries, tol, speed, least):
    """marks [(name, seconds)], entries [(name, length)], both in order -> the shift s (mark i is entry i + s), or None. speed (low, high): how much of an entry's length one second may hold; least: shorter marks prove nothing."""
    n, seen = len(marks), []
    for s in range(-SHIFT, len(entries) - n + SHIFT + 1):
        at = [(i, i + s) for i in range(n) if 0 <= i + s < len(entries)]
        if len(at) < max(LEAST, n - SHIFT): continue
        rate = [entries[j][1] / marks[i][1] for i, j in at if marks[i][1] >= least and entries[j][1] > 0]
        if len(rate) < LEAST: continue
        mid = sorted(rate)[len(rate) // 2]; hit = sum(abs(r / mid - 1) <= tol for r in rate) / len(rate) if speed[0] <= mid <= speed[1] else 0.0
        both = [(a, b) for i, j in at if (a := _number(marks[i][0])) is not None and (b := _number(entries[j][0])) is not None]
        seen.append((hit, len(both) >= 0.8 * len(at) and all(a == b for a, b in both), s))
    good = [x for x in seen if x[0] >= ENOUGH]
    if said := [x for x in good if x[1]]: return said[0][2]
    if not good: return None
    best = max(good); return best[2] if all(x[0] <= best[0] - RIVAL for x in seen if x is not best) else None


def by_number(marks, entries, tol, speed, least):
    """{mark: entry} when the rows differ (the file marks 'Part One', the contents do not): every number stands once on each side, in the same order, and 9 of 10 chapters have the length the entry says. Else None."""
    a, b = ([(q, i) for i, (t, _) in enumerate(x) if not RE_PART.match(flat(t)) and (q := _number(t)) is not None] for x in (marks, entries)); da, db = dict(a), dict(b)
    if len(da) != len(a) or len(db) != len(b): return None
    got = {i: db[q] for q, i in a if q in db}; js = [got[i] for i in sorted(got)]
    if len(got) < max(LEAST, 0.9 * len(a)) or js != sorted(js): return None
    rate = sorted(entries[j][1] / marks[i][1] for i, j in got.items() if marks[i][1] >= least and entries[j][1] > 0)
    if len(rate) < LEAST or not speed[0] <= (mid := rate[len(rate) // 2]) <= speed[1]: return None
    return got if sum(abs(r / mid - 1) <= tol for r in rate) >= ENOUGH * len(rate) else None


def take(chs, entries, tol, speed, least):
    """-> the list with the names of the entries, or None. An entry without a name of its own keeps the book's number when both say the same one."""
    import chapter_audio as CA
    core = [i for i, c in enumerate(chs) if not CA.RE_CREDITS.match(flat(c.get('title')))]
    marks = [(chs[i].get('title'), float(chs[i].get('end') or 0) - float(chs[i].get('start') or 0)) for i in core]
    if len(marks) < LEAST: return None
    s = match(marks, entries, tol, speed, least); to = {k: k + s for k in range(len(core)) if 0 <= k + s < len(entries)} if s is not None else by_number(marks, entries, tol, speed, least)
    if not to: return None
    new, keep = {}, not ugly([c.get('title') for c in chs])
    for k, i in enumerate(core):
        t = flat(entries[to[k]][0]) if k in to else ''
        if RE_PAGE.match(t): return None  # the book's first mark holds something the contents do not know
        if keep and real(chs[i].get('title')): continue  # 'Prelude' among the numbers: a name you have stays
        if t and (real(t) or CA.RE_CREDITS.match(t) or _number(t) != _number(chs[i].get('title'))) and not RE_FILE.search(t): new[i] = t
    out = [dict(c, title=new.get(i, c.get('title'))) for i, c in enumerate(chs)]
    return out if named([out[i]['title'] for i in core]) else None


def from_audible(chs, aud): return take(chs, [(c[2], float(c[1] or 0)) for c in (aud or [None])[0] or [] if float(c[1] or 0) >= 0.5], 0.03, (0.96, 1.04), 60)


def lists(toc, size):
    """The ways to read a table of contents [[depth, label, position]]: its innermost entries, then each level."""
    rows = sorted(((p, i, d, x) for i, (d, x, p) in enumerate(toc or [])), key=lambda r: r[:2])
    inner = [r for k, r in enumerate(rows) if not (k + 1 < len(rows) and rows[k + 1][2] > r[2])]
    for L in (inner, *([r for r in rows if r[2] == d] for d in sorted({r[2] for r in rows}))):
        pos = [r[0] for r in L]; yield [(r[3], b - r[0]) for r, b in zip(L, [*pos[1:], size])]


def from_toc(chs, mp):
    for L in lists((mp or {}).get('toc'), (mp or {}).get('len') or 0):
        if len(L) >= LEAST and named([x for x, _ in L]) and (new := take(chs, L, 0.25, SPEED, 120)): return new
    return None


def better(chs, audible, ebook):
    """-> (list, 'audible' / 'ebook') or (None, ''): the book's own names stay unless another list is of a better kind (numbers < visibly worse names < names)."""
    have = grade([c.get('title') for c in chs]); best = (None, '')
    for L, who in ((audible, 'audible'), (ebook, 'ebook')):
        if L and (g := grade([c['title'] for c in L])) > have: have, best = g, (L, who)
    return best


def allowed(A, key, item, chs, fresh=False):
    import chapter_audio as CA, embed_new as EN, text_chapters as TC
    return bool(A.MATCH_CHAPTERS) and (fresh or key not in A.CH_WRITTEN1251) and poor(chs) and not EN.chapters_locked(item) and 'chapters' not in (A.MANUAL_FIELDS.get(key) or {}) and not CA.duplicate_audio(item) and not EN.past_end(item) \
        and not TC.hand_set(item, chs, A.journal_last(key, 'chapters'))


def ebooks(A):
    """{folder below the library: e-book of the listing}"""
    import ebook_meta as E
    return {k: it for l in A.EBOOK_LIBRARY_IDS or [] for it in A.abs_session.get(f"{A.ABS_URL}/api/libraries/{l}/items").json()['results'] if not it.get('isMissing') and (k := E.folder_key739(it.get('path')))}


def run(A, books, auds, verdicts, read=None, fresh=False):
    """fresh: a new book in the book step, the item carries the chapters written a moment ago. End of a chapter check: books [(library, full item)], auds {ASIN: {'aud'}}, verdicts {key: entry}. Only books whose marks are proven ('proven' / 'computed')."""
    import ebook_content as EC, ebook_meta as E, embed_new as EN
    st, shelf, done, left = A.rw_json(os.path.join(A.SCRIPT_DIR, 'cache', STATE), track=False) or {}, None, 0, PER_RUN; old = dict(st)
    read = read or (lambda b: EC.read(EC.fetch(A, b['id'], int(((b.get('media') or {}).get('ebookFile') or {}).get('metadata', {}).get('size') or b.get('size') or 0))))
    for lib, d in books:
        key = f"{lib}_{d['id']}"; m = d.get('media') or {}; md = m.get('metadata') or {}; chs = m.get('chapters') or []
        if (verdicts.get(key) or {}).get('v') not in ('proven', 'computed') or not allowed(A, key, d, chs, fresh): continue
        a, x = from_audible(chs, (auds.get(str(md.get('asin') or '')) or {}).get('aud')), None
        if not a or poor(a):
            try: shelf = ebooks(A) if shelf is None else shelf
            except Exception as e: logging.warning(f"E-books not listed ({type(e).__name__}: {e}): no chapter names from them"); shelf = {}
            b = shelf.get(E.folder_key739(d.get('path'))); bm = ((b or {}).get('media') or {}).get('metadata') or {}
            if b and (A.map_language(bm.get('language') or '') != A.map_language(md.get('language') or '') or E.core_title(bm.get('title')) != E.core_title(md.get('title'))): b = None
            said = f"{EN.file_print(d)}|{b['id']}|{b.get('size') or (b.get('media') or {}).get('size')}" if b else '-'; e_ = st.get(key) or {}
            if e_.get('q') != said or not b and time.time() - float(e_.get('ts') or 0) > 30 * 86400:
                if b:
                    if not left: continue
                    left -= 1
                    try: x = from_toc(chs, read(b).get('map'))
                    except EC.Unreadable: pass
                    except Exception as e: logging.info(f"{md.get('title')}: its e-book could not be read for chapter names ({type(e).__name__})"); continue
                st[key] = {'q': said, 'ts': int(time.time())}
        new, who = better(chs, a, x)
        if new and A.abs_set_chapters(d['id'], key, md.get('title') or '?', new, chs, SOURCE):
            done += 1; m['chapters'] = new; why = "Audible's list" if who == 'audible' else 'the table of contents of its e-book'
            logging.info(f"{md.get('title')}: 🏷️ chapter names {'would come' if A.DRY_RUN else 'taken'} from {why}: '{chs[0].get('title')}' ... -> {', '.join(repr(c['title']) for c in new[:4])} ... ({len(new)} marks, no time moved)")
    if st != old and not A.DRY_RUN: A.rw_json(os.path.join(A.SCRIPT_DIR, 'cache', STATE), st)
    return done


def due(data_dir, verdicts, most=PER_RUN, now=None):
    """Web UI: proven books with poor names that were not asked yet (or had no e-book 30 days ago)."""
    try:
        with open(os.path.join(data_dir, 'cache', STATE), encoding='utf-8') as f: st = json.load(f)
    except (OSError, ValueError): st = {}
    now = now or time.time()
    return [k for k, e in verdicts.items() if isinstance(e, dict) and e.get('num') and e.get('v') in ('proven', 'computed') and (not (s := st.get(k)) or s.get('q') == '-' and now - float(s.get('ts') or 0) > 30 * 86400)][:most]
