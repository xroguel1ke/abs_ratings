#!/usr/bin/env python3
"""OFFLINE series name + series number audit of the main library (field loop 'series', 2026-12-08).

Read-only, no network. Flags every suspicious series entry and groups them by pattern, so one rule per group can be built.
For every flag it also says whether one of the script's own helpers would already fix it - a flag no helper covers is a GAP.
Helper coverage: the series task's passes (tidy_series_entries -> drop_duplicate_series -> fill_folder_series -> fill_folder_numbers
-> fill_from_subseries, in the task's order) run DRY on a copy of the books, find_merges runs on the same records with the user's
merge decisions; the book step's Audible rules (number from Audible, 'folder and Audible agree', label word) are named
'book_step:...' with the step's own conditions (the step itself needs a live Audible match and cannot run offline).

Inputs from the DB copy: bookSeries / series (name + number), libraryItems.relPath ('<author>/<series>/<NN> - <title> {narrator}'),
books (title, subtitle, tags = locks, asin, duration, narrators, publishedYear, language), bookAuthors / authors.
From the abs_scripts dir: source_state.json (Audible's series: aud.meta_raw.series name / part / asin - only while the stored product is
the book's ASIN, the F480 rule), merge_decisions.json (kept apart / confirmed merges), audible_series.json (Audible's series names).

User rules (series): one series form per series; when unsure leave it unchanged; the user decides the library numbering in ambiguous
cases (Awaken Online, Kingfountain #0 - USER_NUMBERING: their number flags are 'fine').

Args (or env): --db COPY of absdatabase.sqlite (a slim copy is enough), --data abs_scripts dir, --out dir -> series_audit.json + .md,
--lib library id (default: main library).
  python tools/field_audit_series.py --db /w/slim.sqlite --data /d --out tests/private/field_audit
"""
import argparse, copy, difflib, json, os, re, sqlite3, sys
from collections import defaultdict, Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/cfg')
import abs_ratings as A  # noqa: E402
import abs_series as B  # noqa: E402

MAIN_LIB = '114068f9-142d-4524-b0ef-a349354b5f88'
SERIES_LOCKS = {'lock_series', 'lock_all', 'lock_metadata'}
# user decisions 2026-12: the library's own numbering wins in these series (Armageddon = Awaken Online #6, Kingfountain #0)
USER_NUMBERING = {B.series_key('Awaken Online'), B.series_key('The Kingfountain Series')}

# my judgement per group - 'error' = likely real errors, 'check' = mixed / user decides, 'fine' = probably fine (informational)
JUDGEMENT = {
    'num_format:zero_padded': ('error', "'01' - file-name padding (tidy_series_entries strips it)"),
    'num_format:trailing_zero': ('error', "'1.0' - the same number as '1', one form per series"),
    'num_format:label_word': ('error', "'Book 1' / 'Vol. 2' / '#3' - a word is no part of the number"),
    'num_format:whitespace': ('error', 'spaces around the number'),
    'num_format:other': ('check', 'a number that is no number'),
    'num_format:range': ('fine', "a box set / pack keeps Audible's range ('1-3', user 2026-11-09)"),
    'name_format': ('error', "trailing space / format label ('(Light Novel)') / lone bracket in the series name (tidy_series_entries)"),
    'num_vs_audible:folder_agrees_audible': ('error', "ABS number differs from Audible's part (same recording) and the book folder's NN = Audible's part"),
    'num_vs_audible:folder_agrees_abs': ('fine', "the folder NN = the ABS number: the user's own reading order (Audible counts otherwise)"),
    'num_vs_audible:user_decided': ('fine', 'USER_NUMBERING: the user decided the library numbering (Awaken Online, Kingfountain)'),
    'num_vs_audible:audible_number_taken': ('check', "Audible's number belongs to another library book of the series - an own numbering scheme?"),
    'num_vs_audible:other_recording': ('check', 'ABS number differs from Audible, recording not proven the same (runtime / narrator)'),
    'num_vs_audible:other': ('check', 'ABS number differs from Audible, no folder number to decide'),
    'num_vs_folder:decimal': ('check', "decimal mismatch with the folder ('0.1' vs '0.5' - The Assassin's Blade, Audible '0.1 - 0.5')"),
    'num_vs_folder:abs_eq_audible': ('check', "ABS = Audible, the folder NN differs (folder stale or the user's reading order)"),
    'num_vs_folder:other': ('check', 'ABS number differs from the folder NN, Audible does not decide'),
    'missing_number:audible_has': ('error', "no number, Audible (same recording) gives one for this series"),
    'missing_number:folder_has': ('error', 'no number in a numbered series (>= 75 %), the folder of this series gives NN and NN is free'),
    'missing_number:folder_few_numbered': ('check', "no number, the folder of this series gives NN, but the series is too little numbered for fill_folder_numbers ('Hoid's Travails' 03)"),
    'num_outlier': ('check', "a number far beyond the series' others ('Hoid's Travails' #18 next to #1)"),
    'missing_number:folder_is_other_series': ('check', "no number; the folder NN belongs to another (sub-)series ('Osten Ard' in 'Flan's Crows/01')"),
    'missing_number:in_numbered_series': ('check', 'no number in a series whose other books are numbered'),
    'missing_number:unnumbered_series': ('fine', "an umbrella series that is mostly unnumbered ('The Cosmere')"),
    'missing_series:audible_and_folder': ('error', "no series, Audible (same product) and the folder name the same series"),
    'missing_series:audible_only': ('check', 'no series, Audible lists one (the folder does not)'),
    'missing_series:folder_is_series': ('check', 'no series, its folder is a library series of the same author'),
    'missing_series:folder_only': ('check', "no series, a series-style folder '<author>/<X>/<NN> - ...' only"),
    'folder_other_series:audible_lists_folder': ('error', "the folder's series is Audible's series of the book, the book lacks it"),
    'folder_other_series:folder_is_abs_series': ('check', "the book sits in another library series' folder"),
    'folder_other_series:folder_not_a_series': ('check', 'the folder names no series of the book (sub-series / umbrella / wrong folder)'),
    'name_vs_audible:article_suffix': ('check', "the library form differs from Audible only by 'The' / 'Series' ('Mark of the Crijik Series') - one form per series, user decides"),
    'name_vs_audible:spelling': ('check', "the library name is a spelling variant of Audible's name"),
    'dup_series:on_same_book': ('error', "one book holds two ABS series that are one series, same number ('Alcatraz versus' / 'Alcatraz vs.')"),
    'dup_series:split': ('error', 'two ABS series of one author that are one series (same name up to spelling), numbers do not overlap'),
    'dup_series:numbers_overlap': ('check', 'two ABS series with the same name up to spelling, but their numbers overlap (other edition / reading order?)'),
    'dup_series:kept_apart': ('fine', "kept separate by the user's merge decision"),
    'dup_number:audible_disagrees': ('error', "two different works hold this number; Audible gives one of them another number"),
    'dup_number:other': ('check', 'two different works of one language hold the same number in this series'),
    'dup_number:user_decided': ('fine', 'USER_NUMBERING series'),
    'subseries:order_conflict': ('check', 'a sub-series and its umbrella order the shared books differently'),
    'subseries:missing_umbrella': ('check', "a book of a sub-series lacks the umbrella series most of the sub-series' books carry"),
    'single_book_series:numbered_no_audible': ('check', "the series' only library book, number > 1, Audible lists no series ('Gullivers Reisen' in 'Marvel Classics Comics' #6)"),
    'order_vs_year': ('check', "own numbering against the publication years, Audible gives no number ('Sarantine Universe' #5-7)"),
    'series_gap': ('fine', 'missing volumes (not owned) - informational'),
}


# ---------------------------------------------------------------- helpers
def fold(s): return B.fold_accents(str(s or ''))


def numq(q):
    """'3' -> 3.0, '0.5' -> 0.5, '03' -> 3.0; a label / range / empty -> None."""
    q = str(q if q is not None else '').strip()
    return float(q) if re.fullmatch(r'\d+(?:\.\d+)?', q) else None


def fmtn(x): return B._n(x) if x is not None else '-'


def nkey(name):
    """series_key with 'vs.' = 'versus' (Alcatraz)."""
    return B.series_key(re.sub(r'(?i)\bvs\.?(?=\s)', 'versus', str(name or '')))


def similar(a, b):
    """The same series name up to article / generic words / spelling (name_relation's rule: same word count, ratio >= 0.9)."""
    ka, kb = nkey(a), nkey(b)
    if not ka or not kb: return False
    if ka == kb: return True
    if len(ka.split()) != len(kb.split()): return False
    return difflib.SequenceMatcher(None, ka, kb).ratio() >= B.FUZZY_NAME_RATIO and B.series_variant(a) == B.series_variant(b)


def folder_match(name, folder, loose=False):
    """The book's folder names this series. strict: same key / _same_series_name; loose: one name's words inside the other."""
    if not name or not folder: return False
    if nkey(name) and nkey(name) == nkey(folder): return True
    if B._same_series_name(folder, name) or B._same_series_name(name, folder): return True
    if loose:
        w = lambda n: ' ' + B._lbl_words(n) + ' '
        a, b = w(name), w(folder)
        return a.strip() != '' and b.strip() != '' and (a in b or b in a)
    return False


def aud_part_num(part):
    """Audible part -> (number or None, range or None). '1, The Stolen Heir' = a sub-series position: none."""
    if A.aud_part(part) is None: return None, None
    if r := A._novella_range(part): return None, r
    if m := re.fullmatch(r'\s*(\d+(?:\.\d+)?)\s*[-–]\s*(\d+(?:\.\d+)?)\s*', str(part or '')): return None, (float(m.group(1)), float(m.group(2)))
    return numq(part), None


def load_json(path, default):
    try:
        with open(path, encoding='utf-8') as fh: return json.load(fh)
    except Exception: return default


def load_json_str(s):
    try: return json.loads(s) if s else []
    except Exception: return []


def safe(f, *a, **k):
    try: return f(*a, **k)
    except Exception as e: return f'ERR:{type(e).__name__}'


# ---------------------------------------------------------------- input
def load_books(con, lib, data_dir):
    """All books of library `lib` (DB COPY) + Audible's series from source_state.json -> (books, skipped, extra)."""
    con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT li.id AS item_id, li.relPath, li.isMissing, b.id AS book_id, b.title, b.subtitle, b.language, b.tags, b.asin,
                                 b.duration, b.narrators, b.publishedYear FROM libraryItems li JOIN books b ON b.id = li.mediaId
                          WHERE li.libraryId = ? AND li.mediaType = 'book'""", (lib,)).fetchall()
    series_of = defaultdict(list)
    for r in con.execute("SELECT bs.bookId, bs.sequence, s.id AS sid, s.name FROM bookSeries bs JOIN series s ON s.id = bs.seriesId"):
        series_of[r['bookId']].append({'name': r['name'], 'sequence': r['sequence'], 'id': r['sid']})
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
        aser = [{'name': (x.get('name') or '').strip(), 'part': x.get('part'), 'asin': x.get('asin')}
                for x in ((aud.get('meta_raw') or {}).get('series') or []) if (x.get('name') or '').strip()]
        parts = [p for p in str(r['relPath'] or '').replace('\\', '/').split('/') if p.strip()]
        narr = load_json_str(r['narrators'])
        books.append(dict(key=key, item_id=r['item_id'], book_id=r['book_id'], title=r['title'] or '', subtitle=r['subtitle'] or '',
                          language=r['language'] or '', rel=r['relPath'] or '', parts=parts,
                          folder_series=parts[-2] if len(parts) >= 3 else None,
                          folder_num=A.folder_own_number({'relPath': r['relPath'] or ''}),
                          series=series_of.get(r['book_id'], []), aud_series=aser, aud_ok=bool(aud), aud_title=aud.get('title_raw') or '',
                          same_rec=bool(aud) and bool(A.same_recording(r['duration'], narr, {'runtime_sec': aud.get('runtime_sec'), 'narrators_raw': aud.get('narrators_raw') or []})),
                          tags=tags, authors=authors_of.get(r['book_id'], []), year=r['publishedYear'], duration=r['duration'], narrators=narr))
    extra = {'decisions': load_json(os.path.join(data_dir, 'merge_decisions.json'), {}),
             'aud_names': set(load_json(os.path.join(data_dir, 'audible_series.json'), {}) or {})}
    return books, skipped, extra


def make_book(key, title, rel, series=(), aud_series=(), same_rec=True, authors=('Author',), year=None, tags=(), language='English'):
    """A book dict like load_books builds (synthetic rows: tests). series [(name, seq)], aud_series [(name, part)]."""
    parts = [p for p in str(rel or '').split('/') if p.strip()]
    ser = [{'name': n, 'sequence': q, 'id': 'sid:' + n} for n, q in series]
    aser = [{'name': n, 'part': p, 'asin': 'B0' + str(abs(hash(n)) % 10 ** 8)} for n, p in aud_series]
    return dict(key=key, item_id=key.split('_', 1)[-1], book_id='b' + key, title=title, subtitle='', language=language, rel=rel, parts=parts,
                folder_series=parts[-2] if len(parts) >= 3 else None, folder_num=A.folder_own_number({'relPath': rel}), series=ser,
                aud_series=aser, aud_ok=bool(aser), aud_title='', same_rec=same_rec, tags=set(tags), authors=list(authors), year=year,
                duration=3600, narrators=['N'])


# ---------------------------------------------------------------- helper coverage (the series task, DRY)
def task_records(books):
    return [{'id': bk['item_id'], 'lib': bk['key'].split('_', 1)[0], 'title': bk['title'], 'subtitle': bk['subtitle'], 'path': bk['rel'],
             'authors': list(bk['authors']), 'narrators': list(bk['narrators']), 'series': [{'name': x['name'], 'sequence': x['sequence']} for x in bk['series']],
             'tags': B.expand_locks(set(bk['tags'])), 'year': bk['year'], 'added': None, 'language': bk['language'], 'genres': []} for bk in books]


def helper_runs(books, extra):
    """-> ({key: {helper: (old series, new series)}}, merges {series name: target}, rejected [{series, other, reason}])."""
    recs = task_records(books)
    by_id = {r['id']: r for r in recs}
    cur = {'h': None}
    out = defaultdict(dict)

    def upd(iid, key, title, u, old, src, *a, **k):
        if 'series' in u: out[key].setdefault(cur['h'], (copy.deepcopy(by_id[iid]['series']), copy.deepcopy(u['series'])))
        return True
    ctx = {'abs_update': upd, 'dry_run': True, 'audible_series_names': extra.get('aud_names') or set(), 'new_book_days': 0}
    merges, rejected = {}, []
    try:
        ms, rj = B.find_merges(copy.deepcopy(recs), extra.get('decisions') or {}, extra.get('aud_names') or set())
        for m in ms:
            for mem in m['members']: merges[mem.name] = m['target'].name
        rejected = [{'series': x['series'], 'other': x['other'], 'reason': x['reason']} for x in rj]
    except Exception as e: rejected = [{'series': '*', 'other': '*', 'reason': f'find_merges ERR {type(e).__name__}: {e}'}]
    import logging; logging.disable(logging.CRITICAL)
    try:
        for name in ('tidy_series_entries', 'drop_duplicate_series', 'fill_folder_series', 'fill_folder_numbers', 'fill_from_subseries'):
            cur['h'] = name
            try: getattr(B, name)(ctx, recs)
            except Exception as e: out['_errors'][name] = f'{type(e).__name__}: {e}'
    finally: logging.disable(logging.NOTSET)
    return out, merges, rejected


# ---------------------------------------------------------------- audit
def audit(books, extra=None):
    """Flags every book in place (bk['flags'], bk['locked']) -> {group: [(book, flag)]}."""
    extra = extra or {}
    groups = defaultdict(list)
    helpers, merges, rejected = helper_runs(books, extra)
    decisions = extra.get('decisions') or {}

    def flag(bk, name, helper=None, note='', series=''):
        if bk['locked']: return
        f = {'flag': name, 'helper': helper, 'note': note, 'series': series}
        if any(x['flag'] == name and x['series'] == series for x in bk['flags']): return
        bk['flags'].append(f); groups[name].append((bk, f))

    def hlp(bk, name):
        return name if name in helpers.get(bk['key'], {}) else None

    # ---- per ABS series
    ser_books = defaultdict(list)  # series id -> [(book, entry)]
    sname = {}
    for bk in books:
        bk['flags'] = []
        bk['locked'] = bool(bk['tags'] & SERIES_LOCKS)
        for x in bk['series']:
            ser_books[x['id']].append((bk, x)); sname[x['id']] = x['name']
    numbered_share = {sid: (sum(1 for _, x in lst if str(x.get('sequence') or '').strip()), len(lst)) for sid, lst in ser_books.items()}
    held = {sid: {numq(x.get('sequence')) for _, x in lst if numq(x.get('sequence')) is not None} for sid, lst in ser_books.items()}
    # every library series name of an author (for 'the folder is another library series')
    author_series = defaultdict(set)
    for bk in books:
        for a in bk['authors']:
            for x in bk['series']: author_series[B.author_key(a)].add(x['name'])

    for bk in books:
        ser, aser, fs, fn = bk['series'], bk['aud_series'], bk['folder_series'], bk['folder_num']
        fnq = numq(fn)
        boxset = A.is_boxset_title(bk['title'])
        # 1. number / name format
        for x in ser:
            q = x.get('sequence')
            if q is not None and str(q) != '':
                s = str(q)
                if s != s.strip(): flag(bk, 'num_format:whitespace', hlp(bk, 'tidy_series_entries'), repr(s), x['name'])
                s = s.strip()
                if re.fullmatch(r'0\d+(?:\.\d+)?', s): flag(bk, 'num_format:zero_padded', hlp(bk, 'tidy_series_entries'), repr(s), x['name'])
                elif re.fullmatch(r'\d+\.0+', s): flag(bk, 'num_format:trailing_zero', None, repr(s), x['name'])
                elif re.fullmatch(r'(?i)(?:book|vol(?:ume)?\.?|band|teil|part|no\.?|nr\.?|#)\s*\d+(?:\.\d+)?', s):
                    av = [aud_part_num(a['part'])[0] for a in aser if similar(a['name'], x['name'])]
                    flag(bk, 'num_format:label_word', 'book_step:label_word' if numq(re.sub(r'\D*', '', s, count=1)) in av else None, repr(s), x['name'])
                elif re.fullmatch(r'\d+(?:\.\d+)?\s*[-–]\s*\d+(?:\.\d+)?', s): flag(bk, 'num_format:range', None, repr(s), x['name'])
                elif numq(s) is None: flag(bk, 'num_format:other', None, repr(s), x['name'])
            n = x['name'] or ''
            if n != n.strip() or re.search(r'\s{2,}', n) or B.strip_series_format(n) != n.strip() or (n.strip().endswith(')') and '(' not in n):
                flag(bk, 'name_format', hlp(bk, 'tidy_series_entries'), repr(n), n)

        # 2. number vs Audible's part (same series)
        done_num = set()
        for x in ser:
            q = numq(x.get('sequence'))
            if q is None: continue
            for a in aser:
                if not similar(a['name'], x['name']): continue
                pn, rng = aud_part_num(a['part'])
                if rng and rng[0] <= q <= rng[1]: break
                if pn is None or pn == q: continue
                own = folder_match(x['name'], fs) and fnq is not None
                note = f"ABS #{fmtn(q)} vs Audible #{a['part']}" + (f", folder {fn}" if fn else '')
                if nkey(x['name']) in USER_NUMBERING: kind, h = 'user_decided', None
                elif own and fnq == pn: kind, h = ('folder_agrees_audible' if bk['same_rec'] else 'other_recording'), 'book_step:folder_audible_agree'
                elif own and fnq == q: kind, h = 'folder_agrees_abs', None
                elif not bk['same_rec']: kind, h = 'other_recording', None
                elif pn in held.get(x['id'], set()): kind, h = 'audible_number_taken', None
                else: kind, h = 'other', None
                flag(bk, f'num_vs_audible:{kind}', h, note, x['name']); done_num.add(x['id'])
                break

        # 3. number vs the folder NN (the folder IS this series)
        for x in ser:
            q = numq(x.get('sequence'))
            if q is None or fnq is None or q == fnq or x['id'] in done_num or not folder_match(x['name'], fs): continue
            if nkey(x['name']) in USER_NUMBERING: continue
            ap = [aud_part_num(a['part']) for a in aser if similar(a['name'], x['name'])]
            note = f"ABS #{fmtn(q)} vs folder {fn}" + (f", Audible {[a['part'] for a in aser if similar(a['name'], x['name'])]}" if ap else '')
            if (q < 1 and fnq < 1) or (int(q) == int(fnq) and (q != int(q) or fnq != int(fnq))): kind = 'decimal'
            elif any(p == q for p, _ in ap): kind = 'abs_eq_audible'
            else: kind = 'other'
            flag(bk, f'num_vs_folder:{kind}', None, note, x['name'])

        # 4. entry without a number
        for x in ser:
            if str(x.get('sequence') or '').strip() or boxset: continue
            nn, tot = numbered_share.get(x['id'], (0, 0))
            ap = [aud_part_num(a['part'])[0] for a in aser if similar(a['name'], x['name'])]
            ap = [p for p in ap if p is not None]
            if ap:
                flag(bk, 'missing_number:audible_has' if bk['same_rec'] else 'missing_number:in_numbered_series', 'book_step:audible_number',
                     f"Audible #{fmtn(ap[0])}" + ('' if bk['same_rec'] else ' (recording not proven)'), x['name'])
            elif tot >= 2 and nn <= 0.25 * tot:  # an umbrella that is unnumbered on purpose ('Solar Cycle', 'The Cosmere')
                flag(bk, 'missing_number:unnumbered_series', None, f"series {nn}/{tot} numbered", x['name'])
            elif fnq is not None and folder_match(x['name'], fs):
                if nn >= 2 and nn >= 0.75 * tot and fnq not in held.get(x['id'], set()):
                    flag(bk, 'missing_number:folder_has', hlp(bk, 'fill_folder_numbers'), f"folder {fn}; series {nn}/{tot} numbered", x['name'])
                elif fnq in held.get(x['id'], set()):
                    flag(bk, 'missing_number:in_numbered_series', None, f"folder {fn} is held by another book; series {nn}/{tot} numbered", x['name'])
                else:  # fill_folder_numbers needs >= 75 % numbered and 2+ numbered books ('Hoid's Travails' 2/3, a one-book series)
                    flag(bk, 'missing_number:folder_few_numbered', None, f"folder {fn}; series {nn}/{tot} numbered", x['name'])
            elif fnq is not None and fs:
                flag(bk, 'missing_number:folder_is_other_series', hlp(bk, 'fill_from_subseries'), f"folder '{fs}/{fn}'; series {nn}/{tot} numbered", x['name'])
            elif tot >= 3 and nn >= 0.75 * tot:
                flag(bk, 'missing_number:in_numbered_series', hlp(bk, 'fill_from_subseries'), f"series {nn}/{tot} numbered", x['name'])
            elif tot >= 2:
                flag(bk, 'missing_number:unnumbered_series', None, f"series {nn}/{tot} numbered", x['name'])

        # 5. no series at all
        if not ser:
            fa = [a for a in aser if fs and folder_match(a['name'], fs)]
            if fa:
                flag(bk, 'missing_series:audible_and_folder', 'book_step:add_audible_series', f"Audible '{fa[0]['name']}' #{fa[0]['part'] or '-'}, folder '{fs}/{fn or ''}'", fa[0]['name'])
            elif aser:
                flag(bk, 'missing_series:audible_only', 'book_step:add_audible_series', f"Audible '{aser[0]['name']}' #{aser[0]['part'] or '-'}", aser[0]['name'])
            elif fs:
                lib_names = {n for a in bk['authors'] for n in author_series.get(B.author_key(a), ())}
                hit = next((n for n in lib_names if folder_match(n, fs)), None)
                h = hlp(bk, 'fill_folder_series')
                if hit: flag(bk, 'missing_series:folder_is_series', h, f"folder '{fs}/{fn or ''}' = library series '{hit}'", hit)
                elif fnq is not None: flag(bk, 'missing_series:folder_only', h, f"folder '{fs}/{fn}'", fs)

        # 6. the book has series, none of them is its folder's series
        if ser and fs and not any(folder_match(x['name'], fs, loose=True) for x in ser):
            if any(folder_match(a['name'], fs) for a in aser):
                a = next(a for a in aser if folder_match(a['name'], fs))
                flag(bk, 'folder_other_series:audible_lists_folder', 'series_cleanup:folder_audible', f"folder '{fs}', Audible '{a['name']}' #{a['part'] or '-'}; book: "
                     + ', '.join(f"{x['name']} #{x.get('sequence') or '-'}" for x in ser), fs)
            else:
                lib_names = {n for a in bk['authors'] for n in author_series.get(B.author_key(a), ())}
                hit = next((n for n in lib_names if folder_match(n, fs) and not any(n == x['name'] for x in ser)), None)
                kind = 'folder_is_abs_series' if hit else 'folder_not_a_series'
                flag(bk, f'folder_other_series:{kind}', None, f"folder '{fs}/{fn or ''}'; book: " + ', '.join(f"{x['name']} #{x.get('sequence') or '-'}" for x in ser), fs)

    # 7. name vs Audible's name - once per ABS series (on its lowest-numbered book)
    per_series_aud = defaultdict(Counter)
    for bk in books:
        for x in bk['series']:
            for a in bk['aud_series']:
                if similar(a['name'], x['name']) and a['name'].strip().lower() != x['name'].strip().lower(): per_series_aud[x['id']][a['name']] += 1
                elif a['name'].strip().lower() == x['name'].strip().lower(): per_series_aud[x['id']]['='] += 1
    for sid, cnt in per_series_aud.items():
        diff = [(n, c) for n, c in cnt.most_common() if n != '=']
        if not diff or cnt['=']: continue  # Audible also lists the library's own form ('Dune' next to 'The Dune Sequence')
        an, ac = diff[0]
        lst = sorted(ser_books[sid], key=lambda e: (numq(e[1].get('sequence')) if numq(e[1].get('sequence')) is not None else 1e9, e[0]['title']))
        name = sname[sid]
        kind = 'article_suffix' if nkey(an) == nkey(name) else 'spelling'
        if (merge_id_ := B.merge_id('series', lst[0][0]['key'].split('_', 1)[0], an, name)) and (decisions.get(merge_id_) or {}).get('action') in ('confirmed', 'merge'):
            continue  # the user confirmed the library name for Audible's
        for bk, x in lst:
            if not bk['locked']:
                flag(bk, f'name_vs_audible:{kind}', None, f"library '{name}' ({len(lst)} books) vs Audible '{an}' ({ac}x)" + (f", Audible same name {cnt['=']}x" if cnt['='] else ''), name)
                break

    # 8. two ABS series that are one series
    ids = list(ser_books)
    by_key = defaultdict(list)
    for sid in ids: by_key[nkey(sname[sid])[:4]].append(sid)
    seen = set()
    lib_ = books[0]['key'].split('_', 1)[0] if books else ''
    for _, cand in by_key.items():
        for i, s1 in enumerate(cand):
            for s2 in cand[i + 1:]:
                n1, n2 = sname[s1], sname[s2]
                if not similar(n1, n2) or (s1, s2) in seen: continue
                seen.add((s1, s2))
                a1 = {B.author_key(a) for bk, _ in ser_books[s1] for a in bk['authors']}
                a2 = {B.author_key(a) for bk, _ in ser_books[s2] for a in bk['authors']}
                if not (a1 & a2): continue
                big, small = (s1, s2) if len(ser_books[s1]) >= len(ser_books[s2]) else (s2, s1)
                if B.kept_apart(decisions, 'series', lib_, sname[big], sname[small]):
                    kind = 'kept_apart'
                else:
                    ids_big = {bk['key'] for bk, _ in ser_books[big]}
                    shared = [(bk, x) for bk, x in ser_books[small] if bk['key'] in ids_big]
                    q_big = {numq(x.get('sequence')) for bk, x in ser_books[big] if bk['key'] not in {b['key'] for b, _ in shared}} - {None}
                    q_small = {numq(x.get('sequence')) for bk, x in ser_books[small] if bk['key'] not in ids_big} - {None}
                    kind = 'on_same_book' if shared else ('numbers_overlap' if q_big & q_small else 'split')
                tgt = merges.get(sname[small]) or merges.get(sname[big])
                rj = next((r['reason'] for r in rejected if {r['series'], r['other']} == {sname[big], sname[small]}), '')
                for bk, x in ser_books[small]:
                    h = ('find_merges' if tgt else None)
                    if kind == 'on_same_book' and bk['key'] in {b['key'] for b, _ in ser_books[big]}:
                        h = hlp(bk, 'drop_duplicate_series') or h
                    flag(bk, f'dup_series:{kind}', h, f"'{sname[small]}' ({len(ser_books[small])}) / '{sname[big]}' ({len(ser_books[big])})"
                         + (f" -> merge into '{tgt}'" if tgt else (f" [find_merges: {rj}]" if rj else '')), sname[small])

    # 9.-12. per series: duplicate numbers, gaps, sub-series, single-book series, order vs year
    for sid, lst in ser_books.items():
        name = sname[sid]
        user_dec = nkey(name) in USER_NUMBERING
        by_q = defaultdict(list)
        for bk, x in lst:
            if (q := numq(x.get('sequence'))) is not None: by_q[q].append(bk)
        for q, bl in by_q.items():
            if len(bl) < 2: continue
            for lang in {A.map_language(b['language']) or '' for b in bl}:
                same_l = [b for b in bl if (A.map_language(b['language']) or '') == lang]
                if len(same_l) < 2 or B.distinct_works([A.normalize_title_text(b['title']) for b in same_l]) < 2: continue
                titles = ' / '.join(sorted({b['title'] for b in same_l}))
                for b in same_l:
                    ap = [aud_part_num(a['part'])[0] for a in b['aud_series'] if similar(a['name'], name)]
                    ap = [p for p in ap if p is not None]
                    others_ok = any(any(aud_part_num(a['part'])[0] == q for a in o['aud_series'] if similar(a['name'], name)) for o in same_l if o is not b)
                    kind = 'user_decided' if user_dec else ('audible_disagrees' if ap and q not in ap and others_ok and b['same_rec'] else 'other')
                    flag(b, f'dup_number:{kind}', None, f"#{fmtn(q)}: {titles}" + (f"; Audible gives this book #{fmtn(ap[0])}" if ap else ''), name)
        ints = sorted({int(q) for q in by_q if q == int(q) and q >= 1})
        if len(ints) >= 2:
            miss = [i for i in range(1, ints[-1]) if i not in ints]
            if miss and not user_dec:
                first = min(lst, key=lambda e: numq(e[1].get('sequence')) if numq(e[1].get('sequence')) is not None else 1e9)[0]
                flag(first, 'series_gap', None, f"has {B.fmt_seqs(ints)}, missing {B.fmt_seqs(miss)}", name)
        # single-book series, number > 1, Audible lists no series
        if len(lst) == 1:
            bk, x = lst[0]
            q = numq(x.get('sequence'))
            if q is not None and q > 1 and not any(similar(a['name'], name) for a in bk['aud_series']) and not bk['aud_series']:
                flag(bk, 'single_book_series:numbered_no_audible', None, f"#{fmtn(q)}, Audible {'lists no series' if bk['aud_ok'] else 'not matched'}"
                     + (f", series name has a variant marker {sorted(B.series_variant(name))}" if B.series_variant(name) else ''), name)
        # a number far beyond the rest ('Hoid's Travails' #18 next to #1 - like the book step's #100 outlier rule)
        nums_ = sorted(by_q)
        if not user_dec and len(nums_) >= 2 and nums_[-1] >= 10 and nums_[-1] >= nums_[-2] + 10 and nums_[-1] >= 3 * max(nums_[-2], 1):
            for bk in by_q[nums_[-1]]:
                flag(bk, 'num_outlier', None, f"#{fmtn(nums_[-1])}, the series' other numbers end at #{fmtn(nums_[-2])}", name)
        # order vs year (no Audible number for any book of the series; a chronological / reading-order series is out of year order on purpose)
        if not user_dec and len(lst) >= 3 and not re.search(r'(?i)chronolog|in-world|reading order|publication order', name) and not any(aud_part_num(a['part'])[0] is not None for bk, _ in lst for a in bk['aud_series'] if similar(a['name'], name)):
            seq_ = sorted(((numq(x.get('sequence')), int(str(bk['year'])[:4]), bk) for bk, x in lst
                           if numq(x.get('sequence')) is not None and numq(x.get('sequence')) >= 1 and re.match(r'\d{4}', str(bk['year'] or ''))), key=lambda t: t[0])
            if len(seq_) >= 3:
                keep = lis_keep([y for _, y, _ in seq_])
                for i, (q, y, bk) in enumerate(seq_):
                    if i not in keep:
                        flag(bk, 'order_vs_year', None, f"#{fmtn(q)} ({y}) in " + ', '.join(f"#{fmtn(a)} {b_}" for a, b_, _ in seq_), name)

    # sub-series inside an umbrella: order conflicts, books lacking the umbrella
    co = defaultdict(list)  # (S, U) -> [(book, qs, qu)]
    for bk in books:
        for s in bk['series']:
            for u in bk['series']:
                if s['id'] != u['id'] and not similar(s['name'], u['name']):
                    co[(s['id'], u['id'])].append((bk, numq(s.get('sequence')), numq(u.get('sequence'))))
    for (s, u), pairs in co.items():
        n_s, n_u = len(ser_books[s]), len(ser_books[u])
        if n_s > n_u or len(pairs) < 2: continue
        num_pairs = sorted((qs, qu, bk) for bk, qs, qu in pairs if qs is not None and qu is not None)
        for (qs1, qu1, b1), (qs2, qu2, b2) in zip(num_pairs, num_pairs[1:]):
            if qs1 < qs2 and qu1 > qu2:
                flag(b2, 'subseries:order_conflict', None, f"'{sname[s]}' #{fmtn(qs1)} < #{fmtn(qs2)} but '{sname[u]}' #{fmtn(qu1)} > #{fmtn(qu2)} ({b1['title']} / {b2['title']})", sname[u])
        with_u = {bk['key'] for bk, _, _ in pairs}
        if len(with_u) >= 2 and len(with_u) * 3 >= 2 * n_s and len(with_u) < n_s:
            for bk, x in ser_books[s]:
                if bk['key'] not in with_u and not any(similar(y['name'], sname[u]) for y in bk['series']):
                    flag(bk, 'subseries:missing_umbrella', hlp(bk, 'fill_folder_series') or hlp(bk, 'fill_from_subseries'),
                         f"'{sname[s]}' #{x.get('sequence') or '-'}: {len(with_u)}/{n_s} books of it carry '{sname[u]}'", sname[u])
    groups['_helpers'] = helpers  # not a group: removed by the caller
    return groups


def lis_keep(ys):
    """Indices of a longest non-decreasing subsequence of ys (the books that ARE in year order)."""
    n = len(ys)
    best, prev = [1] * n, [-1] * n
    for i in range(n):
        for j in range(i):
            if ys[j] <= ys[i] and best[j] + 1 > best[i]: best[i], prev[i] = best[j] + 1, j
    i = max(range(n), key=lambda k: (best[k], -k)) if n else -1
    keep = set()
    while i >= 0: keep.add(i); i = prev[i]
    return keep


def error_flags(bk):
    """The book's flags of the 'Likely real errors' groups (JUDGEMENT 'error') - what the nightly audit reports."""
    return [f for f in bk.get('flags') or [] if JUDGEMENT.get(f['flag'], ('check', ''))[0] == 'error']


def run_audit(db_path, data_dir, lib=MAIN_LIB):
    if os.path.basename(db_path) == 'absdatabase.sqlite' and '/audiobookshelf/' in db_path: raise SystemExit('refusing to open the live DB - make a copy')
    con = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    try: books, skipped, extra = load_books(con, lib, data_dir)
    finally: con.close()
    groups = audit(books, extra)
    helpers = groups.pop('_helpers', {})
    return books, skipped, groups, helpers


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--db', default=os.getenv('FA_DB'))
    ap.add_argument('--data', default=os.getenv('FA_DATA', '/mnt/user/appdata/audiobookshelf/abs_scripts'))
    ap.add_argument('--out', default=os.getenv('FA_OUT', 'tests/private/field_audit'))
    ap.add_argument('--lib', default=os.getenv('FA_LIB', MAIN_LIB))
    a = ap.parse_args()
    if not a.db: sys.exit('--db (a COPY of absdatabase.sqlite) is required')
    books, skipped, groups, helpers = run_audit(a.db, a.data, a.lib)
    os.makedirs(a.out, exist_ok=True)
    flagged = [{k: (sorted(v) if isinstance(v, set) else v) for k, v in bk.items() if k != 'tags'} for bk in books if bk['flags']]
    with open(os.path.join(a.out, 'series_audit.json'), 'w', encoding='utf-8') as fh:
        json.dump({'library': a.lib, 'books': len(books), 'flagged': len(flagged), 'skipped': dict(skipped),
                   'groups': {g: len(v) for g, v in sorted(groups.items(), key=lambda x: -len(x[1]))},
                   'helper_changes': {h: sum(1 for k, v in helpers.items() if k != '_errors' and h in v) for h in
                                      ('tidy_series_entries', 'drop_duplicate_series', 'fill_folder_series', 'fill_folder_numbers', 'fill_from_subseries')},
                   'helper_errors': helpers.get('_errors') or {}, 'items': flagged}, fh, ensure_ascii=False, indent=1, default=str)
    write_md(a, books, groups, skipped, helpers)
    print(f"{len(books)} books, {len(flagged)} flagged, {len(groups)} groups -> {a.out}")
    for g, v in sorted(groups.items(), key=lambda x: -len(x[1])):
        print(f"{len(v):5d}  gap {sum(1 for _, f in v if not f['helper']):5d}  [{JUDGEMENT.get(g, ('check', ''))[0]}] {g}")


def write_md(a, books, groups, skipped, helpers):
    cut = lambda x, n=60: (x[:n] + '…') if x and len(x) > n else (x or '-')

    def ex(bk):
        sr = '; '.join(f"{s['name']} #{s.get('sequence') or '-'}" for s in bk['series']) or '-'
        au = '; '.join(f"{s['name']} #{s['part'] or '-'}" for s in bk['aud_series']) or '-'
        return f"{cut(bk['title'], 45)} | {cut('/'.join(bk['parts'][1:]), 70)} | {cut(sr, 60)} | Aud: {cut(au, 50)}"
    rank = {'error': 0, 'check': 1, 'fine': 2}
    jd = lambda g: JUDGEMENT.get(g, ('check', ''))[0]
    order = sorted(groups.items(), key=lambda x: (rank[jd(x[0])], -len(x[1])))
    L = [f"# Series audit - main library ({len(books)} books, {sum(1 for b in books if b['flags'])} flagged)", '',
         "Offline, read-only. 'GAP' = no script helper would change it. Books with lock_series / lock_all / lock_metadata are skipped "
         f"({sum(1 for b in books if b['locked'])}). {dict(skipped) or ''}", '',
         'Series task passes run DRY (would change): ' + ', '.join(f"{h} {sum(1 for k, v in helpers.items() if k != '_errors' and h in v)}" for h in
                                                              ('tidy_series_entries', 'drop_duplicate_series', 'fill_folder_series', 'fill_folder_numbers', 'fill_from_subseries'))
         + (f" - ERRORS {helpers['_errors']}" if helpers.get('_errors') else ''), '']
    for head, j in (('Likely real errors', 'error'), ('Mixed - needs a closer rule / user decision', 'check'), ('Probably fine', 'fine')):
        lst = [(g, v) for g, v in order if jd(g) == j]
        L.append(f"**{head}:** " + ('; '.join(f"{g} {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})" for g, v in lst) or '-'))
        L.append('')
    L.append('Examples: title | folder | ABS series | Audible series [helper] note'); L.append('')
    for g, v in order:
        j = jd(g)
        L.append(f"## [{j}] {g} - {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})")
        if JUDGEMENT.get(g, ('', ''))[1]: L.append(f"_{JUDGEMENT[g][1]}_"); L.append('')
        seen_, pick = set(), []
        for bk, f in sorted(v, key=lambda x: (x[1]['helper'] is not None, x[1]['series'].lower(), x[0]['title'])):
            if f['series'] in seen_ and j != 'error': continue
            seen_.add(f['series']); pick.append((bk, f))
            if len(pick) >= {'error': 40, 'check': 12, 'fine': 4}[j]: break
        for bk, f in pick:
            L.append(f"- {ex(bk)} [{f['helper'] or 'GAP'}] {f['note']}")
        if len(v) > len(pick): L.append(f"- … {len(v) - len(pick)} more")
        L.append('')
    with open(os.path.join(a.out, 'series_audit.md'), 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(L).rstrip() + '\n')


if __name__ == '__main__':
    main()
