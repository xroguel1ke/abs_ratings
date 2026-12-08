#!/usr/bin/env python3
"""OFFLINE year audit of the main library (field loop 'year' = books.publishedYear, 2026-12-08).

Read-only, no network. Flags every suspicious publishedYear and groups them by pattern, so one rule per group can be built.
For every flag it also says whether one of the script's own helpers would already fix it - a flag no helper covers is a GAP.

The user rule (CLAUDE.md, user decisions 2026-11-15; F131; the 2026-11-15 year fix): publishedYear = the BOOK's first release, not the
audiobook's - Hardcover's release_year, cross-checked (editions, title, language) and NEVER after Audible's release of this recording.
A translation carries the original's year (Die Nornenkoenigin 2003 -> 1993, Eragon - Der Auftrag des Aeltesten 2002 -> 2005, Die
unendliche Geschichte 1979, Alice im Wunderland 1865); a translated light novel the Japanese / Korean / Chinese original's year (F131).
Audible's release of the recording is only the fill for an EMPTY year (and the repair of a broken / future / too-late one).
So an error is: no year, no valid year, a year after this recording's release, or an audiobook / translation release year where the
book is older. The other way round (a German edition carrying the English original's year) is RIGHT by the rule - not flagged.

Helper coverage = the book step's Audible year rules (abs_ratings, 'lock_year' not set), simulated from the stored Audible product
(source_state.json 'aud' while it is the book's ASIN; the step itself needs a live match):
  'book_step:fill_from_audible'   empty year -> the same recording's release year (same_rec_rt 10 min or same_recording_loose, F445);
  'book_step:year_of_date'        a date / text -> the year in it (<= the release, F300 / F388) or the release year ('not a year');
  'book_step:future_year'         a year in the future -> the same recording's release year;
  'book_step:later_than_release'  a year after this recording's release (runtime within 2 min, NEW_RULES_LIBRARY) -> its release year.
The Hardcover first-release step (book_year) needs Hardcover's live data (hardcover_cache.json keeps no year) - its offline traces are
only the last run's log lines in results.json ("Hardcover's year X not taken: <why>"); flags it alone could fix are GAPs here.

Inputs from the DB copy: books (title, publishedYear, language, tags = locks, asin, duration, narrators), libraryItems, bookSeries /
series, bookAuthors / authors. From the abs_scripts dir: source_state.json (Audible 'aud': asin, release, runtime_sec, narrators_raw),
results.json (the last run's log: Hardcover's skipped year + reason), changes.jsonl (the journal: which source wrote the year last -
'book_year' = Hardcover's first release, 'audible_meta' = Audible's recording; dry runs ignored), series_members.json (Audible's series
lists: release of every recording per number and language).

Args (or env): --db COPY of absdatabase.sqlite (a slim copy is enough), --data abs_scripts dir, --out dir -> year_audit.json + .md,
--lib library id (default: main library).
  python tools/field_audit_year.py --db /w/slim.sqlite --data /d --out tests/private/field_audit
"""
import argparse, json, os, re, sqlite3, sys
from collections import defaultdict, Counter
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', '/tmp/cfg')
import abs_ratings as A  # noqa: E402
import abs_series as B  # noqa: E402

MAIN_LIB = '114068f9-142d-4524-b0ef-a349354b5f88'
YEAR_LOCKS = {'lock_year', 'lock_all', 'lock_metadata'}
NOW_Y = datetime.now().year
SAME_RT = 120                                   # same recording: runtime within 2 min (the 'later than release' rule)
FILL_RT = int(getattr(A, 'EDITION_FILL_MIN', 10) * 60)   # recording details only within 10 min (same_rec_rt)
RE_SKIP = re.compile(r"(?:Hardcover's year|Year) (\S+) not taken: (.*)$")

# my judgement per group - 'error' = likely real errors, 'check' = mixed / user decides, 'fine' = probably fine (informational)
JUDGEMENT = {
    'empty:no_year': ('error', 'no year at all (the book step fills an empty year from the same recording)'),
    'invalid:impossible': ('error', f'a year before 1000 or after {NOW_Y} (a file you have cannot be from the future)'),
    'invalid:text_junk': ('error', "the year is no clean 4-digit year ('2016-05-13', 'April 27, 2018 (07-16-24)', ' 2019')"),
    'rule:after_audible_release': ('error', "a year AFTER Audible's release of this book's own ASIN - a book is never younger than its recording"),
    'series:late_outlier_audio_year': ('error', "a numbered volume 2+ years later than the next volume while the rest of the series is in "
                                                "order, and the year is exactly this recording's Audible release - the audiobook's year"),
    'lang:translation_own_year': ('error', "a German edition carrying its own Audible release year although the author's books are "
                                           "translations (English books of the author in the library) and the year never came from Hardcover "
                                           "- the original's year is wanted (Die Nornenkoenigin rule); with evidence the work is older "
                                           "(earlier Hardcover year, series outlier, 5+ years after the earlier volumes recorded within 2 years of it)"),
    'lang:translation_own_year_maybe': ('check', "as lang:translation_own_year, but no evidence the work is older - the translation can "
                                                 "come out the same year (Eragon - Das Erbe der Macht 2011, Murtagh 2023)"),
    'vs_audible:earlier_same_number': ('check', "Audible's series list has another recording of the SAME number and language released before "
                                                "the year (Audible numbers can collide: a re-recording or another book)"),
    'series:late_outlier': ('check', 'a numbered volume later than the volumes around it (rest in order): only 1 year, or the year is not '
                                     'the audio release (Hardcover year of a later edition, or a book written later)'),
    'series:early_outlier': ('check', 'a numbered volume earlier than the volumes around it (rest in order) - a wrongly merged Hardcover '
                                      'edition, or written first (The Witcher, Talking to Dragons)'),
    'vs_hc:skipped_differs': ('check', "the last run's Hardcover year was not taken and differs (fits none of its editions / hit not close "
                                       "enough / only a translation's edition) - the year may be the audiobook's"),
    'source:audio_year_unconfirmed': ('check', "the year is this recording's Audible release and Hardcover never confirmed a first release "
                                               "(no Hardcover match, no book_year write) - right for audio-first books, wrong for older ones"),
    'vs_hc:skipped_ok': ('fine', "the last run's Hardcover year differs but was rightly not taken (later than Audible's release, a light "
                                 "novel's year never moves later, lock, no valid year)"),
    'series:prequel_later': ('fine', 'a prequel / side volume (number 0 or with a fraction) later than the main volumes - written later'),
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


def year_int(v):
    """A clean 4-digit year (int) or None."""
    s = str(v if v is not None else '')
    return int(s) if re.fullmatch(r'\d{4}', s) else None


def rel_year(aud):
    """Audible's release year of the stored product (abs_ratings.parse_release_year: 1900 .. now + 2) or None."""
    try: y = A.parse_release_year((aud or {}).get('release'))
    except Exception: y = None
    return int(y) if y else None


def seq_num(s):
    try: return float(str(s).strip())
    except (TypeError, ValueError): return None


def is_main_volume(q):
    """A numbered main volume (1, 2, 3 ...) - 0 / 0.5 / 4.5 are prequels / side stories (often written later)."""
    return q is not None and q >= 1 and q == int(q)


# ---------------------------------------------------------------- input
def load_journal(data_dir):
    """changes.jsonl -> {key: [(source, old, new)]} of the publishedYear writes (no dry runs), oldest first. Missing file = {}."""
    out = defaultdict(list)
    try:
        with open(os.path.join(data_dir, 'changes.jsonl'), encoding='utf-8') as fh:
            for line in fh:
                if '"publishedYear"' not in line: continue
                try: d = json.loads(line)
                except Exception: continue
                if d.get('field') == 'publishedYear' and not d.get('dry_run') and d.get('key'):
                    out[d['key']].append((str(d.get('source') or ''), d.get('old'), d.get('new')))
    except OSError: pass
    return out


def load_hc_skips(results):
    """results.json -> {key: [(hc_year, reason)]} from the last run's log ("Hardcover's year X not taken: why")."""
    out = {}
    for k, v in (results or {}).items():
        if not isinstance(v, dict): continue
        sk = [(m.group(1), m.group(2).strip()) for x in v.get('log') or [] if isinstance(x, str) and (m := RE_SKIP.search(x))]
        if sk: out[k] = sk
    return out


def load_members(data_dir):
    """series_members.json -> {asin: [(num, language, [(other_asin, num, language, release)])]} (every Audible series list)."""
    sm = load_json(os.path.join(data_dir, 'series_members.json'), {})
    out = defaultdict(list)
    for v in (sm or {}).values():
        mem = [m for m in (v or {}).get('members') or [] if isinstance(m, dict) and m.get('asin')]
        lst = [(m['asin'], str(m.get('num') or ''), str(m.get('language') or ''), str(m.get('release') or '')) for m in mem]
        for m in mem: out[m['asin']].append((str(m.get('num') or ''), str(m.get('language') or ''), lst))
    return out


def load_books(con, lib, data_dir):
    """All books of library `lib` (DB COPY) + the stored sources -> (books, skipped, side)."""
    con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT li.id AS item_id, li.isMissing, b.id AS book_id, b.title, b.language, b.tags, b.asin, b.duration,
                                 b.narrators, b.publishedYear FROM libraryItems li JOIN books b ON b.id = li.mediaId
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
        st = ss.get(key) or {}
        aud = st.get('aud') or {}
        # F480 / F592: the stored product only while it is the book's ASIN (or the related edition of an 'other_edition' book)
        if aud and str(aud.get('asin') or '') != str(r['asin'] or '') and (res.get(key) or {}).get('status') != 'other_edition': aud = {}
        books.append(make_book(key, r['title'] or '', r['publishedYear'], language=r['language'] or '', tags=tags, asin=r['asin'] or '',
                               duration=r['duration'], narrators=load_json_str(r['narrators']), series=series_of.get(r['book_id'], []),
                               authors=authors_of.get(r['book_id'], []), aud=aud,
                               hc_status=(st.get('hardcover') or {}).get('st') or ''))
    side = {'journal': load_journal(data_dir), 'hc_skips': load_hc_skips(res), 'members': load_members(data_dir)}
    return books, skipped, side


def make_book(key, title, year, language='English', tags=(), asin='', duration=3600, narrators=(), series=(), authors=(), aud=None,
              hc_status='found', release=None, runtime=None):
    """A book dict like load_books builds (also for synthetic test rows). release / runtime build a minimal stored Audible product."""
    if aud is None and release is not None:
        aud = {'asin': asin, 'release': release, 'runtime_sec': runtime if runtime is not None else duration, 'narrators_raw': list(narrators or [])}
    return dict(key=key, item_id=key.split('_', 1)[-1], title=title, year=year, language=language, tags=set(tags), asin=asin,
                duration=duration, narrators=list(narrators or []), authors=list(authors or []), aud=aud or {}, hc_status=hc_status,
                series=[s if isinstance(s, dict) else {'name': s, 'sequence': None} for s in series or []])


def side_defaults(side=None):
    s = {'journal': {}, 'hc_skips': {}, 'members': {}}
    s.update(side or {})
    return s


# ---------------------------------------------------------------- helper coverage (the book step's Audible year rules, simulated)
def book_step_year(bk):
    """(helper name, new year) the book step's Audible year rules would write for this book, or (None, None).
    Mirrors abs_ratings' block 'if lock_year not in tags' (same_rec_fill_ = runtime within EDITION_FILL_MIN or same_recording_loose)."""
    aud, cur = bk['aud'], bk['year']
    if not aud or B.expand_locks(set(bk['tags'])) & YEAR_LOCKS: return None, None
    new = rel_year(aud)
    dur, rt = bk.get('duration'), aud.get('runtime_sec')
    same_rt = not (dur and rt) or abs(dur - rt) <= FILL_RT
    try: loose = A.same_recording_loose(dur, bk['narrators'], aud)
    except Exception: loose = False
    if not new or not (same_rt or loose): return None, None
    s = str(cur if cur is not None else '')
    if not cur and cur != 0: return 'book_step:fill_from_audible', new
    if not re.fullmatch(r'\s*\d{4}\s*', s):
        iso = re.search(r'(?<!\d)(1[5-9]\d\d|20\d\d)(?!\d)', s)
        if iso and int(iso.group(1)) <= new: return 'book_step:year_of_date', int(iso.group(1))
        return 'book_step:year_of_date', new
    cy = int(s.strip())
    if cy > NOW_Y and new != cy and new <= NOW_Y: return 'book_step:future_year', new
    if getattr(A, 'NEW_RULES_LIBRARY', True) and cy > new and dur and rt and abs(dur - rt) <= SAME_RT: return 'book_step:later_than_release', new
    return None, None


# ---------------------------------------------------------------- audit
def audit(books, side=None):
    """Flags every book in place (bk['flags'], bk['locked']) -> {group: [(book, flag)]}."""
    side = side_defaults(side)
    groups = defaultdict(list)

    def flag(bk, name, helper=None, note='', should=''):
        if bk['locked']: return
        if any(x['flag'] == name for x in bk['flags']): return
        f = {'flag': name, 'helper': helper, 'note': note, 'should': str(should or '')}
        bk['flags'].append(f); groups[name].append((bk, f))

    lang_of = lambda bk: str(bk['language'] or '').strip().lower()
    en_authors = {B.author_key(a) if hasattr(B, 'author_key') else a.lower() for bk in books if lang_of(bk) in ('english', 'eng', 'en')
                  for a in bk['authors'] if a}
    akey = (lambda a: B.author_key(a)) if hasattr(B, 'author_key') else (lambda a: a.lower())

    for bk in books:
        bk['flags'] = []
        bk['locked'] = bool(B.expand_locks(set(bk['tags'])) & YEAR_LOCKS)
        bk['sim'] = book_step_year(bk)
        j = side['journal'].get(bk['key']) or []
        bk['src'] = j[-1][0] if j else ''
        bk['hc_year_written'] = any(x[0] == 'book_year' or x[0].startswith('manual') or x[0].startswith('applied') for x in j)

    for bk in books:
        raw = bk['year']
        s = str(raw if raw is not None else '')
        ry = rel_year(bk['aud'])
        hlp, val = bk['sim']
        # 1. empty / broken
        if not s.strip():
            flag(bk, 'empty:no_year', hlp, f"no year; Audible release {bk['aud'].get('release') or '-'}", val or (ry or '?')); continue
        if not re.fullmatch(r'\d{4}', s):
            m = re.fullmatch(r'\s*(\d{1,4})\s*', s)
            if m and (int(m.group(1)) < 1000 or int(m.group(1)) > NOW_Y):
                flag(bk, 'invalid:impossible', hlp, f"year {s!r}", val or ry or '?')
            else:
                flag(bk, 'invalid:text_junk', hlp, f"year {s!r}", val or ry or '?')
            continue
        y = int(s)
        if y < 1000 or y > NOW_Y:
            flag(bk, 'invalid:impossible', hlp if hlp in ('book_step:future_year',) else None, f"year {y}; Audible release {bk['aud'].get('release') or '-'}",
                 val or ry or '?'); continue
        # 2. never after Audible's release of this recording
        if ry and y > ry:
            flag(bk, 'rule:after_audible_release', hlp if hlp == 'book_step:later_than_release' else None,
                 f"Audible release of {bk['aud'].get('asin')}: {bk['aud'].get('release')}" + ('' if hlp else
                 f" (runtime {int(bk['duration'] or 0) // 60} vs {int(bk['aud'].get('runtime_sec') or 0) // 60} min: the step needs 2 min)"),
                 f"<= {ry}")
        # 3. another recording of the same number on Audible released earlier
        best = None
        for num, lang, lst in side['members'].get(bk['asin'] or '-', []):
            if not num: continue
            for oa, on, ol, orel in lst:
                oy = year_int(orel[:4])
                if oa != bk['asin'] and on == num and ol == lang and oy and oy < y and (best is None or oy < best[1]): best = (oa, oy, orel, num)
        if best:
            flag(bk, 'vs_audible:earlier_same_number', None, f"Audible lists #{best[3]} also as {best[0]} released {best[2]}", f"<= {best[1]}")
        # 4. the last run's Hardcover year skip
        for hy, why in side['hc_skips'].get(bk['key'], []):
            if hy == s: continue
            ok_ = re.search(r"later than Audible|never moves later|lock_year|no valid year|metadata sync skipped", why)
            flag(bk, 'vs_hc:skipped_ok' if ok_ else 'vs_hc:skipped_differs', None, f"Hardcover {hy} not taken: {why}", '' if ok_ else f"{hy}?")
            break
        # 5. the audiobook's year without a Hardcover confirmation
        if ry and y == ry and not bk['hc_year_written'] and bk['hc_status'] != 'found':
            flag(bk, 'source:audio_year_unconfirmed', None, f"= Audible release {bk['aud'].get('release')}; Hardcover {bk['hc_status'] or '-'}, "
                                                           f"last year source {bk['src'] or 'file tags / ABS'}", '?')
    # 6. series order (per library series, 3+ numbered volumes with years). A main volume (1, 2, 3) is compared with the other MAIN
    #    volumes only (a prequel #0 / side story #4.5 is often written later - Legends & Lattes #1 is no outlier next to #0 2023); a
    #    prequel / side volume with the main volumes.
    by_series = defaultdict(list)
    for bk in books:
        for sr in bk['series']:
            q = seq_num(sr.get('sequence'))
            if sr.get('name') and q is not None and year_int(bk['year']): by_series[B.series_key(sr['name'])].append((q, bk, sr['name']))
    jump = {}   # key -> (sname, prev year): a big jump after the earlier volumes (a translation of an older series)
    for sk, vols in by_series.items():
        vols = sorted({id(v[1]): v for v in vols}.values(), key=lambda v: v[0])
        if len(vols) < 3: continue
        for q, bk, sname in vols:
            y = year_int(bk['year'])
            others = sorted((q2, year_int(b2['year'])) for q2, b2, _ in vols if b2 is not bk and q2 != q and is_main_volume(q2))
            oy = [y2 for _, y2 in others]
            if len(others) < 2 or not all(a <= b for a, b in zip(oy, oy[1:])): continue   # the rest is not in order: no outlier to name
            later = [y2 for q2, y2 in others if q2 > q]; earlier = [y2 for q2, y2 in others if q2 < q]
            # a jump of 5+ years after the earlier volumes whose OWN recordings came out within 2 years of this one (a translated series
            # recorded in one go: Der Engelsturm 2013 after Die Nornenkoenigin 1993, all four recorded 2013) - not a sequel written later
            # (Murtagh 2023 after Eragon 2011, those recorded 2005-2011)
            ery = [rel_year(b2['aud']) for q2, b2, _ in vols if q2 < q and is_main_volume(q2) and b2 is not bk]
            if earlier and y - max(earlier) >= 5 and rel_year(bk['aud']) and ery and all(r2 and abs(r2 - rel_year(bk['aud'])) <= 2 for r2 in ery):
                jump[bk['key']] = (sname, max(earlier))
            late = (later and earlier and y > min(later) and y > max(earlier)) or (not earlier and len(later) >= 2 and y > min(later))
            early = (later and earlier and y < max(earlier) and y < min(later)) or (not later and len(earlier) >= 2 and y < max(earlier))
            ctx = f"{sname} #{q:g}: {y}, before {max(earlier) if earlier else '-'}, after {min(later) if later else '-'}"
            ry = rel_year(bk['aud'])
            if late and not is_main_volume(q):
                flag(bk, 'series:prequel_later', None, ctx)
            elif late and ry and y == ry and y - min(later) >= 2:
                flag(bk, 'series:late_outlier_audio_year', None, ctx + f"; = Audible release {bk['aud'].get('release')}", f"<= {min(later)}")
            elif late:
                flag(bk, 'series:late_outlier', None, ctx + (f"; Audible release {bk['aud'].get('release')}" if ry else ''), f"<= {min(later)}?")
            elif early and is_main_volume(q):
                flag(bk, 'series:early_outlier', None, ctx, f">= {max(earlier)}?")

    # 7. a translation with its own year: a German edition = its own Audible release, never confirmed by Hardcover, by an author whose
    #    books are translations (English books here). Error with evidence that the work is older (an earlier Hardcover year in the last
    #    run's log, a series outlier, or 5+ years after earlier volumes recorded with it); else 'check' (Eragon 4 / Murtagh came out in
    #    German the same year as in English).
    for bk in books:
        y, ry = year_int(bk['year']), rel_year(bk['aud'])
        if not (y and ry and y == ry) or bk['hc_year_written'] or lang_of(bk) not in ('german', 'deu', 'ger', 'de'): continue
        if not any(akey(a) in en_authors for a in bk['authors'] if a): continue
        ev = [f"Hardcover {hy} ({why[:40]})" for hy, why in side['hc_skips'].get(bk['key'], []) if year_int(hy) and year_int(hy) < y][:1]
        ev += [f['flag'] for f in bk['flags'] if f['flag'] in ('series:late_outlier_audio_year', 'series:late_outlier')]
        if bk['key'] in jump: ev.append(f"{jump[bk['key']][0]}: {y} after {jump[bk['key']][1]}")
        flag(bk, 'lang:translation_own_year' if ev else 'lang:translation_own_year_maybe', None,
             f"German edition, = its Audible release {bk['aud'].get('release')}; {', '.join(bk['authors'])} has English books here"
             + (f"; evidence: {'; '.join(ev)}" if ev else ''), f"< {y} (the original's)")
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
    flagged = [{k: (sorted(v) if isinstance(v, set) else v) for k, v in bk.items() if k not in ('tags', 'aud')} for bk in books if bk['flags']]
    with open(os.path.join(a.out, 'year_audit.json'), 'w', encoding='utf-8') as fh:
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
    yrs = Counter('empty' if not str(b['year'] or '').strip() else 'clean' if year_int(b['year']) else 'other' for b in books)
    L = [f"# Year audit - main library ({len(books)} books, {sum(1 for b in books if b.get('flags'))} flagged)", '',
         "Offline, read-only. Rule: publishedYear = the book's first release (Hardcover, cross-checked, never after Audible's release of "
         "this recording; translations / light novels: the original's year). 'GAP' = no script helper would change it offline. "
         f"Books with lock_year / lock_all / lock_metadata are skipped ({sum(1 for b in books if b.get('locked'))}). Years: {dict(yrs)}. "
         f"{dict(skipped) or ''}", '']
    for head, j in (('Likely real errors', 'error'), ('Mixed - needs a closer rule / user decision', 'check'), ('Probably fine', 'fine')):
        lst = [(g, v) for g, v in order if jd(g) == j]
        L.append(f"**{head}:** " + ('; '.join(f"{g} {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})" for g, v in lst) or '-'))
        L.append('')
    L.append('Examples: title | year -> should [helper] evidence'); L.append('')
    for g, v in order:
        j = jd(g)
        L.append(f"## [{j}] {g} - {len(v)} (gap {sum(1 for _, f in v if not f['helper'])})")
        if JUDGEMENT.get(g, ('', ''))[1]: L.append(f"_{JUDGEMENT[g][1]}_"); L.append('')
        pick = sorted(v, key=lambda x: (x[1]['helper'] is not None, x[0]['title']))[:{'error': 40, 'check': 25, 'fine': 8}[j]]
        for bk, f in pick:
            L.append(f"- {cut(bk['title'], 50)} | {bk['year']!s} -> {f['should'] or '-'} [{f['helper'] or 'GAP'}] {f['note']}")
        if len(v) > len(pick): L.append(f"- … {len(v) - len(pick)} more")
        L.append('')
    with open(os.path.join(a.out, 'year_audit.md'), 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(L).rstrip() + '\n')


if __name__ == '__main__':
    main()
