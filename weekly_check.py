"""F2244 / F2245 (plan point P5.4): the weekly look at what changed without anybody watching, and a copy of the proof files.

F2244 drift: once a week, at the end of a run over the whole library, the main fields of every book are compared with those of a week ago. Every change must have its line in the journal (changes.jsonl, changes_manual_*.jsonl): it is counted by the rule
that wrote it. Left over are changes nobody wrote down (a file read again, a value changed in Audiobookshelf itself, a damaged state) and values that go back and forth (A -> B -> A by our own rules in one week). Only these two give a warning.
Nothing is ever written to Audiobookshelf and no provider is asked. Result: weekly_check.json (the last 8 weeks), the comparison values: weekly_values.json.
F2245 proofs: many settled values rest on what a rule once found out (the copyright page of an e-book, the series the texts name, the spoken credits). Is such a file lost, the next run falls back to the shop's value and turns settled books back
('Lilac Girls' without series_proofs1610.json). So the files are packed once a week into proof_backup/ (the last KEEP weeks); a file that is missing, empty or cut off when a run starts comes back from the newest copy that has it."""
import json, logging, os, re, time, zipfile
from collections import Counter, defaultdict

FILE, VALUES, FOLDER = 'weekly_check.json', 'weekly_values.json', 'proof_backup'
DAYS, KEEP, SETTLED_DAYS = 7, 3, 3
ON = os.getenv('WEEKLY_CHECK', 'true').lower() == 'true'
FIELDS = ('title', 'subtitle', 'authors', 'narrators', 'series', 'publishedYear', 'publisher', 'language')
READ = 'a new file, read by Audiobookshelf'  # F2320
YOURS = ('applied:', 'manual', 'review', 'series_page', 'book_page', 'undo', READ)
# what our own rules found out and cannot simply ask again (or only over many weeks). Caches of answers (Hardcover, Goodreads, Audible) are not in here: they are asked again
STORES = ('series_proofs1610.json', 'page_years2072.json', 'ebook_content.json', 'year_both.json', 'year_imprint1107.json', 'origin_years.json', 'year_pair877.json', 'hand_years2243.json', 'main_fields924.json', 'same_title867.json', 'co_authors889.json',
          'author_typo1403.json', 'side_credit868.json', 'number880.json', 'clean_title879.json', 'series_text1210.json', 'series_aliases.json', 'spoken957.json', 'spoken1280.json', 'spoken_narrators.json', 'audio_readers1070.json', 'apple_text1310.json',
          'publisher1010.json', 'spellings790.json', 'ebook_opf871.json', 'hc_wrong849.json', 'last_written.json', 'manual_fields.json', 'user_drops.json', 'overrides.json', 'review_decisions.json', 'merge_decisions.json')


def plain(A, field, v):
    """In the form of the listing; the ORDER of a book's series is no value (the listing and the book's page give it differently)."""
    v = A.listing_value(field, v); return ', '.join(sorted(re.split(r',\s*', v))) if field == 'series' else v


def values(A, it): return [plain(A, f, A.listing_field(it, f)) for f in FIELDS]


def writes(A, since):
    """The journal since then: {(item, field): [(time, old, new, source)]}, values in the form of the listing. An undone line still says who changed the value."""
    out, day = defaultdict(list), re.compile(rb'"ts": "([^"]{19})'); d_ = os.path.dirname(A.CHANGES_FILE) or '.'
    extra = [os.path.join(d_, f) for f in sorted(os.listdir(d_)) if f.startswith('changes_manual') and f.endswith('.jsonl')]
    for p in [A.CHANGES_FILE] + extra:
        try:
            with open(p, 'rb') as fh:
                for line in __import__('abs_series').steps357(fh):
                    m = day.search(line)
                    if not m or m[1].decode('ascii', 'replace') < since: continue
                    try: e = json.loads(line)
                    except ValueError: continue
                    if isinstance(e, dict) and not e.get('dry_run') and e.get('item') and e.get('field') in FIELDS:
                        out[(e['item'], e['field'])].append((e['ts'], plain(A, e['field'], e.get('old')), plain(A, e['field'], e.get('new')), str(e.get('source') or '?')))
        except OSError: continue
    try: reads = json.load(open(os.path.join(d_, 'file_reads2320.json'), encoding='utf-8'))
    except (OSError, ValueError): reads = {}
    for k, fs in (reads if isinstance(reads, dict) else {}).items():  # F2320: ebook_meta.file_read2320
        for f, rows in fs.items():
            if f in FIELDS: out[(k.partition('_')[2], f)] += [(r[0], plain(A, f, r[1]), plain(A, f, r[2]), READ) for r in rows if r[0] >= since]
    for v in out.values(): v.sort(key=lambda x: x[0])
    return out


def swings(rows):
    """A value our own rules left and came back to. Your own changes and undone ones are no swing. rows: [(time, old, new, source)] -> 'A -> B -> A (rule, rule)' or ''"""
    own = [r for r in rows if not any(s in r[3] if s == 'undo' else r[3].startswith(s) for s in YOURS) and r[1] != r[2]]
    if len(own) < 2 or len(own) != len([r for r in rows if r[1] != r[2]]): return ''
    seq = [own[0][1]] + [r[2] for r in own]
    for i in range(len(seq) - 2):
        if seq[i] and seq[i] in seq[i + 2:]: return f"'{seq[i][:50]}' -> '{seq[i + 1][:50]}' -> '{seq[i][:50]}' ({', '.join(dict.fromkeys(r[3] for r in own))})"
    return ''


def compare(old, now, log, key_item=lambda k: k.partition('_')[2]):
    """old / now: {key: [values]} -> (books compared, {rule: changes}, [(key, field, before, now)] without a line, [(key, field, text)] back and forth)."""
    by, lost, back = Counter(), [], []; both = [k for k in old if k in now]
    for k in both:
        for i, f in enumerate(FIELDS):
            a, b = old[k][i], now[k][i]; rows = log.get((key_item(k), f)) or []
            if s := swings(rows): back.append((k, f, s))
            if a == b: continue
            w = next((r for r in reversed(rows) if r[2] == b), None)
            if w: by[f"{w[3].partition(':')[0]} / {f}"] += 1
            else: lost.append((k, f, a, b))
    return len(both), by, lost, back


def stopped2395(A, since):
    """F2395: the writes the guard against two rules (swings.py, F2283) held back since then: the journal has no line for them. swings.json begins anew with every version of the program, so has this list. -> [[key, title, field, value that stays, by, value held back, by, times]]"""
    d = A.rw_json(os.path.join(A.SCRIPT_DIR, 'swings.json'), track=False); d = d if isinstance(d, dict) else {}
    return [[k.partition('|')[0], e.get('title') or '', e.get('field'), str(e.get('a') or '')[:200], e.get('by'), str(e.get('b') or '')[:200], e.get('wants'), e.get('n', 0)]
            for k, e in d.items() if isinstance(e, dict) and e.get('field') and not e.get('only noted') and (e.get('t') or 0) >= since]


def grouped(lost, name):
    """[(text)] of the changes without a line, the biggest group first: a series that got another name as a whole (all its books at once, no line per book) is ONE change."""
    g = defaultdict(list)
    for k, f, a, b in lost:
        x, y = ({re.sub(r' #\S+$', '', s) for s in v.split(', ')} for v in (a, b)); g[(f, *(', '.join(sorted(v)) for v in (x - y, y - x))) if f == 'series' and x != y else (f, k)].append((k, a, b))
    out = []
    for q, v in sorted(g.items(), key=lambda x: -len(x[1])): out.append(f"series '{q[1][:50]}' -> '{q[2][:50]}' ({len(v)} books)" if len(q) == 3 and len(v) > 1 else f"'{name(v[0][0])}' {q[0]}: '{v[0][1][:50]}' -> '{v[0][2][:50]}'")
    return out


def due(folder):
    try: at = float((json.load(open(os.path.join(folder, VALUES), encoding='utf-8')) or {}).get('at') or 0)
    except (OSError, ValueError, TypeError, AttributeError): return True
    return not 0 <= time.time() - at < DAYS * 86400 - 3 * 3600  # the run a week later starts some minutes earlier


def run(A, stock):
    """stock: [(library id, listed item)]. The end of a run over the whole library."""
    if not ON or A.DRY_RUN or getattr(A, 'ONLY_ITEMS', None) or not due(A.SCRIPT_DIR): return None
    t0 = time.time(); old = A.rw_json(os.path.join(A.SCRIPT_DIR, VALUES), track=False) or {}
    title = {f"{l}_{i['id']}": str(((i.get('media') or {}).get('metadata') or {}).get('title') or '') for l, i in stock}
    now = {f"{l}_{i['id']}": values(A, i) for l, i in stock if not i.get('isMissing') and t0 - float(i.get('addedAt') or 0) / 1000 > SETTLED_DAYS * 86400}  # a new import is still being worked on
    was = old.get('books') or {}
    if was and len(now) < 0.5 * len(was): logging.warning(f"📋 Weekly check: only {len(now)} of {len(was)} books are listed - not compared, the values of last week stay"); return None
    try: __import__('series_watch').look2470(A, __import__('ebook_meta'), stock)  # F2470: what no rule could settle with proof
    except Exception as e: logging.warning(f"🔢 Series watch failed ({type(e).__name__}: {e})")
    if was and old.get('fields') == list(FIELDS):
        since = time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(float(old['at']))); n, by, lost, back = compare(was, now, writes(A, since)); name = lambda k: title.get(k) or k
        rep = {'at': int(t0), 'since': int(old['at']), 'books': n, 'by': dict(by.most_common()), 'unexplained': [[k, name(k), f, a[:200], b[:200]] for k, f, a, b in lost][:200], 'unexplained_n': len(lost), 'back_and_forth': [[k, name(k), f, s] for k, f, s in back][:200], 'back_n': len(back), 'stopped': (stop := stopped2395(A, float(old['at'])))[:200], 'stopped_n': len(stop)}
        logging.info(f"📋 Weekly check: {n} books compared with {time.strftime('%d.%m.', time.localtime(float(old['at'])))}: {sum(by.values())} changes by our rules" + (f" ({', '.join(f'{k} {v}' for k, v in by.most_common(8))})" if by else ''))
        if lost: logging.warning(f"📋 Weekly check: {len(lost)} values changed without a line in the journal (changed in Audiobookshelf itself, a file read again, or a lost state): " + '; '.join(grouped(lost, name)[:6]))
        if back: logging.warning(f"📋 Weekly check: {len(back)} values went back and forth: " + '; '.join(f"'{name(k)}' {f}: {s}" for k, f, s in back[:5]))
        if stop: logging.info(f"📋 Weekly check: {len(stop)} values stand still because two rules wrote against each other: " + '; '.join(f"'{x[1]}' {x[2]}: '{x[3][:50]}' ({x[4]}), held back '{x[5][:50]}' ({x[6]})" for x in stop[:5]))
        p = os.path.join(A.SCRIPT_DIR, FILE); d = A.rw_json(p, track=False); d = d if isinstance(d, dict) else {}; A.rw_json(p, {**d, 'weeks': ([rep] + (d.get('weeks') or []))[:8]})
    A.rw_json(os.path.join(A.SCRIPT_DIR, VALUES), {'at': t0, 'fields': list(FIELDS), 'books': now})
    backup(A)
    return True


def whole(path):
    """A state file that is there and complete: not empty, and its last sign closes it (a write that was cut off does not). Up to 20 MB it is read as well: the run would take an unreadable one as empty and write over it."""
    try:
        with open(path, 'rb') as f:
            if os.path.getsize(path) <= 20e6:
                try: return isinstance(json.load(f), (dict, list))
                except ValueError: return False
            a = f.read(1); f.seek(0, 2); n = f.tell(); f.seek(max(0, n - 16)); return a + f.read().strip()[-1:] in (b'{}', b'[]')
    except OSError: return False


def copies(folder):
    d = os.path.join(folder, FOLDER)
    try: return [os.path.join(d, f) for f in sorted(os.listdir(d), reverse=True) if re.fullmatch(r'proofs_\d{4}-\d\d-\d\d\.zip', f)]
    except OSError: return []


def backup(A):
    """F2245: a file that is damaged or has lost more than half of its size since the last copy gives a warning, and no old copy is thrown away."""
    folder = A.SCRIPT_DIR; old = copies(folder); bad = []; have = [s for s in STORES if whole(os.path.join(folder, s))]
    if not have: return False
    if old:
        try:
            with zipfile.ZipFile(old[0]) as z: was = {i.filename: i.file_size for i in z.infolist()}
        except (OSError, zipfile.BadZipFile): was = {}
        bad = [s for s, n in was.items() if n > 2000 and (s not in have or os.path.getsize(os.path.join(folder, s)) < 0.5 * n)]
    os.makedirs(os.path.join(folder, FOLDER), exist_ok=True); p = os.path.join(folder, FOLDER, time.strftime('proofs_%Y-%m-%d.zip'))
    try:
        with open(p + '.tmp', 'wb') as f:
            with zipfile.ZipFile(f, 'w', zipfile.ZIP_DEFLATED, compresslevel=6) as z:
                for s in have: z.write(os.path.join(folder, s), s)
            f.flush(); os.fsync(f.fileno())
        os.replace(p + '.tmp', p)
    finally:
        if os.path.exists(p + '.tmp'): os.remove(p + '.tmp')  # the disk was full
    if bad: logging.warning(f"🧾 Proof files much smaller than last week or damaged: {', '.join(bad)} - the older copies in {FOLDER} are kept")
    else:
        for x in copies(folder)[KEEP:]: os.remove(x)
    logging.info(f"🧾 {len(have)} proof files copied to {FOLDER} ({os.path.getsize(p) / 1e6:.0f} MB)")
    return True


HEALS = ('year_both.json',)  # has a copy of its own (year_both.json.copy, written with it) and is rebuilt from the journal: both are newer than ours of last week (audio_year.store)
WAIT = 2.0  # seconds between two looks at a file that seems cut off: the import chain may be writing spoken_narrators.json right now


def _back(z, s, p):
    """The new file is whole on the disk before the damaged one is moved away: a full disk changes nothing. With the rights it had (the import chain writes one of them as another user)."""
    try:
        with open(p + '.back', 'wb') as f: f.write(z.read(s)); f.flush(); os.fsync(f.fileno())
        os.chmod(p + '.back', (z.getinfo(s).external_attr >> 16) & 0o777 or 0o644)
        if os.path.exists(p): os.replace(p, p + '.damaged')
        os.replace(p + '.back', p)
    finally:
        if os.path.exists(p + '.back'): os.remove(p + '.back')


def restore(folder, dry=False):
    """F2245, before a run reads its state: a proof file that is missing or cut off comes back from the newest copy that has it. A file that is there and whole is never touched; a damaged copy or a file that cannot be written costs only itself. -> the names"""
    out = []
    if not ON: return out
    try:
        cs = copies(folder); gone = [s for s in STORES if s not in HEALS and not whole(os.path.join(folder, s))] if cs else []
        for _ in range(3):
            if any(os.path.exists(os.path.join(folder, s)) for s in gone): time.sleep(WAIT); gone = [s for s in gone if not whole(os.path.join(folder, s))]
        for c in cs:
            if not gone: break
            try:
                with zipfile.ZipFile(c) as z:
                    for s in [s for s in gone if s in z.namelist()]:
                        try:
                            if not dry: _back(z, s, os.path.join(folder, s))
                        except Exception as e: logging.warning(f"🧾 {s} did not come back from {os.path.basename(c)} ({type(e).__name__}: {e})"); continue
                        gone.remove(s); out.append(s); logging.warning(f"🧾 {s} was missing or damaged: {'would come' if dry else 'came'} back from {os.path.basename(c)}")
            except Exception as e: logging.warning(f"🧾 {os.path.basename(c)} is not readable ({type(e).__name__}: {e}) - the copy before it is asked")
    except Exception as e: logging.warning(f"🧾 Proof files not checked ({type(e).__name__}: {e})")
    return out
