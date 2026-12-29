"""F2283 (2026-12-26): two of our own rules that write one field against each other.
'Rescue Run', 'A Ghost Return' and 'Stories of Hope' lost and got their number (#0) some 30 times each until 2026-12-25 05:51 (`ebook_series732` against `folder_number`), 'Episode III: Revenge of the Sith' went to and fro 11 times. Each pair was
mended by a rule of its own (F914, F842, F847 ...), always after somebody had seen it in the journal. Here is the general stop, asked by abs_update for every write: the journal's last three values of the field are A, B, A, and B is to be written
again.
MAIN fields (title, subtitle, authors, series, narrators, year, ISBN): the write goes through and is only noted in swings.json: the newer rule is mostly the better one ('Lies Sleeping' 2018, 'Elfenkönigin' #5 were to be stopped by the first version of this file). Only after ENOUGH
writes of the same two rules in turn the value of the better proven one stays (else the present one), until the next version. The other fields: the value stays at once, unless the rule that wants B has the better proof (PROOF) or is the later step of the same run: that one writes once more.
Everything is forgotten when the program changes (`since`): a new version has mended rules, what an older one wrote says nothing about them.
Replay on 82,799 writes since 2026-11-04 (value kept against the value of today): see CLAUDE.md.
What is no swing: a value nobody wrote before (C); anything of yours, an undo or a restore (they begin a new history); another ASIN since the last of the three writes; a write older than DAYS.
A held value is no verdict: after AGAIN days the other rule may write once more (a rule mended meanwhile no longer objects, the right value stays). Report for us, not your review list: swings.json, by book and field: what stands, what was to be written, by whom, how often.
An error in here never stops a write."""
import logging, os, time
from datetime import datetime

FILE, DAYS, AGAIN, KEEP, ENOUGH = 'swings.json', 30, 7, 60, 6
MAIN = ('title', 'subtitle', 'authors', 'series', 'narrators', 'publishedYear', 'isbn')
FIELDS = ('title', 'subtitle', 'authors', 'series', 'narrators', 'publishedYear', 'publisher', 'genres', 'language', 'isbn')  # not the texts, labels, pictures and chapters: they follow ratings and files
NOT_OURS = ('applied:', 'manual', 'user_decision', 'review', 'series_page', 'book_page', 'user_alias870', 'ratings_removed', 'ebook_moved803', 'ebook_fix837', 'reapply:')
# who knows better: 4 = several sources compared or the book itself read, 3 = takes away what is no value (role credits, double series, junk genres) or a year from the lists of first editions, 2 = one source, 1 = a folder, a file's own data, a gap filler
PROOF = {4: ('series_proofs1610', 'main_fields924', 'proven_edition1250', 'spoken_narrator', 'year_origin851', 'year_imprint1107', 'series_fixed860', 'number880', 'raw_number2205', 'final_check2660'),
         3: ('genre_cleanup', 'role_credit_removed', 'duplicate_series', 'series_merge', 'year_'),
         1: ('folder_', 'ebook_fields733', 'ebook_opf731', 'title_folder_prefix', 'file_narrator873', 'series_gap1161', 'ebook_fill812', 'hardcover_subtitle')}
LONG = {}  # F3341: the same history without the cut at a new version: {(key, field): [(source, value, t)]}
HIST, ASINS, STATE, SAID, SEEN = {}, {}, {}, set(), set()  # SAID: stopped in this run, SEEN: only noted


def reset(): LONG.clear(); HIST.clear(); ASINS.clear(); STATE.clear(); SAID.clear(); SEEN.clear()


def proof(source): return next((n for n, names in PROOF.items() if str(source or '').startswith(names)), 2)


def value(A, field, v):
    if field == 'series' and isinstance(v, (list, tuple)): return ', '.join(sorted(A.listing_value(field, [x]) for x in v if isinstance(x, dict) and x.get('name')))  # ABS keeps its own order
    return A.listing_value(field, v)


def far(key, field, source, new, t): LONG[(key, field)] = [*LONG.get((key, field), ())[1 - ENOUGH:], (source, new, t)]


def over_versions(now=None):
    """F3341 ('Blood of Dragons', ISBN: five writes in 16 hours, `ebook_isbn_pub755` in the pass a new version makes over the finished books, `page_isbn2646` in the run after it): each new version began the history anew, so a rule that speaks once per version never came to a third write here. The last four writes are two rules in turn, each with its own value,
    the last one within three days: noted, nothing is stopped. -> [(key, field, [(source, value, t)])]"""
    now = now or time.time(); out = []
    for (k, f), h in LONG.items():
        h = [x for x in h if now - x[2] < DAYS * 86400 and x[2] > ASINS.get(k, 0)][-4:]
        if len(h) == 4 and now - h[-1][2] < 3 * 86400 and len({x[0] for x in h}) == len({x[1] for x in h}) == len({x[:2] for x in h}) == 2 and all(x[1] != y[1] for x, y in zip(h, h[1:])): out.append((k, f, h))
    return out


def note(A, key, field, source, old, new, t=None, run=None, old_version=False):
    """A write that is in the journal (or goes there now)."""
    s = str(source or ''); t = time.time() if t is None else t
    if field == 'asin': ASINS[key] = t; return
    if field not in FIELDS: return
    if s.startswith(NOT_OURS) or 'undo' in s: HIST.pop((key, field), None); LONG.pop((key, field), None); return
    o, n = value(A, field, old), value(A, field, new)
    if o == n: return
    far(key, field, s, n, t)
    if old_version: return
    HIST[(key, field)] = [*HIST.get((key, field), ())[1 - ENOUGH:], (s, o, n, t, run or A.RUN_ID)]


def past(A, e):
    """A line of the change journal (journal_last reads it once per run)."""
    if e.get('field') not in FIELDS and e.get('field') != 'asin': return
    try:
        t = datetime.fromisoformat(str(e.get('ts'))).timestamp(); note(A, e.get('key'), e['field'], e.get('source'), e.get('old'), e.get('new'), t, str(e.get('run')), t < since(A))
    except (TypeError, ValueError, AttributeError): pass


def since(A):
    """Since when this version of the program runs here. A new one: the notes of the old are dropped."""
    _load(A); v = STATE['v']; fp = __import__('ebook_meta').program1291()
    if fp and v.get('fp') != fp:
        STATE['v'] = v = {'fp': fp, 't': int(time.time()) - 1}; STATE['d'] = {}
        if not A.DRY_RUN: _save(A, time.time())
    return v.get('t') or 0


def swing(A, key, field, source, old, new, now=None, run=None):
    """-> (source of the present value, first time of the three) when this write would be the next turn of a swing, else None."""
    h = HIST.get((key, field)) or []
    if field not in FIELDS or len(h) < 3 or str(source).startswith(NOT_OURS): return None
    now = now or time.time(); (_, _, a, t1, _), (_, _, b, _, _), (sa, _, c, t3, r3) = h[-3:]
    if a != c or a == b or value(A, field, new) != b or value(A, field, old) != a or str(source) == sa: return None  # the same rule changes its own mind: its source did
    if now - t1 > DAYS * 86400 or ASINS.get(key, 0) > t3: return None
    if r3 == (run or A.RUN_ID): return None  # the later step of one run (Audible's genres, then those of the series): its value is the one meant to stand, the earlier step is stopped in the next run
    return None if proof(source) > proof(sa) and (field not in MAIN or enough(A, key, field, source)) else (sa, t1)  # it writes once more, the other one is stopped then


def enough(A, key, field, source):
    """A main field: the last ENOUGH writes are the same two rules in turn, each with its own value, all since the last ASIN, and this is one of them."""
    h = HIST.get((key, field)) or []
    return len(h) >= ENOUGH and h[0][3] > ASINS.get(key, 0) and len({(x[0], x[2]) for x in h}) == 2 == len({x[0] for x in h}) == len({x[2] for x in h}) and all(x[2] != y[2] for x, y in zip(h, h[1:])) and str(source) in {x[0] for x in h}


def _load(A):
    if not STATE:
        d = A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), track=False); d = {k: v for k, v in d.items() if isinstance(v, dict)} if isinstance(d, dict) else {}
        STATE['v'] = d.pop('_version', {}); STATE['d'] = d
    return STATE['d']


def hold(A, key, title, updates, old_meta, source, now=None):
    """-> the updates without the fields that would swing on. Title and subtitle belong together: both or none."""
    try:
        if not key or not updates or str(source).startswith(NOT_OURS) or 'undo' in str(source) or not any(f in FIELDS for f in updates): return updates
        since(A); A.journal_last(key, 'asin'); now = now or time.time(); stop = {}
        for f, v in updates.items():
            w = swing(A, key, f, source, (old_meta or {}).get(f), v, now)
            if not w: continue
            d = _load(A); k = f'{key}|{f}'; e = d.get(k) or {}
            if f in MAIN:
                if enough(A, key, f, source): stop[f] = (w, d, k, e, v); continue
                a, b = value(A, f, (old_meta or {}).get(f)), value(A, f, v); SEEN.add(k)  # only noted
                if not A.DRY_RUN: d[k] = {'title': title, 'field': f, 'a': a, 'by': w[0], 'b': b, 'wants': str(source), 'since': e.get('since') or now, 't': now, 'n': e.get('n', 0) + 1, 'only noted': True}; _save(A, now)
                continue
            if e.get('since') and now - e['since'] > AGAIN * 86400 and e.get('b') == value(A, f, v):  # one more try; the days count anew
                if not A.DRY_RUN: d[k] = {**e, 'since': now, 'tries': e.get('tries', 0) + 1}; _save(A, now)
                continue
            stop[f] = (w, d, k, e, v)
        if not stop: return updates
        for f, (w, _, k, e, v) in stop.items():
            d = STATE['d']  # _save makes a new one: a field noted or tried again in the same write would have lost this one
            a, b = value(A, f, (old_meta or {}).get(f)), value(A, f, v); same = e.get('a') == a and e.get('b') == b
            if k not in SAID: SAID.add(k); logging.info(f"        ⏸️ '{title}': {f} '{a[:60]}' ({w[0]}) stays, '{b[:60]}' ({source}) is not written: the two rules wrote against each other")
            if not A.DRY_RUN:
                d[k] = {'title': title, 'field': f, 'a': a, 'by': w[0], 'b': b, 'wants': str(source), 'since': e.get('since') if same and e.get('since') else now, 't': now, 'n': (e.get('n', 0) if same else 0) + 1, **({'tries': e['tries']} if same and e.get('tries') else {})}
        if not A.DRY_RUN: _save(A, now)
        gone = set(stop) | ({'title', 'subtitle'} if set(stop) & {'title', 'subtitle'} else set())
        return {f: v for f, v in updates.items() if f not in gone}
    except Exception as e:
        if 'broken' not in SAID: SAID.add('broken'); logging.error(f"⏸️ Two rules against each other: the check failed ({type(e).__name__}: {e}) - changes are written without it")
        return updates


def summary(A):
    """One line at the end of the run. The list is swings.json; the journal has the noted ones, the stopped ones stand nowhere else."""
    n = lambda ks: '; '.join(f"'{e.get('title')}' {e.get('field')} ({e.get('by')} / {e.get('wants')})" for k in sorted(ks)[:5] if (e := (STATE.get('d') or {}).get(k)))
    for k, f, h in (o_ := over_versions()):
        q = f'{k}|{f}'; d = _load(A); e = d.get(q) or {}
        if not A.DRY_RUN and e.get('t') != int(h[-1][2]): d[q] = {**e, 'title': e.get('title') or k[-36:], 'field': f, 'a': h[-1][1], 'by': h[-1][0], 'b': h[-2][1], 'wants': h[-2][0], 'since': e.get('since') or int(h[0][2]), 't': int(h[-1][2]), 'n': e.get('n', 0) + 1, 'only noted': True, 'over versions': True}
    if o_:
        logging.info(f"⏸️ Two rules in turn over several versions of the program: {len(o_)} fields, e.g. {'; '.join(f'{k[-36:][:8]} {f} ({h[-1][0]} / {h[-2][0]})' for k, f, h in o_[:5])} - {FILE}")
        if not A.DRY_RUN: _save(A, time.time())
    if SAID - {'broken'} or SEEN: logging.info(f"⏸️ Two rules against each other: {len(SEEN)} main fields only noted{': ' + n(SEEN) if n(SEEN) else ''}, {len(SAID - {'broken'})} fields stopped{': ' + n(SAID) if n(SAID) else ''} - {FILE}")


def held(key, source):
    """This source was stopped on this book: decided, no other step has to try it for it."""
    return any(k.startswith(f'{key}|') and v.get('wants') == str(source) for k, v in (STATE.get('d') or {}).items() if k in SAID and not v.get('only noted'))


def _save(A, now):
    d = STATE['d'] = {k: v for k, v in sorted(STATE['d'].items(), key=lambda x: -(x[1].get('t') or 0))[:1000] if now - (v.get('t') or 0) < KEEP * 86400}
    A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), {'_version': STATE['v'], **d})
