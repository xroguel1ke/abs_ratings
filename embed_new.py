"""Embed the checked metadata into the audio files of NEW books (user decision 2026-12-06, web UI switch EMBED_NEW_BOOKS).

Why: ABS reads the audio tags at every library scan; a value abs_ratings corrected (or cleared) comes back from a wrong tag
(file_tag_subtitle: 41 subtitles ping-ponged). New books are still on the cache disk until the mover runs at night, so their files are
rewritten right after abs_ratings checked them - only books added to ABS < 24 h ago (never array files).

ABS does the writing itself (POST /api/tools/item/<id>/embed-metadata?forceEmbedChapters=1&backup=0 - F634, user 2026-12-09: no backup
copy on the main cache disk; ABS writes a temp file next to the original and swaps it in), then the book is rescanned. Dependency-free (no abs_ratings import): abs_ratings.py runs it at the end
of a quick-mode run, the web UI (webui/core.py quick_poll) uses the same checks to start a retry run for a book that had to wait.
"""
import json, os, re, sys, time, zlib
from datetime import datetime, timezone

# review 2026-12-06: EVERY open review entry blocks (chapters / replaced_file, incomplete, too_long, tmpfile, duplicate_file, nested, moved,
# description ...: forceEmbedChapters=1 would write wrong chapters / data into the file) - except Hardcover (another source disagrees)
NON_BLOCK_KINDS = ('hardcover',)
MAX_AGE_SEC = 24 * 3600   # added to ABS within this time = files still on the cache (the mover runs at night)
MAX_TRIES = 3             # failed embeds per book, then it is given up (logged)
TASK_WAIT_SEC = 30 * 60   # wait at most this long for ABS's embed task
TASK_POLL_SEC = 10
LOCK_FILE = os.getenv('EMBED_LOCK_FILE', '/mnt/user/appdata/abs_m4b_catchup/lock')  # m4b catch-up (host script) converts files while it exists
LOCK_STALE_SEC = 8 * 3600  # = catchup.sh: an older lock is stale


def pending_keys(data_dir):
    """F548 (round 85): books with a saved change that waits for its run (web UI pending_items.json: jobs with kw.only_items) - their
    metadata is about to change, so they are not embedded yet (user rule: never embed a value that is about to change)."""
    out = set()
    for j in load_list(os.path.join(data_dir, 'pending_items.json')):
        if isinstance(j, dict): out.update(str(k) for k in ((j.get('kw') or {}).get('only_items') or []))
    return out


def load_list(path):
    try:
        with open(path, encoding='utf-8') as f: v = json.load(f)
        return v if isinstance(v, list) else []
    except (OSError, ValueError): return []


def embedded_file(data_dir): return os.path.join(data_dir, 'embedded.json')               # {key: iso time of the embed}
def tries_file(data_dir): return os.path.join(data_dir, 'cache', 'embed_tries.json')      # {key: {'n': failed tries, 'error', 'ts'}}


def load(path):
    try:
        with open(path, encoding='utf-8') as f: d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError): return {}


def save(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + '.tmp', 'w', encoding='utf-8') as f: json.dump(data, f, ensure_ascii=False, indent=1)
    os.replace(path + '.tmp', path)


def waits_file(data_dir): return os.path.join(data_dir, 'cache', 'embed_waits1851.json')  # F1851: {key: iso time since when the FIRST embed waits for a listener}


def waits_copy(data_dir): return os.path.join(data_dir, 'embed_waits1851.json')  # the same once more, outside cache/: a lost or damaged note would cost the book its embed for good
def load_waits1851(data_dir): return {**load(waits_copy(data_dir)), **load(waits_file(data_dir))}


def _save_waits1851(data_dir, w):
    import logging
    for p in (waits_copy(data_dir), waits_file(data_dir)):
        try: save(p, w)
        except OSError as e: logging.warning(f"   ⚠️ {p} not saved: {e}")  # never in the way of the other books


def note_wait1851(data_dir, key):
    """F1851: this book's first embed waits because somebody listens to it (or ABS does not tell): the 24 h limit no longer ends it (why_not). No try is counted."""
    w = load_waits1851(data_dir)
    if key not in load(waits_file(data_dir)) or key not in load(waits_copy(data_dir)): _save_waits1851(data_dir, {**w, key: w.get(key) or datetime.now(timezone.utc).isoformat(timespec='seconds')})


NIGHT3612 = "the pauses of a file on the hard disks are read 02:00 - 04:00"  # why of an entry in cache/chapter_refine.json: this book's chapters are not checked yet
NIGHTS3612 = 3 * 24 * 3600  # s: so long an embed waits for that check, then the book is embedded with the chapters it has


def place_why_not3612(key, item, data_dir, now=None):
    """F3612 ('Fairest', 2027-01-01: proven and embedded at 05:20, its file lay on the hard disks, a disk woke up for it): may the FIRST embed write this book's files now? None = yes, else (reason, False).
    All files on the cache pool: at once, but not while the mover may carry them off. None there: 02:00 - 04:00 only, when the disks are awake anyway, on Monday not before the weekly backup is over. Some here, some there,
    or another size than ABS knows: the mover is not through, or ABS has not read the file again. No pool mounted = the files count as lying on the disks. item = the FULL item. Who waits is noted (note_wait1851) and not lost."""
    from datetime import datetime as _dt
    import chapter_audio as CA
    now = now or _dt.now()
    if on_cache1795(item): return ('the mover may be running (01:00 - 06:00)', False) if mover_time1795(now) else None
    if any(CA.cache_path((a.get('metadata') or {}).get('path')) for a in ((item or {}).get('media') or {}).get('audioFiles') or []): return 'only a part of its files lies on the cache disk, or the file is another one than ABS knows', False
    if not CA.audio_window_open(now): return 'its files lie on the hard disks: 02:00 - 04:00', False
    if now.weekday() == 0 and (now.hour, now.minute) < (2, 30): return 'the weekly backup may be running (Monday until 02:30)', False
    e = load(os.path.join(data_dir, 'cache', 'chapter_refine.json')).get(key)
    if isinstance(e, dict) and e.get('why') == NIGHT3612 and now.timestamp() - float(e.get('ts') or 0) < NIGHTS3612: return 'its chapters are checked on the pauses of the file first', False
    return None


def late_why_not1851(data_dir=None):
    """A first embed after the 24 h: the mover has carried the file to the hard disks by then, or is about to (the hour and the place: place_why_not3612). None = go on.
    data_dir: also not within 12 h after the pool was seen nearly full (pool_busy1795's note: that mover may still be at work while the share is falling)."""
    if not (s := pool_share1795()): return None  # not readable: the file is on the hard disks by then as a rule
    if data_dir is None: return ('the cache pool is nearly full (the mover may start)', False) if s[0] >= POOL_FULL1795 else None
    return (w, False) if (w := pool_busy1795(data_dir)) and 'GB free' not in w else None


def values_file(data_dir): return os.path.join(data_dir, 'embedded_values.json')  # F1795: {key: {'at': time in embedded.json, 'n': repeats, 'values': what was written}}


# F1795 (2026-12-25, 'The Dragon's Blade' 1 - 3 went into their files with wrong titles; user decision 2026-12-06): a book is embedded AGAIN only when a field ABS would
# restore from the file is another one than the file has. Never for the description / rating block, publisher, year. Only new imports whose files are proven to lie on the
# cache pool; the stock waits for the user's word.
AGAIN_FIELDS = ('title', 'subtitle', 'authors', 'narrators', 'series', 'genres', 'chapters')
AGAIN_SEC = 7 * 24 * 3600  # since the import. The 24 h of the first embed only GUESS that the mover has not run; here on_cache1795 proves it, the limit just ends the watch (= the mover's own longest pause)
MAX_AGAIN = 2              # repeats per book
AGAIN_RUN = 5              # repeats per run
CH_TOL1795 = 0.5           # s: a chapter start that moved less is the same


def canon1795(field, v):
    """One form for a value from the full item, from the journal (lists of names / dicts) or from a listing ('A #1, B'). The order of names, series and genres does not count.
    None = the value says nothing (a journal entry without it)."""
    if field == 'subtitle': return re.sub(r'\s+', ' ', str(v or '')).strip()
    if v is None: return None
    if field == 'title': return re.sub(r'\s+', ' ', str(v)).strip() or None
    if field == 'chapters':
        try: return [[round(float(c.get('start') or 0), 2), str(c.get('title') or '').strip()] for c in v]
        except (TypeError, ValueError, AttributeError): return None
    if not isinstance(v, str):
        try: v = ', '.join(str(x) if not isinstance(x, dict) else f"{x.get('name')} #{x['sequence']}" if x.get('sequence') not in (None, '') else str(x.get('name')) for x in v if x)
        except TypeError: return None
    return sorted({re.sub(r'\s+', ' ', p).strip() for p in v.split(',')} - {''})


def item_values1795(item):
    """{field: value} of a FULL item."""
    m = (item or {}).get('media') or {}; md = m.get('metadata') or {}
    return {f: canon1795(f, m.get('chapters') if f == 'chapters' else md.get(f)) for f in AGAIN_FIELDS}


def changed1795(old, item):
    """The fields that differ from the embedded values, in the order of AGAIN_FIELDS; a field one side says nothing about is no difference."""
    def same(f, a, b):
        if f != 'chapters': return a == b
        try: return len(a) == len(b) and all(abs(x[0] - y[0]) <= CH_TOL1795 and x[1] == y[1] for x, y in zip(a, b))
        except (TypeError, IndexError): return True  # damaged: no evidence
    now, old = item_values1795(item), old if isinstance(old, dict) else {}
    return [f for f in AGAIN_FIELDS if old.get(f) is not None and now[f] is not None and type(old[f]) is type(now[f]) and not same(f, old[f], now[f])]


def journal_values1795(journal, keys):
    """For books without remembered values (embedded before F1795, damaged file): {key: {'n': repeats, 'values'}} from changes.jsonl. The 'old' of a field's first write
    after the last embed is what the file got; a field without a later write is left out (nothing of ours has changed it). A book without an embed entry is left out."""
    keys, out = set(keys), {}
    if not keys: return out
    try:
        with open(journal, encoding='utf-8', errors='replace') as f:
            for l in __import__('abs_series').steps357(f):
                i = l.find('"key": "')
                if i < 0 or l[i + 8:l.find('"', i + 8)] not in keys: continue
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict) or e.get('dry_run') or e.get('key') not in keys: continue
                k, fld = e['key'], e.get('field')
                if fld == 'file_tags' and e.get('source') == 'embed': out[k] = {'n': out[k]['n'] + 1 if k in out else 0, 'values': {}}
                elif k in out and fld in AGAIN_FIELDS: out[k]['values'].setdefault(fld, canon1795(fld, e.get('old')))
    except OSError: return {}
    return out


def embedded_values1795(data_dir, keys, embedded=None):
    """{key: {'n', 'values'}} of embedded books: remembered, else from the journal (read once for all). An entry that is not the one of the last embed does not count."""
    emb = load(embedded_file(data_dir)) if embedded is None else embedded
    mem, out = load(values_file(data_dir)), {}
    for k in keys:
        e = mem.get(k)
        if k in emb and isinstance(e, dict) and isinstance(e.get('values'), dict) and type(e.get('n')) is int and e.get('at') == emb[k]: out[k] = e
    if (rest := [k for k in keys if k in emb and k not in out]): out.update(journal_values1795(journal_file(data_dir), rest))
    return out


def on_cache1795(item, at=None):
    """Every audio file of a FULL item lies on the cache pool with the size ABS knows (F671: the pool is mounted at CACHE_BOOKS_ROOT; no mount = not proven = False).
    Only the pool is asked, no hard disk wakes up. at (epoch s of the last embed): the file must also be the one that embed wrote - the chain had put another file into
    'Camelot', 'Helgoland' and 'The Plains of Passage' since, and what we know of the old file says nothing about the new one."""
    import chapter_audio as CA
    afs = ((item or {}).get('media') or {}).get('audioFiles') or []
    def ok(a):
        if (c := CA.cache_path(a['metadata']['path'])) is None: return False
        st = os.stat(c)
        return st.st_size == int(a['metadata']['size']) and (at is None or -300 <= at - st.st_mtime <= TASK_WAIT_SEC + 1800)  # = embed_time1140
    try: return bool(afs) and all(ok(a) for a in afs)
    except (OSError, KeyError, TypeError, ValueError): return False


def mover_time1795(now=None):
    """01:00 - 06:00: the mover starts at 02:00, the weekly backup stops ABS at 01:20 (Monday), and an embed takes some minutes - nothing on the pool is written then."""
    from datetime import datetime as _dt
    return 1 <= (now or _dt.now()).hour < 6  # the mover's hours, not chapter_audio.AUDIO_WINDOW (F3612)


POOL_FULL1795 = 78            # %: at 80 % the mover starts at every full hour of the day
POOL_REST1795 = 12 * 3600     # s after the pool was last seen that full: that mover may still be at work while the share is falling
LISTEN_SEC1795 = 6 * 3600     # s: progress younger than this = somebody is in the middle of the book
SESSION_DEAD1851 = 48 * 3600  # s: an open session without a sign of life for so long is a leftover (ABS closes one after 36 h): nobody listens
RE_MP4_1795 = re.compile(r'(?i)\.(?:m4b|m4a|mp4)$')


def pool_share1795():
    """(used %, free bytes) of the cache pool as df shows them (rounded up); None = not readable."""
    import chapter_audio as CA
    try: v = os.statvfs(CA.CACHE_BOOKS_ROOT); used = v.f_blocks - v.f_bfree; return -(-100 * used // (used + v.f_bavail)), v.f_bavail * v.f_frsize
    except (OSError, ZeroDivisionError): return None


def pool_busy1795(data_dir, need=0):
    """None = the pool has room and no emergency mover is to be expected; else the reason. A full pool is noted (time of cache/pool_full1795)."""
    s, note = pool_share1795(), os.path.join(data_dir, 'cache', 'pool_full1795')
    if s is None: return 'the free space of the cache pool is not readable'
    if s[0] >= POOL_FULL1795:
        try:
            os.makedirs(os.path.dirname(note), exist_ok=True)
            with open(note, 'w'): pass
        except OSError: pass
        return f'the cache pool is {s[0]} % full (the mover may start)'
    try:
        if time.time() - os.path.getmtime(note) < POOL_REST1795: return 'the cache pool was nearly full a short time ago (the mover may still run)'
    except OSError: pass
    return f'only {s[1] / 1e9:.0f} GB free on the cache pool' if s[1] < 3 * need + 10 * 10 ** 9 else None


def unwritable1795(old, item, fields):
    """Changed fields the file cannot get or that only LOST something. ABS leaves an empty field out and ffmpeg then keeps the file's OLD tag: the rescan after the embed would bring a removed series
    ('The Harlequin Tea Set': Hercule Poirot #46), genre or narrator back into ABS. mp3 / flac also keep tags ABS does not write (subtitle, series)."""
    new, afs = item_values1795(item), ((item or {}).get('media') or {}).get('audioFiles') or []
    mp4 = all(RE_MP4_1795.search(str((a.get('metadata') or {}).get('path') or '')) for a in afs)
    out = [f for f in fields if f not in ('title', 'subtitle') and old.get(f) and not new[f]]
    if not mp4: out += [f for f in fields if f == 'series' and f not in out or f == 'subtitle' and not new[f]]
    if 'series' in fields and 'series' not in out and any(' #' in x and x.rpartition(' #')[0] in new['series'] for x in old.get('series') or []): out.append('series')  # only the number went ('The Lost Stories')
    return out


def swings1795(journal, key, item, fields):
    """The changed fields whose present value was written twice or more since the book's first embed: two rules disagree - such a value never goes into the file."""
    now, n, on = item_values1795(item), {}, False
    try:
        with open(journal, encoding='utf-8', errors='replace') as f:
            for l in __import__('abs_series').steps357(f):
                if key not in l: continue
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict) or e.get('key') != key or e.get('dry_run'): continue
                fld = e.get('field')
                if fld == 'file_tags' and e.get('source') == 'embed': on = True
                elif on and fld in fields and canon1795(fld, e.get('new')) == now[fld]: n[fld] = n.get(fld, 0) + 1
    except OSError: return []
    return [f for f in fields if n.get(f, 0) > 1]


def listening1795(get, now=None):
    """Ids of the entries / books somebody is listening to: an open session (ABS closes a forgotten one after 36 h), or progress of any user younger than 6 h (ABS forgets its sessions at a restart). get(path) -> JSON.
    None = not known (then nothing is written again). ABS rewrites the file in place: a player that holds it gets broken sound."""
    try:
        d = get('/api/sessions/open'); out = set()
        for s in [*d['sessions'], *(d.get('shareSessions') or [])]:
            if 0 < float(s.get('updatedAt') or 0) / 1000 < (now or time.time()) - SESSION_DEAD1851: continue  # F1851: else a leftover would hold back this book's embed for good
            if not s.get('libraryItemId'): return None  # a shared book that is not named
            out.add(s['libraryItemId'])
        us = get('/api/users')['users']
        if not us: return None
        for u in us:
            for p in get(f"/api/users/{u['id']}")['mediaProgress']:
                if (now or time.time()) - float(p.get('lastUpdate') or 0) / 1000 < LISTEN_SEC1795: out |= {p.get('libraryItemId'), p.get('mediaItemId')}  # (ABS does not name the entry of old progress)
        return out - {None}
    except Exception: return None


def heard1795(item, ids):
    """Somebody listens to this item (ids = listening1795; None = not known = yes)."""
    return ids is None or bool({(item or {}).get('id'), ((item or {}).get('media') or {}).get('id')} & ids)


def again_why_not1795(item, e, diff, key, data_dir, now=None):
    """None = a changed book may be embedded again as far as its age, its files, the pool and the values go; else (reason, final). e = its entry of embedded_values1795, diff = changed1795."""
    a = age_sec(item, now)
    if a is None or a > AGAIN_SEC: return 'imported more than 7 days ago', True
    if e['n'] >= MAX_AGAIN: return f"embedded again {e['n']} times already", True
    at = _epoch(load(embedded_file(data_dir)).get(key))
    if at is None or not on_cache1795(item, at): return 'its files are not (all) on the cache disk as the embed left them', True
    if (u := unwritable1795(e['values'], item, diff)): return f"ABS cannot take the old {', '.join(u)} out of the file, or only its number went", True
    if key in load(os.path.join(data_dir, 'redownload.json')): return 'the import chain looks for a better file', False
    if mover_time1795(): return 'the mover may be running (01:00 - 06:00)', False
    if (w := pool_busy1795(data_dir, sum(int(x['metadata']['size']) for x in item['media']['audioFiles']))): return w, False
    if (u := swings1795(journal_file(data_dir), key, item, diff)): return f"the {', '.join(u)} was written more than once since the embed (two rules disagree)", True
    return None


def bad_embed1795(before, after):
    """What is wrong with the file after a repeat (both FULL items; 'after' as ABS measured and read the file anew); None = sound."""
    m, n = (before or {}).get('media') or {}, (after or {}).get('media') or {}
    size = lambda x: sum(int((a.get('metadata') or {}).get('size') or 0) for a in x.get('audioFiles') or [])
    try:
        if len(m.get('audioFiles') or []) != len(n.get('audioFiles') or []): return 'another number of audio files'
        if abs(float(m.get('duration') or 0) - float(n.get('duration') or 0)) > 2: return f"length {float(m.get('duration') or 0):.0f} s -> {float(n.get('duration') or 0):.0f} s"
        if size(n) < 0.9 * size(m): return f'size {size(m)} -> {size(n)} bytes'
    except (TypeError, ValueError): return 'its length is not readable'
    if (d := changed1795(item_values1795(before), after)): return f"ABS reads another {', '.join(d)} from it"
    return None


def age_sec(item, now=None):
    """Seconds since ABS added the book (addedAt, ms), None when unknown."""
    try: added = float((item or {}).get('addedAt') or 0) / 1000
    except (TypeError, ValueError): return None
    return ((now or time.time()) - added) if added > 0 else None


def item_asin(item):
    return str((((item or {}).get('media') or {}).get('metadata') or {}).get('asin') or '').strip()


# F546 (round 84): a review entry you already DECIDED stays 'open' in review_queue.json (the decision lives in review_decisions.json,
# like core.open_queue reads it) - it blocked the embed for good. Discard-like decisions keep the current ABS value: no block. An
# 'accept' blocks until its change is really in ABS (user rule: never embed a value ABS holds that is about to change).
KEEP_DECISIONS = ('reject', 'keep', 'remove')
WRITE_SOURCES = ('applied:', 'review', 'manual', 'book_page')  # journal sources of the writes your review-list decisions start
VALUE_FIELDS = ('asin', 'title', 'isbn')  # accepted kinds whose candidate is the plain ABS value (already in ABS = written)


def journal_file(data_dir): return os.path.join(data_dir, 'changes.jsonl')  # = abs_ratings.CHANGES_FILE


def queue_id(x): return f"{x.get('kind')}|{x.get('key')}|{x.get('candidate')}"  # = webui core.queue_id (review_decisions.json keys)


def _epoch(ts):
    """Seconds of an ISO time; a time without zone is local (the web UI stores datetime.now()); None when unreadable."""
    try: return datetime.fromisoformat(str(ts)).timestamp()
    except (TypeError, ValueError): return None


def written_after(journal, key, field, since):
    """True when the change journal (path of changes.jsonl) holds a real write of this book's field by a review-list / manual source at
    or after 'since' (epoch seconds)."""
    if since is None or not journal: return False
    try:
        with open(journal, encoding='utf-8', errors='replace') as f:
            for l in __import__('abs_series').steps357(f):
                if key not in l: continue
                try: e = json.loads(l)
                except ValueError: continue
                if (isinstance(e, dict) and e.get('key') == key and e.get('field') == field and not e.get('dry_run')
                        and str(e.get('source') or '').startswith(WRITE_SOURCES) and (t_ := _epoch(e.get('ts'))) is not None and t_ >= since):
                    return True
    except OSError: return False
    return False


def accepted_done(x, decision, item=None, journal=None):
    """An accepted entry's change is in ABS: ABS holds the candidate (ASIN / title / ISBN) or the journal has its write after the decision."""
    kind = x.get('kind')
    md_ = ((item or {}).get('media') or {}).get('metadata') or {}
    if kind in VALUE_FIELDS and str(x.get('candidate') or '').strip() and str(md_.get(kind) or '').strip() == str(x.get('candidate')).strip():
        return True
    return written_after(journal, x.get('key'), kind, _epoch((decision or {}).get('ts')))


def open_blocks(queue, key, decisions=None, item=None, journal=None):
    """Kinds of OPEN review entries of this book that block the embed (metadata / chapters / file may still change). decisions =
    review_decisions.json: a discarded entry no longer blocks, an accepted one until its change is written (F546)."""
    out = set()
    for x in (queue if isinstance(queue, list) else []):
        if not (isinstance(x, dict) and x.get('key') == key and x.get('kind') not in NON_BLOCK_KINDS and (x.get('status', 'open') == 'open' or x.get('status') == 'noted' and x.get('kind') == 'asin')): continue  # F1114: a known wrong ASIN is never written into the file
        d_ = (decisions or {}).get(queue_id(x)) if isinstance(decisions, dict) else None
        act_ = d_.get('action') if isinstance(d_, dict) else None
        if act_ in KEEP_DECISIONS: continue
        if act_ == 'accept':
            if accepted_done(x, d_, item, journal): continue
            out.add(f"{x.get('kind')}: accepted, not written yet"); continue
        out.add(str(x.get('kind')))
    return sorted(out)


# F549 (review round 86): the series task's review list (merge_review.json) holds per-book entries ('other': maybe the wrong series on
# the book, 'outliers': an odd genre / tag, 'languages') and uncertain series merges / author spelling variants - your decision there may
# still change the book's series, genres, tags, language or authors. Such an entry blocks the embed until you decided it
# (merge_decisions.json; the same actions that take it off the list: abs_series.run / webui core.set_decision).
MERGE_DONE = ('keep', 'undone', 'merge', 'removed')


def merge_review_file(data_dir): return os.path.join(data_dir, 'merge_review.json')        # = abs_series ctx['review_file']
def merge_decisions_file(data_dir): return os.path.join(data_dir, 'merge_decisions.json')  # = abs_series ctx['decisions_file']


def _named(name, names, joined, numbered):
    """The book carries this series / author name: in the expanded item's list, or in the listing's joined string ('A #1, B' /
    'Author, Other') - a whole entry, never a part of a longer name (F235)."""
    n = str(name or '').strip()
    if not n: return False
    if any(str(x or '').strip().casefold() == n.casefold() for x in names): return True
    tail = r'(?:\s+#[^,]*)?' if numbered else ''
    return bool(joined) and re.search(r'(?:^|,\s*)' + re.escape(n) + tail + r'\s*(?:,|$)', str(joined), re.I) is not None


def merge_blocks(review, key, item=None, decisions=None):
    """Kinds of UNDECIDED merge_review.json entries that concern this book: its own entries (by key), an uncertain series merge of a
    series it carries (same library), an author spelling variant of one of its authors (both names: 'merge as ...' may go either way)."""
    if not isinstance(review, dict): return []
    dec = decisions if isinstance(decisions, dict) else {}
    md = ((item or {}).get('media') or {}).get('metadata') or {}
    ser = [s.get('name') for s in (md.get('series') or []) if isinstance(s, dict)]
    auth = [a.get('name') if isinstance(a, dict) else a for a in (md.get('authors') or [])]
    out = set()
    for sec, entries in review.items():
        for x in (entries if isinstance(entries, list) else []):
            if not isinstance(x, dict): continue
            d_ = dec.get(x.get('id'))
            if isinstance(d_, dict) and d_.get('action') in MERGE_DONE: continue
            kind = str(x.get('kind') or sec)
            # F551 (round 87): a genre / tag outlier or a language question is cosmetic and often undecided for weeks - it no longer
            # costs the embed. Known gap (round 88): a later 'remove' leaves the genre in the file until the planned re-embed of changed
            # genres (user decision 2026-12-06, not built yet); series / author questions still block
            if sec in ('outliers', 'languages') or kind in ('outlier', 'language'): continue
            if x.get('key') == key: out.add(kind)
            elif kind == 'series' and x.get('lib') and str(key).startswith(f"{x.get('lib')}_") \
                    and any(_named(n, ser, md.get('seriesName'), True) for n in (x.get('series'), x.get('other'))):
                out.add('series merge')
            elif kind == 'author' and any(_named(n, auth, md.get('authorName'), False) for n in (x.get('series'), x.get('other'))):
                out.add('author spelling')
    return sorted(out)


def lock_state(path=None, now=None):
    """'absent' / 'present' (m4b catch-up runs) / 'invisible' (its folder is not mounted here - the check is skipped)."""
    path = path or LOCK_FILE
    if not os.path.isdir(os.path.dirname(path)): return 'invisible'
    try: mt = os.path.getmtime(path)
    except OSError: return 'absent'
    return 'present' if (now or time.time()) - mt < LOCK_STALE_SEC else 'absent'


def busy_tasks(tasks):
    """Unfinished ABS tasks. tasks = the /api/tasks answer ({'tasks': [...], 'queuedTaskData': {...}}) or its task list; queued embeds
    (ABS runs a few at once and queues the rest) count as busy too."""
    if isinstance(tasks, dict):
        queued = [q for v in (tasks.get('queuedTaskData') or {}).values() for q in (v if isinstance(v, list) else [v] if v else [])]
        return [t for t in (tasks.get('tasks') or []) if isinstance(t, dict) and not t.get('isFinished')] + queued
    return [t for t in (tasks or []) if isinstance(t, dict) and not t.get('isFinished')]


def why_not(key, item, embedded, tries, queue, now=None, decisions=None, journal=None, merge_review=None, merge_decisions=None, again=False, waits=None, data_dir=None):
    """None = this book may be embedded now (static checks); else (reason, final): final = never again (too old, done, given up);
    not final = wait and try at a later poll (no ASIN yet - the chain writes it 1-3 min after the import -, open review entry).
    again (F1795): an embedded book whose values changed - the same conditions, its age and place are again_why_not1795's.
    waits (F1851): load_waits1851: a book in it was listened to when it was ready within the 24 h - it is embedded whenever that ends."""
    if key in (embedded or {}) and not again: return 'already embedded', True
    if int(((tries or {}).get(key) or {}).get('n') or 0) >= MAX_TRIES: return f'given up after {MAX_TRIES} failed tries', True
    a = age_sec(item, now)
    if a is None: return 'time the book was added is unknown', True
    if a > MAX_AGE_SEC and not again and key in (waits or {}):
        if (w := late_why_not1851(data_dir)): return w
    elif a > MAX_AGE_SEC and not again: return f'added {a / 3600:.0f} h ago (more than 24 h: the files may be on the array already)', True
    if not item_asin(item): return 'no ASIN in ABS yet', False
    if (b := open_blocks(queue, key, decisions, item, journal)): return f"open review entry ({', '.join(b)})", False
    if (b := merge_blocks(merge_review, key, item, merge_decisions)): return f"open series-task review entry ({', '.join(b)})", False  # F549
    return None


def note_failure(data_dir, key, error):
    p = tries_file(data_dir); t = load(p)
    n = int((t.get(key) or {}).get('n') or 0) + 1
    t[key] = {'n': n, 'error': str(error)[:300], 'ts': datetime.now(timezone.utc).isoformat(timespec='seconds')}
    save(p, t)
    return n


def mark_embedded(data_dir, key, item=None, n=0):
    """item (F1795): the full item as it was embedded, n = the how manieth repeat; its values are kept for AGAIN_SEC."""
    p = embedded_file(data_dir); e = load(p)
    e[key] = at = datetime.now(timezone.utc).isoformat(timespec='seconds')
    save(p, e)
    if key in (w := load_waits1851(data_dir)): del w[key]; _save_waits1851(data_dir, w)  # F1851
    if item is None: return
    p = values_file(data_dir); old = time.time() - AGAIN_SEC - 24 * 3600
    v = {k: x for k, x in load(p).items() if isinstance(x, dict) and (_epoch(x.get('at')) or 0) > old}
    v[key] = {'at': at, 'n': n, 'values': item_values1795(item)}
    save(p, v)


def get_tasks(session, abs_url, timeout=15):
    """The /api/tasks answer (dict with 'tasks' and 'queuedTaskData'); raises when ABS does not answer."""
    d = session.get(f"{abs_url}/api/tasks", timeout=timeout).json()
    if not isinstance(d, dict): raise ValueError('no task list')
    return d


def embed_book(session, abs_url, iid, sleep=None, monotonic=None, wait_sec=None):
    """ABS writes the book's metadata (and chapters) into its audio files, keeping a backup; waits for ABS's task; rescans the book.
    Returns (embedded, message): (False, error) = not embedded (a failure, tried again); (True, None) = done; (True, warning) = ABS took
    the embed but the wait timed out or the rescan failed - counts as embedded (review 2026-12-06: a second embed would replace ABS's
    backup=1 copy of the ORIGINAL file with the already embedded one). Nothing is rescanned after a failed / unfinished embed."""
    sleep, monotonic = sleep or (lambda s_: time.sleep(s_)), monotonic or time.monotonic
    wait_sec = TASK_WAIT_SEC if wait_sec is None else wait_sec
    def _stamps():  # F528 (round 66): ABS drops a failed task from /api/tasks at once - only the files tell whether it wrote
        try:
            af = ((session.get(f"{abs_url}/api/items/{iid}", timeout=30).json().get('media') or {}).get('audioFiles') or [])
            return tuple(sorted((str((f.get('metadata') or {}).get('path') or f.get('ino')), (f.get('metadata') or {}).get('mtimeMs'),
                                 (f.get('metadata') or {}).get('size')) for f in af)) or None
        except Exception: return None
    def _disk():  # F808 (user 2026-12-22, slow runs: every embed took exactly 61 s): ABS drops a finished task from its list - one that ended
        # between two looks was never seen and the full first minute was waited. A changed file on the disk is the same proof.
        out_ = {}
        try:
            for f in ((session.get(f"{abs_url}/api/items/{iid}", timeout=30).json().get('media') or {}).get('audioFiles') or []):
                p_ = str((f.get('metadata') or {}).get('path') or ''); s_ = os.stat(p_); out_[p_] = (s_.st_mtime_ns, s_.st_size, s_.st_ino)
        except Exception: return None
        return out_ or None
    def _changed(old):
        # ABS writes '<name>.tmp<ext>' beside the file, copies it INTO the file and removes it only then: while one is there the copy runs or broke off
        try: return not _tmp(old) and all((lambda s_: (s_.st_mtime_ns, s_.st_size, s_.st_ino))(os.stat(p_)) != v_ for p_, v_ in old.items())
        except OSError: return False
    _tmp = lambda ps_: [p_ for p_ in ps_ or () if os.path.exists('.tmp'.join(os.path.splitext(p_)))]
    disk_ = _disk()
    if _tmp(disk_):  # F1795 review: a broken-off copy (ABS restarted, disk full) leaves the audio file cut off and the temp file whole - a second embed would write over the only whole copy
        return False, f"a temp file of an earlier embed lies beside the audio file ({os.path.basename(_tmp(disk_)[0])}): it may be the only whole copy, do not delete it"
    before_ = _stamps()
    r = session.post(f"{abs_url}/api/tools/item/{iid}/embed-metadata", params={'forceEmbedChapters': '1', 'backup': '0'}, timeout=60)  # F634: no backup copy (main cache)
    if r.status_code != 200: return False, f"embed request refused (HTTP {r.status_code}: {str(getattr(r, 'text', ''))[:120]})"
    t0, mine = monotonic(), None
    while True:
        sleep(min(TASK_POLL_SEC, 2) if monotonic() - t0 < 60 else TASK_POLL_SEC)
        try: tasks = get_tasks(session, abs_url)
        except Exception as e: tasks = None; err = f"{type(e).__name__}: {e}"
        if tasks is not None:
            for t in tasks.get('tasks') or []:
                if isinstance(t, dict) and 'embed' in str(t.get('action') or '') and ((t.get('data') or {}).get('libraryItemId') == iid): mine = t
            # done: nothing unfinished / queued - and our task was seen (a task not listed yet within the first minute is still starting)
            if not busy_tasks(tasks) and (mine is not None or disk_ and _changed(disk_) or monotonic() - t0 >= 60): break
        if monotonic() - t0 > wait_sec:
            return True, (f"ABS task not finished after {wait_sec // 60} min" if tasks is not None else f"ABS tasks not readable ({err})") \
                + " - counted as embedded (no second embed), not rescanned"
    if mine and (mine.get('isFailed') or mine.get('error')):
        return False, f"ABS embed task failed: {str(mine.get('error') or mine.get('description') or '')[:200]}"
    if _tmp(disk_):  # the task is gone but its temp file is not: the embed failed or ABS was restarted in the middle of the copy - never rescanned as done
        return False, f"ABS's embed did not finish (its temp file is still there: {os.path.basename(_tmp(disk_)[0])})"
    try: r = session.post(f"{abs_url}/api/items/{iid}/scan", timeout=300)
    except Exception as e: return True, f"embedded, but the rescan failed ({type(e).__name__}: {e})"[:300]
    if r.status_code != 200: return True, f"embedded, but the rescan was refused (HTTP {r.status_code})"
    if before_ is not None and _stamps() == before_:
        return False, "ABS's embed task failed or wrote nothing (the audio files are unchanged after the rescan)"
    return True, None


def file_print(item):
    """The print of a book's audio (chapter_audio.file_print / webui.core.file_print = this one): 'size|length', from a full item 'size|length|file time'; None before
    a scan. F1140: the file time (ABS: metadata.mtimeMs, seconds; several files: a checksum of all) changes when the chain puts a file's parts in another order at the
    same size and length ('Wolves of the Calla', 2026-12-23), not when the mover carries it to the array. A LISTING names no files: compare with same_print()."""
    m = (item or {}).get('media') or {}
    try: size, dur = int(m.get('size') or 0), float(m.get('duration') or 0)
    except (TypeError, ValueError): return None
    if not size or not dur: return None
    try: ts = sorted(int(float(a['metadata']['mtimeMs']) // 1000) for a in m.get('audioFiles') or [])
    except (TypeError, ValueError, KeyError): ts = []
    return f"{size}|{round(dur)}" + ('' if not ts or not ts[0] else f"|{ts[0]}" if len(ts) == 1 else f"|x{zlib.crc32(repr(ts).encode()):08x}")


def same_print(a, b):
    """F1140: the same audio as far as both prints tell; one without the file time (a listing, a print from before F1140) says nothing about it."""
    p, q = str(a or '').split('|'), str(b or '').split('|')
    return len(p) > 1 and p[:2] == q[:2] and (len(p) < 3 or len(q) < 3 or p[2] == q[2])


def same_audio(old, item):
    """F1140 review: the stored print and a FULL item are the same audio. ABS adds the size of an e-book beside the audio ('Das Parfum': 15 books got theirs on 2026-12-22 /
    23 and went into a chapter check after every start of the web UI and in every night): the same length and the same file time, or a print from before F1140 that
    is exactly the audio files' size."""
    new = file_print(item)
    if same_print(old, new): return True
    p, q = str(old or '').split('|'), str(new or '').split('|')
    if len(p) < 2 or len(q) < 2 or p[1] != q[1]: return False
    if len(p) > 2 and len(q) > 2: return p[2] == q[2]
    try: return p[0] == str(sum(int(a['metadata']['size']) for a in item['media'].get('audioFiles') or []))
    except (TypeError, ValueError, KeyError): return False


CHAPTER_LOCKS = {'lock_chapters', 'lock_metadata', 'lock_all'}  # abs_series.expand_locks for the chapters (this file imports nothing of abs_ratings)
def chapters_locked(item): return bool(CHAPTER_LOCKS & {str(t).strip() for t in ((item or {}).get('media') or {}).get('tags') or []})


def past_end(item):
    """F1140: the book's chapters run past the end of its file (30 s, as chapters_poor): they belong to another file. False also when ABS gives no chapters (a listing)
    or lists a file twice (its length is not the file's)."""
    m = (item or {}).get('media') or {}
    try: return bool(float(m.get('duration') or 0)) and max((float(c.get('end') or 0) for c in m.get('chapters') or []), default=0) > float(m['duration']) + 30
    except (TypeError, ValueError, AttributeError): return False


def chapter_files_path(data_dir): return os.path.join(data_dir, 'cache', 'chapter_files.json')  # = chapter_check.FILES_FILE


def same_length_print(old, new):
    """F633: two file prints ('size|length') with the same rounded length and another size - the same recording, only re-tagged."""
    p0, p1 = str(old or '').split('|'), str(new or '').split('|')
    return len(p0) > 1 and len(p1) > 1 and bool(p0[1]) and p0[1] == p1[1] and p0[0] != p1[0]


def embed_time1140(new, ts):
    """F1140: the file was written by the embed noted at ts (ABS writes it at most TASK_WAIT_SEC before; one file only: several have no single time)."""
    try: return -300 <= datetime.fromisoformat(str(ts)).timestamp() - int(str(new).split('|')[2]) <= TASK_WAIT_SEC + 1800
    except (ValueError, IndexError): return False


def after_embed1140(old, new, ts):
    """Both prints carry a file time and the new file was written after the embed noted at ts: that was somebody else (a listing or several files: not known)."""
    try: return len(str(old).split('|')) > 2 and int(str(new).split('|')[2]) > datetime.fromisoformat(str(ts)).timestamp() + 300
    except (ValueError, IndexError): return False


def embed_only_change(key, old, new, embedded):
    """F633 (2026-12-08: quick mode took 165 embedded books for replaced files and moved their chapters on the SAME recording by seconds
    up to 25 min): ABS's embed rewrites the tags - the file SIZE changes, its length does not. A print change of a book abs_ratings
    embedded (embedded.json) with the same rounded length is that embed, no file the chain replaced (a chain swap changes the length).
    (embedded.json holds only the embed time, chapter_files.json no time - so the rule is: embedded + same length.)
    F1140: the same size AND length but another file time is a swap (the parts in another order) unless the file was written at the time of the embed.
    Review: another size at the same length is no embed either when the file was written after the last one (4,713 of 4,952 books are embedded: a new order that
    changes the size by some bytes was taken for it)."""
    if not old or not new or key not in (embedded or {}) or same_print(old, new): return False
    return same_length_print(old, new) and not after_embed1140(old, new, embedded[key]) or str(old).split('|')[:2] == str(new).split('|')[:2] and embed_time1140(new, embedded[key])


def refresh_chapter_fingerprints(session, abs_url, data_dir, keys, dry=False, log=print):
    """Fingerprints in cache/chapter_files.json for the given books (lib_item keys) from ABS's current item - as the quick-mode embed
    does after its rescan, so the next chapter check / quick mode does not take embedded files for files the chain replaced. For an embed
    done outside quick mode (one-off). Every given key is set (whatever print it had): only pass books whose files were embedded and NOT
    swapped since. Run it while no script runs (chapter_check writes the same file). Returns {'changed', 'same', 'failed'}."""
    path = chapter_files_path(data_dir)
    prints = load(path)
    out = {'changed': 0, 'same': 0, 'failed': 0}
    for key in dict.fromkeys(k.strip() for k in keys if k and k.strip()):
        iid = key.partition('_')[2]
        try: fp = file_print(session.get(f"{abs_url}/api/items/{iid}", params={'expanded': 1}, timeout=30).json())
        except Exception as e: fp = None; log(f"  {key}: not readable ({type(e).__name__})")
        if not fp: out['failed'] += 1; continue
        if prints.get(key) == fp: out['same'] += 1; continue
        log(f"  {key}: {prints.get(key)} -> {fp}"); prints[key] = fp; out['changed'] += 1
    if out['changed'] and not dry: save(path, prints)
    log(f"chapter_files.json: {out['changed']} changed, {out['same']} already current, {out['failed']} not readable{' (DRY: nothing saved)' if dry else ''}")
    return out


if __name__ == '__main__':
    # docker exec absRatings python /app/embed_new.py --refresh-prints [--dry] (--keys-file /config/keys.txt | KEY ...)
    import argparse, requests
    ap = argparse.ArgumentParser(description='Refresh chapter_files.json fingerprints of embedded books')
    ap.add_argument('--refresh-prints', action='store_true', required=True)
    ap.add_argument('--dry', action='store_true', help='only show the changes')
    ap.add_argument('--keys-file', help='one lib_item key per line')
    ap.add_argument('keys', nargs='*')
    a = ap.parse_args()
    cfg_ = os.getenv('CONFIG_DIR') or os.getenv('DATA_DIR') or '/config'
    st_ = load(os.path.join(cfg_, 'settings.json'))
    url_, tok_ = (os.getenv('ABS_URL') or st_.get('ABS_URL') or '').rstrip('/'), os.getenv('API_TOKEN') or st_.get('API_TOKEN') or ''
    if not url_ or not tok_: sys.exit('ABS_URL / API_TOKEN missing (settings.json in CONFIG_DIR or environment)')
    keys_ = list(a.keys) + (open(a.keys_file, encoding='utf-8').read().split() if a.keys_file else [])
    if not keys_: sys.exit('no keys given')
    ses_ = requests.Session(); ses_.headers.update({'Authorization': f'Bearer {tok_}'})
    r_ = refresh_chapter_fingerprints(ses_, url_, cfg_, keys_, dry=a.dry)
    sys.exit(1 if r_['failed'] else 0)
