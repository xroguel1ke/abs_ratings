"""Embed the checked metadata into the audio files of NEW books (user decision 2026-12-06, web UI switch EMBED_NEW_BOOKS).

Why: ABS reads the audio tags at every library scan; a value abs_ratings corrected (or cleared) comes back from a wrong tag
(file_tag_subtitle: 41 subtitles ping-ponged). New books are still on the cache disk until the mover runs at night, so their files are
rewritten right after abs_ratings checked them - only books added to ABS < 24 h ago (never array files).

ABS does the writing itself (POST /api/tools/item/<id>/embed-metadata?forceEmbedChapters=1&backup=0 - F634, user 2026-12-09: no backup
copy on the main cache disk; ABS writes a temp file next to the original and swaps it in), then the book is rescanned. Dependency-free (no abs_ratings import): abs_ratings.py runs it at the end
of a quick-mode run, the web UI (webui/core.py quick_poll) uses the same checks to start a retry run for a book that had to wait.
"""
import json, os, re, sys, time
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
            for l in f:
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
        if not (isinstance(x, dict) and x.get('key') == key and x.get('kind') not in NON_BLOCK_KINDS and x.get('status', 'open') == 'open'): continue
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


def why_not(key, item, embedded, tries, queue, now=None, decisions=None, journal=None, merge_review=None, merge_decisions=None):
    """None = this book may be embedded now (static checks); else (reason, final): final = never again (too old, done, given up);
    not final = wait and try at a later poll (no ASIN yet - the chain writes it 1-3 min after the import -, open review entry)."""
    if key in (embedded or {}): return 'already embedded', True
    if int(((tries or {}).get(key) or {}).get('n') or 0) >= MAX_TRIES: return f'given up after {MAX_TRIES} failed tries', True
    a = age_sec(item, now)
    if a is None: return 'time the book was added is unknown', True
    if a > MAX_AGE_SEC: return f'added {a / 3600:.0f} h ago (more than 24 h: the files may be on the array already)', True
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


def mark_embedded(data_dir, key):
    p = embedded_file(data_dir); e = load(p)
    e[key] = datetime.now(timezone.utc).isoformat(timespec='seconds')
    save(p, e)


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
    before_ = _stamps()
    r = session.post(f"{abs_url}/api/tools/item/{iid}/embed-metadata", params={'forceEmbedChapters': '1', 'backup': '0'}, timeout=60)  # F634: no backup copy (main cache)
    if r.status_code != 200: return False, f"embed request refused (HTTP {r.status_code}: {str(getattr(r, 'text', ''))[:120]})"
    t0, mine = monotonic(), None
    while True:
        sleep(TASK_POLL_SEC)
        try: tasks = get_tasks(session, abs_url)
        except Exception as e: tasks = None; err = f"{type(e).__name__}: {e}"
        if tasks is not None:
            for t in tasks.get('tasks') or []:
                if isinstance(t, dict) and 'embed' in str(t.get('action') or '') and ((t.get('data') or {}).get('libraryItemId') == iid): mine = t
            # done: nothing unfinished / queued - and our task was seen (a task not listed yet within the first minute is still starting)
            if not busy_tasks(tasks) and (mine is not None or monotonic() - t0 >= 60): break
        if monotonic() - t0 > wait_sec:
            return True, (f"ABS task not finished after {wait_sec // 60} min" if tasks is not None else f"ABS tasks not readable ({err})") \
                + " - counted as embedded (no second embed), not rescanned"
    if mine and (mine.get('isFailed') or mine.get('error')):
        return False, f"ABS embed task failed: {str(mine.get('error') or mine.get('description') or '')[:200]}"
    try: r = session.post(f"{abs_url}/api/items/{iid}/scan", timeout=300)
    except Exception as e: return True, f"embedded, but the rescan failed ({type(e).__name__}: {e})"[:300]
    if r.status_code != 200: return True, f"embedded, but the rescan was refused (HTTP {r.status_code})"
    if before_ is not None and _stamps() == before_:
        return False, "ABS's embed task failed or wrote nothing (the audio files are unchanged after the rescan)"
    return True, None


def file_print(item):
    """= chapter_audio.file_print / webui.core.file_print (tests keep them equal): size|length of the book's audio, None before a scan."""
    m = (item or {}).get('media') or {}
    try: size, dur = int(m.get('size') or 0), float(m.get('duration') or 0)
    except (TypeError, ValueError): return None
    return f"{size}|{round(dur)}" if size and dur else None


def chapter_files_path(data_dir): return os.path.join(data_dir, 'cache', 'chapter_files.json')  # = chapter_check.FILES_FILE


def same_length_print(old, new):
    """F633: two file prints ('size|length') with the same rounded length and another size - the same recording, only re-tagged."""
    p0, p1 = str(old or '').split('|'), str(new or '').split('|')
    return len(p0) == 2 and len(p1) == 2 and bool(p0[1]) and p0[1] == p1[1] and p0[0] != p1[0]


def embed_only_change(key, old, new, embedded):
    """F633 (2026-12-08: quick mode took 165 embedded books for replaced files and moved their chapters on the SAME recording by seconds
    up to 25 min): ABS's embed rewrites the tags - the file SIZE changes, its length does not. A print change of a book abs_ratings
    embedded (embedded.json) with the same rounded length is that embed, no file the chain replaced (a chain swap changes the length).
    (embedded.json holds only the embed time, chapter_files.json no time - so the rule is: embedded + same length.)"""
    return bool(old and new and old != new and key in (embedded or {}) and same_length_print(old, new))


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
