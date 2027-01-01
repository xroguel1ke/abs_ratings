"""F3603 (owner 2027-01-01): a quick run takes the books that arrive while it works. After the book step, before the first step over the library, it looks for audiobooks nobody has checked yet, works through them like the first ones and
looks again, until nothing new is there or QUICK_COLLECT_MINUTES (15; 0 = off) have passed since the run began with its books. Then the steps over the library run once, for all of them.

`unchecked` is the one rule for 'new', here and in the web UI (webui/core.py quick_poll). The taken books are appended to ONLY_ITEMS itself: every later step reads that list. A book Audiobookshelf has listed less than a minute ago is waited for. A book is in the history as soon as its book step is over: after a
run that was stopped, the web UI starts exactly the books that are not. NOTE tells the web UI which books the running run has taken."""
import json, logging, os, time

NOTE = 'run_books.json'
YOUNG = 60  # seconds since Audiobookshelf has listed a book
LISTING = ('NARR_SPELL', 'ASIN_OWNERS', 'KEY_ASIN', 'KEY_LANG', 'AUTHOR_LANG', 'NARR_LANG801', 'WROTE1471', 'READ1471', 'KEY_DUR', 'LISTING690', 'TITLE_OWNERS', 'ISBN_OWNERS', 'AUTHOR_FORMS1420', 'SOLO_AUTHORS', 'FOLDER_SERIES',
           'SERIES_BOOKS', 'SERIES_FACTS', 'SERIES_AUTHORS', 'SERIES_AUTHOR_N', 'SEQ_TITLES', 'SEQ_WORKS')  # what note_listing_item counts: read a second time it would count every book twice


def minutes():
    try: return max(0.0, float(os.getenv('QUICK_COLLECT_MINUTES') or 15))
    except ValueError: return 15.0


def unchecked(key, item, history, failed):
    """Never checked, and not locked (a lock is not recorded: it would be new for ever, F219)."""
    return key not in history and key not in failed and 'lock_all' not in ((item.get('media') or {}).get('tags') or [])


def fresh(A):
    """Before the listing is read once more: as at the start of a run. The books of the waves before are finished now (first_run: witnesses for their series), and what was built from the listing or the cache once per run is built anew."""
    import ebook_meta, first_proofs, first_run
    with A.IO_LOCK:
        for n in LISTING: getattr(A, n).clear()
        ebook_meta._AUD1450.clear(); first_proofs._BRANDS2110.clear(); A._EY840.clear(); first_run.start(A, first_run._HIST)


def arrived(A, history, failed):
    """-> ([keys], {library: its listing}, seconds) of the audiobooks that are new now and not in this run. A book younger than YOUNG seconds may still be on its way into its folder: it is left out, seconds = until the first of them is old enough"""
    A.lists_forget951(); have, keys, lists, wait, now = set(A.ONLY_ITEMS), [], {}, [], time.time()
    for lib in A.LIBRARY_IDS:
        lists[lib] = A.abs_session.get(f"{A.ABS_URL}/api/libraries/{lib}/items", timeout=60).json()['results']
        for it in lists[lib]:
            if (k := f"{lib}_{it['id']}") in have or not unchecked(k, it, history, failed): continue
            if 0 <= (age := now - float(it.get('addedAt') or 0) / 1000) < YOUNG: wait.append(YOUNG - age)
            else: keys.append(k)
    room = max(0, A.MAX_BATCH_SIZE - len(have))
    return keys[:room], lists, min(wait) if wait and room else 0


def _note(A, keys):
    p = os.path.join(A.SCRIPT_DIR, 'cache', NOTE)
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p + '.tmp', 'w', encoding='utf-8') as f: json.dump({'run': A.RUN_ID, 'keys': keys}, f)
        os.replace(p + '.tmp', p)
    except OSError as e: logging.debug(f"Taken books not noted ({e})")


def collect(A, history, failed, recheck, since):
    """since: time.monotonic() when the first books began. -> how many books were added"""
    off = lambda n: os.getenv(n, 'false').lower() == 'true'
    # a cover retry takes no new books (webui/core.py; F3612: every quick run has the audio rule now, so it is no sign of one any more)
    if not (A.QUICK_RUN and A.ONLY_ITEMS and A.FOLLOW_UP_TASKS) or A.DRY_RUN or A.SERIES_ONLY or not minutes() or off('QUICK_COVERS'): return 0
    added = []
    while not (A.stats['aborted_ratelimit'] or A.LISTING_FAILED or A.net_guard.GAVE_UP or A.net_guard.any_down() or 'audible' in A.SOURCE_DOWN):
        if (t := time.monotonic() - since) >= minutes() * 60:
            logging.info(f"➕ No further look for new books after {t / 60:.0f} min: now the steps over the library, the next run takes what comes"); break
        try: keys, lists, wait = arrived(A, history, failed)
        except Exception as e: logging.warning(f"➕ New books not looked for ({type(e).__name__}: {e}) - the next run takes them"); break
        if not keys and wait: time.sleep(max(1, min(wait + 0.5, minutes() * 60 - t))); continue
        if not keys: break
        A.save_books3603()
        logging.info(f"➕ {len(keys)} new book(s) came meanwhile, this run takes them, too")
        added += keys; A.ONLY_ITEMS.extend(keys); _note(A, added); A.left3608(keys); A.run_libraries(history, failed, recheck, keys, lists)
        if A.LISTING_FAILED: added = added[:-len(keys)]; A.ONLY_ITEMS[:] = [k for k in A.ONLY_ITEMS if k not in set(keys)]; _note(A, added)  # not worked on: no later step may take them for books of this run
    return len(added)


def taken(config_dir, run):
    """Web UI: the record of the running quick run with the books it has taken meanwhile."""
    if not run or run.get('trigger') != 'quick' or run.get('kind') != 'full': return run
    try:
        with open(os.path.join(config_dir, 'cache', NOTE), encoding='utf-8') as f: d = json.load(f)
    except (OSError, ValueError): return run
    if not isinstance(d, dict) or d.get('run') != run.get('id') or not (new := [k for k in d.get('keys') or [] if k not in run.get('taken', ())]): return run
    n = run.get('n_items') or 0; run['taken'] = [*run.get('taken', ()), *new]; run['items'] = [*(run.get('items') or []), *new][:50]; run['n_items'] = n + len(new)
    if str(run.get('label')) == f'Quick mode: {n} new book(s)': run['label'] = f"Quick mode: {run['n_items']} new book(s)"
    return run
