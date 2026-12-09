#!/usr/bin/env python3
"""F637 one-time library pass: the rating block's icons in the form of the RATING_LINKS setting (user 2026-12-09).

Changes ONLY the link form of the icons (🏆 🎙️ 📖) inside our rating block - no request to Audible / Goodreads / Hardcover, no label,
symbol or text change. The URLs come from the caches (source_state.json 'aud', goodreads_cache.json, hardcover_cache.json) through the
SAME helpers as the normal run (abs_ratings.relink_description -> cached_rating_urls / relink_line), so the result is what a later run
writes for that block. RATING_LINKS on: lines without a link get one when the page is known (a link already there stays); off: every
link goes. lock_description / lock_all books are left alone.

Settings come from the web UI's settings.json (CONFIG_DIR, default /config) the way a normal run gets them (webui.core.script_env).
Writes go through abs_ratings.abs_update (journal changes.jsonl, source 'block_links', own run id 'block_links-<time>' -> undo with
'python abs_undo.py --run <id> --apply'); afterwards the fingerprints of the written books are refreshed (no 'manual update' storm).
Run it only while no scan runs (web UI: nothing running; it waits for ABS library scans itself).

  docker exec abs_ratings python tools/block_links.py --dry      # count + 3 sample diffs, writes nothing
  docker exec abs_ratings python tools/block_links.py --apply    # writes, journaled
"""
import argparse, difflib, logging, os, re, sys
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def load_env(apply):
    """settings.json -> environment, like a web UI run (script_env); DRY_RUN follows --dry / --apply only."""
    os.environ.setdefault('CONFIG_DIR', '/config')
    from webui import core
    env = core.script_env(core.load_settings())
    env['DRY_RUN'] = 'false' if apply else 'true'
    env['RUN_ID'] = env.get('BLOCK_LINKS_RUN_ID') or f"block_links-{datetime.now():%Y%m%d-%H%M%S}"
    os.environ.update({k: v for k, v in env.items() if isinstance(v, str)})


def block_diff(old, new, A):
    """The rating block before / after, one line per <br> (only the changed lines)."""
    ob = (A.RE_RATING_BLOCK.search(old) or [''])[0]; nb = (A.RE_RATING_BLOCK.search(new) or [''])[0]
    sp = lambda t: [x.strip() for x in re.split(r'<br\s*/?>', t) if x.strip()]
    return '\n'.join(l for l in difflib.unified_diff(sp(ob), sp(nb), lineterm='', n=0) if not l.startswith(('---', '+++', '@@')))


def plan(A, items):
    """[(iid, key, meta, new description)] for every unlocked book whose block changes."""
    from abs_series import expand_locks
    out, n_locked = [], 0
    for lib, it in items:
        meta = (it.get('media') or {}).get('metadata') or {}
        cur = meta.get('description') or ''
        key = f"{lib}_{it['id']}"
        new = A.relink_description(cur, key, meta.get('asin'))
        if new is None: continue
        if {'lock_description', 'lock_all'} & set(expand_locks(A.item_tags(it))): n_locked += 1; continue
        out.append((it['id'], key, meta, new))
    return out, n_locked


def main(argv=None):
    ap = argparse.ArgumentParser(description='F637: rating block icon links from cached data (one-time pass)')
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument('--dry', action='store_true', help='count + 3 sample diffs, nothing is written')
    g.add_argument('--apply', action='store_true', help='write the changed blocks (journaled, undo per run id)')
    ap.add_argument('--samples', type=int, default=3)
    a = ap.parse_args(argv)
    load_env(a.apply)
    logging.basicConfig(level=logging.INFO, format='%(message)s')
    import abs_ratings as A
    if not A.ABS_URL or not A.API_TOKEN or not A.LIBRARY_IDS: sys.exit('ABS_URL, API_TOKEN or LIBRARY_IDS missing in settings.json')
    for d_, f_ in ((A.GR_CACHE, A.GR_CACHE_FILE), (A.HC_CACHE, A.HC_CACHE_FILE), (A.SOURCE_STATE, A.SOURCE_STATE_FILE), (A.RESULTS, A.RESULTS_FILE)):
        d_.update(A.rw_json(f_) or {})
    items = []
    for lib in A.LIBRARY_IDS:
        r = A.abs_session.get(f"{A.ABS_URL}/api/libraries/{lib}/items", timeout=120)
        if r.status_code != 200: sys.exit(f"library {lib}: HTTP {r.status_code} - nothing done")
        items += [(lib, it) for it in r.json().get('results') or []]
    todo, n_locked = plan(A, items)
    print(f"RATING_LINKS={'on' if A.RATING_LINKS else 'off'}: {len(todo)} of {len(items)} book(s) get another link form; {n_locked} locked book(s) kept")
    for iid, key, meta, new in todo[:max(0, a.samples)]:
        print(f"\n--- {meta.get('title')} ({key})\n{block_diff(meta.get('description') or '', new, A)}")
    if not a.apply or not todo: return 0
    from webui import core
    if busy := core.other_script_pids(): sys.exit(f"a scan / apply / undo is running (pid {busy}) - nothing written, try again when it is done")
    A.wait_for_abs_scan('the block link pass')
    ok = n_same = 0
    for iid, key, meta, _ in todo:
        try:
            # the book as it is NOW (the Goodreads background mode may have renewed its block since the listing)
            it = A.abs_session.get(f"{A.ABS_URL}/api/items/{iid}", params={'expanded': 1}, timeout=30).json()
            meta = (it.get('media') or {}).get('metadata') or {}
            new = A.relink_description(meta.get('description') or '', key, meta.get('asin'))
            if new is None: n_same += 1; continue
            ok += bool(A.abs_update(iid, key, meta.get('title'), {'description': new}, meta, 'block_links'))
        except (A.requests.exceptions.RequestException, ValueError) as e: logging.warning(f"  {meta.get('title')}: not written ({type(e).__name__})")
    A.refresh_own_fingerprints()
    print(f"written: {ok} of {len(todo) - n_same} ({n_same} changed meanwhile, nothing to do; run id {A.RUN_ID}; "
          f"undo: python abs_undo.py --run {A.RUN_ID} --apply)")
    return 0 if ok == len(todo) - n_same else 1


if __name__ == '__main__':
    sys.exit(main())
