"""Apply the planned changes of a DRY RUN to ABS (web UI: "Testlauf übernehmen").

  python abs_apply.py --run <dry-run id> [--keys k1,k2] [--apply]

Safety:
- a change is written only if the ABS value is STILL the value the dry run saw ('old'); otherwise it is skipped as a conflict
  (the book was edited in the meantime - by you or by another run). Lock tags set since the dry run are respected.
- an ASIN is never written when another book of the library owns it by now.
- every write goes through abs_ratings.abs_update / abs_set_cover: journaled in changes.jsonl (new run id), covers backed up,
  so the history page / abs_undo.py can undo it.
- with ABS_BACKUP=true an ABS backup is created first; if it fails nothing is written.
Without --apply it only reports what it would do (nothing is written)."""
import argparse, json, logging, os, re, sys
from collections import Counter

os.environ.setdefault('DRY_RUN', 'false')
import abs_ratings as A
from abs_series import expand_locks

LOCK = {'chapters': 'lock_chapters', 'asin': 'lock_asin', 'title': 'lock_title', 'subtitle': 'lock_title', 'series': 'lock_series', 'language': 'lock_language',
        'genres': 'lock_genres', 'publisher': 'lock_publisher', 'publishedYear': 'lock_year', 'narrators': 'lock_narrators',
        'authors': 'lock_authors', 'cover': 'lock_cover', 'explicit': 'lock_explicit', 'abridged': 'lock_abridged',
        'isbn': 'lock_isbn', 'description': 'lock_description', 'tags': 'lock_tags'}
# code loop 2026-12-01 (F161): a lock set AFTER the dry run was not seen for tags (lock_tags) and subtitles (lock_subtitle) - only lock_title
EXTRA_LOCK = {'subtitle': 'lock_subtitle'}



def cover_small_url(url):
    """F396: Audible's 1215 px image of an original-size cover URL (the scan's fallback when ABS cannot download the original)"""
    u = str(url or '')
    if 'media-amazon.com/images/' not in u or re.search(r'\._[A-Z]{2}\d+_\.[a-z]+$', u): return None
    return re.sub(r'(\.[a-z]+)$', r'._SL1215_\1', u)

def norm(field, v):
    """Comparable form of an ABS value / journal value."""
    if field == 'description': return A.normalize_desc(v or '')
    if field in ('authors', 'narrators', 'genres', 'tags'):  # code loop 2026-12-01 (F126): tags as a set too (like abs_undo)
        return sorted(str((x.get('name') if isinstance(x, dict) else x) or '').strip().lower() for x in (v or []))
    if field == 'chapters':
        return [(round(float(c.get('start') or 0), 1), str(c.get('title') or '')) for c in (v or [])]
    if field == 'series':
        return sorted((str(x.get('name') or '').strip().lower(), str(x.get('sequence') or '')) for x in (v or []))
    if v in (None, '', [], False) and field not in ('explicit', 'abridged'): return None
    return str(v).strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--run', required=True, help='id of the dry run')
    ap.add_argument('--keys', default='', help='only these item keys (comma separated)')
    ap.add_argument('--select', default='', help='JSON file with the line numbers (0-based) of the planned changes to apply (web UI checkboxes)')
    ap.add_argument('--apply', action='store_true', help='really write (default: report only)')
    a = ap.parse_args()
    A.DRY_RUN = not a.apply
    A.setup_logging(); A.bind3386()  # F3386: abs_update asks the series rules
    # change monitoring: what WE wrote last per field (abs_update keeps it up to date; without loading + saving it, the next scan took a
    # value written here for 'changed outside' and re-applied the older journal entry - Malice 2026-11-09)
    A.LAST_WRITTEN.update(A.rw_json(A.LAST_WRITTEN_FILE) or {})
    path = os.path.join(A.REPORT_DIR, f"planned_changes_{a.run}.jsonl")
    if not os.path.exists(path): logging.error(f"No planned changes for run {a.run} ({path})"); return 2
    plan = []
    for n, l in enumerate(open(path, encoding='utf-8', errors='replace')):  # F543 (round 78): a torn line stopped the apply - skipped
        try: e = json.loads(l) if l.strip() else None
        except ValueError: e = None
        if isinstance(e, dict): plan.append(dict(e, _n=n))  # _n stays the line number (run_review counts the same way)
    if a.select:
        sel = set(json.load(open(a.select, encoding='utf-8')))
        plan = [e for e in plan if e['_n'] in sel]
    only = {k for k in a.keys.split(',') if k}
    if only: plan = [e for e in plan if e.get('key') in only]
    # code loop 2026-12-01 (F126): the series task journals removed EMPTY AUTHORS (item 'author:<id>', no key) - no book to write;
    # their library '' made the owner listing below fail with a JSON error and the whole apply stopped before writing anything
    authors_ = [e for e in plan if e.get('field') == 'author' or not e.get('key')]
    if authors_:
        logging.info(f"  ⏭️ {len(authors_)} empty author(s) skipped - the next real run of the series task removes them (after its own re-check)")
        plan = [e for e in plan if e not in authors_]
    logging.info(f"{'APPLY' if a.apply else 'CHECK (nothing written)'} dry run {a.run}: {len(plan)} planned changes, {len({e['item'] for e in plan})} books")
    if a.apply and A.ABS_BACKUP and not A.create_abs_backup():
        logging.error("ABS backup failed - nothing was written."); return 3
    # who owns which ASIN NOW (an ASIN is never given to a second book)
    owners = {}
    for lib in {e['key'].partition('_')[0] for e in plan}:
        try:
            r_ = A.abs_session.get(f"{A.ABS_URL}/api/libraries/{lib}/items", timeout=120)
            items_ = r_.json().get('results') if r_.status_code == 200 else None
        except (A.requests.exceptions.RequestException, ValueError, AttributeError): items_ = None
        if not isinstance(items_, list):  # without the owners no ASIN may be written - nothing is written (F126)
            logging.error(f"Could not list library {lib} (ASIN owners) - nothing was written, apply again later."); return 3
        for it in items_:
            x = ((it.get('media') or {}).get('metadata') or {}).get('asin')
            if x: owners.setdefault(x, set()).add(f"{lib}_{it['id']}")
    by_item, res, moved = {}, Counter(), {}
    for e in plan: by_item.setdefault(e['item'], []).append(e)
    failed_keys = set()  # F337
    applied_asin_ = {}  # F535 (round 73): key -> ASIN this apply really wrote: books with a failed write (the web UI reopens only their review entries)
    if a.apply: A.wait_for_abs_scan('the apply')  # F484 (round 42): an ABS scan saved its older reading over our writes (2026-11-15)
    for iid, changes in by_item.items():
        f0_ = res['failed']
        if a.apply: A.scan_gate()
        try:  # code loop 2026-11-30 (F104): one timed-out request stopped the apply - the rest unapplied and last_written.json unsaved
            r = A.abs_session.get(f"{A.ABS_URL}/api/items/{iid}", params={'expanded': 1})
            if r.status_code == 404: logging.warning(f"  ⚠️ {changes[0]['title']}: not in ABS any more - skipped"); res['missing'] += len(changes); continue
            if r.status_code != 200:  # F334 (parallel review round 8): ABS busy (500/502/503) is no 'missing' book - failed, apply again
                logging.warning(f"  ⚠️ {changes[0]['title']}: ABS answered HTTP {r.status_code} - not applied, apply again later"); res['failed'] += len(changes)
                failed_keys.add(changes[0].get('key')); continue  # F340: the 'continue' skipped the failed_keys line after the try
            item = r.json(); meta = (item.get('media') or {}).get('metadata') or {}
            tags = expand_locks(A.item_tags(item)); key, title = changes[0]['key'], changes[0]['title']
            updates, old_meta = {}, {}
            for e in changes:
                f = e['field']
                if LOCK.get(f) in tags or EXTRA_LOCK.get(f) in tags or 'lock_all' in tags or ('lock_metadata' in tags and f not in ('cover', A.AY.FIELD)):
                    logging.info(f"  🔒 {title}: {f} locked since the dry run - skipped"); res['locked'] += 1; continue
                if f == 'cover':
                    has_cover = bool((item.get('media') or {}).get('coverPath'))
                    if e.get('old') is None and has_cover:
                        logging.info(f"  ⏭️ {title}: cover - ABS has a cover by now - skipped (conflict)"); res['conflict'] += 1; continue
                    if not a.apply: res['would'] += 1
                    elif e.get('cover_move'):  # F334: the folder cover copied to /metadata - no URL download (ABS 400 'Failed to download image')
                        cp_ = str((item.get('media') or {}).get('coverPath') or '')
                        if cp_.startswith('/metadata/') or (e.get('old') and cp_ != str(e.get('old'))):  # F340: moved already / changed since
                            logging.info(f"  ⏭️ {title}: cover moved or changed since the dry run - skipped"); res['conflict'] += 1
                        elif A.cover_to_metadata(iid, key, title, cp_): res['applied'] += 1
                        else: res['failed'] += 1
                    elif (used_ := next((u_ for u_ in dict.fromkeys(filter(None, (e['new'], cover_small_url(e['new']))))
                                         if A.abs_set_cover(iid, key, title, u_, 'applied:' + a.run, replace=has_cover,
                                                            fallback=u_ == e['new'] and bool(cover_small_url(e['new'])))), None)):
                        # F396 (round 32): the scan's original-then-1215-px fallback here too (a test run plans the original size: ABS
                        # 'Failed to download image' left the book without a cover until its next check)
                        e = dict(e, new=used_)
                        res['applied'] += 1
                        if (asin_ := meta.get('asin')):  # F351: the next scan uploaded the same image again (cover_state not updated)
                            if not A.COVER_STATE: A.COVER_STATE.update(A.rw_json(A.COVER_STATE_FILE) or {})  # read first: the merge base (never one key over the file)
                            A.COVER_STATE[iid] = A.cover_token(asin_) if 'SL1215' not in str(e['new']) else f"{asin_}@small:{A.datetime.now().date().isoformat()}"
                            A.rw_json(A.COVER_STATE_FILE, A.COVER_STATE)
                    else: res['failed'] += 1  # F334: a failed cover write ended green (rc 0)
                    continue
                if f == 'chapters':  # own endpoint (abs_set_chapters): compared and written on their own
                    cur_c = (item.get('media') or {}).get('chapters') or []
                    if norm(f, cur_c) != norm(f, e.get('old')):
                        logging.info(f"  ⏭️ {title}: chapters changed since the dry run - skipped (conflict)"); res['conflict'] += 1; continue
                    if not a.apply: res['would'] += 1
                    elif (w_ := A.abs_set_chapters(iid, key, title, [dict(c, id=i) for i, c in enumerate(e['new'])], cur_c, 'applied:' + a.run)): res['applied'] += 1
                    elif w_ is None: res['conflict'] += 1  # F340: 'you undid this chapter list before' is a skip, no failure
                    else: res['failed'] += 1  # F334
                    continue
                if f == A.AY.FIELD:  # F1995: the year ABS shows at an audiobook
                    how_ = A.AY.apply(A, key, item, e, 'applied:' + a.run) if a.apply else 'would'; res[how_] += 1
                    if how_ == 'applied': moved[iid] = (item.get('updatedAt') or 0, int(A.time.time() * 1000) + 1000)
                    elif how_ == 'conflict': logging.info(f"  ⏭️ {title}: year changed since the dry run - skipped (conflict)")
                    continue
                cur = meta.get(f)
                if f == 'tags': cur = (item.get('media') or {}).get('tags')
                own_ = f == 'publishedYear' and str(e.get('source')).startswith(A.AY.HAND)  # F1993: a year you chose yourself: what you saw is what ABS shows
                if own_: cur = A.AY.raw_year(item)
                if f in updates: cur = updates[f]  # the same field twice in one run (book scan, then the library task): the 2nd starts from the 1st
                if norm(f, cur) != norm(f, e.get('old')):
                    logging.info(f"  ⏭️ {title}: {f} changed since the dry run ({str(cur)[:60]!r} != {str(e.get('old'))[:60]!r}) - skipped (conflict)"); res['conflict'] += 1; continue
                if f == 'authors' and a.apply and isinstance(cur, list) and isinstance(e.get('new'), list):
                    cn_ = [str((x.get('name') if isinstance(x, dict) else x) or '') for x in cur]
                    nn_ = [str((x.get('name') if isinstance(x, dict) else x) or '') for x in e['new']]
                    if cn_ != nn_ and (sorted(cn_) == sorted(nn_) or A.abs_link_order(cn_, nn_) != nn_):
                        # F218 (parallel review round 2): one PATCH keeps ABS's link order - an ORDER change did nothing but was journaled;
                        # F400 (round 33): also a renamed / added FIRST author ('James Hunter' -> 'James A. Hunter' ended behind Eden Hudson)
                        if A.abs_author_order(iid, key, title, cn_, nn_, 'applied:' + a.run): res['applied'] += 1
                        else: res['failed'] += 1
                        continue
                if f == 'asin' and e.get('new') and (owners.get(e['new'], set()) - {key}):
                    logging.info(f"  ⛔ {title}: ASIN {e['new']} belongs to another book by now - skipped"); res['conflict'] += 1; continue
                if f == 'series' and f in updates and a.apply:  # F483 (round 42): a case-only series merge plans 2 steps (remove, then the target) -
                    # one PATCH old -> target left the book on the old spelling (ABS ignores case in names) but journaled it; write the 1st step now
                    if A.abs_update(iid, key, title, {f: updates.pop(f)}, {f: old_meta.pop(f)}, 'applied:' + a.run): res['applied'] += 1
                    else: res['failed'] += 1; failed_keys.add(key); continue
                updates[f] = e['new']; old_meta.setdefault(f, cur)  # journal 'old' = the value ABS had before this apply
            if 'tags' in updates:  # F128: tags are no metadata field - inside 'metadata' ABS ignored them (journaled, never written)
                t_new, t_old = updates.pop('tags'), old_meta.pop('tags', None)
                if a.apply:
                    if A.abs_update(iid, key, title, {}, meta, 'applied:' + a.run, tags=t_new, old_tags=t_old):
                        res['applied'] += 1; logging.info(f"  💾 {title}: tags")
                    else: res['failed'] += 1
                else: res['would'] += 1; logging.info(f"  ✓ {title}: would write tags")
            if updates:
                if a.apply:
                    y_ = A.AY.hand(A.SCRIPT_DIR, key, updates['publishedYear'], A.AUDIOBOOK_YEAR == 'audio') if any(e.get('field') == 'publishedYear' and str(e.get('source')).startswith(A.AY.HAND) for e in changes) and 'publishedYear' in updates else None
                    done_ = A.abs_update(iid, key, title, updates, old_meta, 'applied:' + a.run)
                    if not done_: A.AY.back(A.SCRIPT_DIR, key, y_)
                    if done_:
                        res['applied'] += len(updates); logging.info(f"  💾 {title}: {', '.join(updates)}")
                        if all(e.get('source') == 'rating_position' for e in changes): moved[iid] = (item.get('updatedAt') or 0, int(A.time.time() * 1000) + 1000)  # F1627
                        if 'asin' in updates: applied_asin_[key] = updates['asin']  # F535: only a written ASIN is promoted
                    else: res['failed'] += len(updates)
                else:
                    res['would'] += len(updates); logging.info(f"  ✓ {title}: would write {', '.join(updates)}")
        except A.requests.exceptions.RequestException as e:
            res['failed'] += len(changes); logging.warning(f"  ⚠️ {changes[0].get('title')}: not applied ({type(e).__name__}) - apply again later")
        except Exception as e:  # code loop 2026-12-01 (F162): a non-JSON ABS answer (ValueError) stopped the apply like F104 - rest unapplied,
            # last_written.json unsaved (the next scan took the values just written for 'changed outside')
            res['failed'] += len(changes); logging.exception(f"  ⚠️ {changes[0].get('title')}: not applied ({type(e).__name__}) - apply again later")
        if res['failed'] > f0_: failed_keys.add(changes[0].get('key'))  # F337
    if a.apply and res['applied']: A.rw_json(A.LAST_WRITTEN_FILE, A.LAST_WRITTEN)
    if moved: A.moved_notes1626(moved)  # F1627: a moved rating block makes no e-book due (Hardcover requests) and no cover new
    if a.apply:  # F526 (round 65): an applied test-run ASIN ('Test run first' on the book page) becomes the book's real override -
        # else the next real run wrote the old override ASIN back
        promo_ = {e['key']: e['new'] for e in plan if e.get('field') == 'asin' and e.get('source') == 'manual' and e.get('new')
                  and e.get('key') not in failed_keys and applied_asin_.get(e.get('key')) == e['new']}
        if promo_:
            with A.IO_LOCK:
                ov_ = A.rw_json(A.OVERRIDES_FILE) or {}
                for k_, asin_ in promo_.items():
                    o_ = ov_.get(k_) or {}
                    if isinstance(o_.get('test'), dict) and o_['test'].get('asin') == asin_:
                        o_['asin'] = asin_; o_['test'].pop('asin', None)
                        if not o_['test']: o_.pop('test')
                        ov_[k_] = o_; logging.info(f"  ✋ {k_}: test ASIN {asin_} is now the book's manual ASIN")
                A.rw_json(A.OVERRIDES_FILE, ov_)
    logging.info(f"SUMMARY: {dict(res)}" + (f" | undo: python3 abs_undo.py --run {A.RUN_ID} --apply" if a.apply else ''))
    if a.apply and failed_keys:
        try:
            with open(os.path.join(A.REPORT_DIR, f'planned_changes_{a.run}.failed.json'), 'w', encoding='utf-8') as f: json.dump(sorted(failed_keys), f)
        except OSError: pass
    return 1 if res['failed'] else (2 if res['conflict'] or res['locked'] or res['missing'] else 0)  # F241: 2 = some skipped (warning)


if __name__ == '__main__':
    try: rc = main()
    finally: A.DC.close(); A.OW.close(A)  # F3593: the summary of the shadow, as at the end of a run
    sys.exit(rc)
