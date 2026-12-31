"""
Undo changes made by abs_ratings.py, using changes.jsonl.

  python3 abs_undo.py --list                       # show runs with their number of changes
  python3 abs_undo.py --run 20261103-031927        # show what would be undone (nothing is changed)
  python3 abs_undo.py --run 20261103-031927 --apply
  python3 abs_undo.py --item <ABS item id> --apply # undo all changes of one book
  python3 abs_undo.py --run <id> --field series --apply   # only one field (e.g. series, title, description)

Needs ABS_URL and API_TOKEN as environment variables (same as abs_ratings.py).
Changes are undone newest first, so a field ends up with the value it had before the selected changes.
Undone entries are recorded in undone.jsonl and skipped next time.
"""
import os, re, sys, json, time, argparse
from collections import Counter
import requests
import audio_year as AY
from abs_series import append_jsonl, merge_id  # F543 (round 78): one appender with the F542 fresh-line rule

SCRIPT_DIR = os.getenv('DATA_DIR') or os.path.dirname(os.path.abspath(__file__))
CHANGES_FILE = os.path.join(SCRIPT_DIR, "changes.jsonl")
UNDONE_FILE = os.path.join(SCRIPT_DIR, "undone.jsonl")
LAST_WRITTEN_FILE = os.path.join(SCRIPT_DIR, "last_written.json")



def link_order(cur, new):
    """F400: the author order ABS ends with after one PATCH of new on a book with cur (survivors first, added names after them)"""
    surv = [c for c in cur if c in new]
    return surv + [n for n in new if n not in surv]

def drop_override(key):
    """F239 (parallel review round 3): undoing a manual / review-list ASIN left the override - the next scan wrote it again."""
    p = os.path.join(os.path.dirname(LAST_WRITTEN_FILE), 'overrides.json')
    try: o = json.load(open(p, encoding='utf-8'))
    except (OSError, ValueError): return
    e = o.get(key) or {}
    if not any(k in e for k in ('asin', 'identity')): return
    for k in ('asin', 'identity'): e.pop(k, None)
    if e: o[key] = e
    else: o.pop(key, None)
    tmp = p + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f: json.dump(o, f, ensure_ascii=False, indent=2)
    os.replace(tmp, p)


def keep_name818(e):
    """F818 review: an undone series rename came back in the next run (the rule finds the shop name again, the alias still led to the new name):
    the alias goes and the decision is noted like an undone merge."""
    lib = str(e.get('lib') or '')
    for name, fn in (('series_aliases.json', lambda d: (d.get(lib) or {}).pop(e['old'], None)),
                     ('merge_decisions.json', lambda d: d.__setitem__(merge_id('series', lib, e['old'], e['new']), {'action': 'undone', 'ts': time.strftime('%Y-%m-%dT%H:%M:%S')}))):
        p = os.path.join(os.path.dirname(LAST_WRITTEN_FILE), name)
        try: d = json.load(open(p, encoding='utf-8')) if os.path.exists(p) else {}
        except (OSError, ValueError): print(f"     ⚠️ {name} not readable - the rename may come back"); continue
        fn(d)
        with open(p + '.tmp', 'w', encoding='utf-8') as f: json.dump(d, f, ensure_ascii=False, indent=2)
        os.replace(p + '.tmp', p)


def forget_written(undone):
    """An undone field is no longer 'ours': drop it from the change monitoring (last_written.json), else the next scan sees the old
    value as a change outside / a reverted value and writes the undone change again."""
    try: lw = json.load(open(LAST_WRITTEN_FILE, encoding='utf-8'))
    except (OSError, ValueError): return
    for key, field in undone:
        if field in (lw.get(key) or {}): lw[key].pop(field, None)
    tmp = LAST_WRITTEN_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f: json.dump(lw, f, ensure_ascii=False, indent=4)
    os.replace(tmp, LAST_WRITTEN_FILE)


def ebooks_done1626(moved):
    """F1626: the rating block put back is no change of an e-book: it stays as checked as it was (else thousands were due again, with Hardcover requests). moved: {item id: ABS's stamp before the undo}."""
    p = os.path.join(os.path.dirname(LAST_WRITTEN_FILE), 'ebook_state.json'); n = 0
    try: d = json.load(open(p, encoding='utf-8'))
    except (OSError, ValueError): return
    for i, at in moved.items():
        s = d.get(i)
        if at and isinstance(s, dict) and s.get('t') and s['t'] >= at: s['t'] = int(time.time() * 1000) + 1000; n += 1
    if not n: return
    with open(p + '.tmp', 'w', encoding='utf-8') as f: json.dump(d, f, ensure_ascii=False, indent=4)
    os.replace(p + '.tmp', p)


def norm(field, v):
    """Comparable form of an ABS value / journal value (ABS stores '<br />' and '&amp;', sorts lists, adds ids)."""
    import html
    if field == 'description':  # F637: a link counts by its href only (= abs_ratings.normalize_desc; ABS's sanitizer may drop attributes)
        d_ = re.sub(r'<a\b(?:[^>]*?\bhref\s*=\s*(["\'])(.*?)\1)?[^>]*>', lambda m_: f'<a href="{m_.group(2)}">' if m_.group(2) is not None else '<a>',
                    html.unescape(v or ''), flags=re.I)
        return re.sub(r'\s+', ' ', re.sub(r'<br\s*/?>', '<br>', d_)).strip()
    if field in ('authors', 'narrators', 'genres', 'tags'):
        return sorted(str((x.get('name') if isinstance(x, dict) else x) or '').strip().lower() for x in (v or []))
    if field == 'chapters':
        return [(round(float(c.get('start') or 0), 1), str(c.get('title') or '')) for c in (v or [])]
    if field == 'series':
        return sorted((str(x.get('name') or '').strip().lower(), str(x.get('sequence') or '')) for x in (v or []))
    if v in (None, '', [], False) and field not in ('explicit', 'abridged'): return None
    return str(v).strip()


def load(path):
    """code loop 2026-12-01 (F152): one broken line (a write cut off by a container stop) stopped every undo - it is skipped (and counted)."""
    if not os.path.exists(path): return []
    out, bad = [], 0
    with open(path, encoding='utf-8', errors='replace') as f:  # F543 (round 78): a line cut inside a multi-byte char stopped every undo
        for l in f:
            if not l.strip(): continue
            try: e = json.loads(l)
            except ValueError: bad += 1; continue
            if isinstance(e, dict): out.append(e)
            else: bad += 1
    if bad: print(f"({bad} unreadable line(s) in {os.path.basename(path)} skipped)")
    return out


def undo_author(sess, url, e, force=False):
    """F773: put one author field back (authors_meta.write_author) -> ('ok' | 'gone' | 'skip' | 'fail', message). Text / ID: the old value;
    a new photo is removed, a replaced one loaded again from its old web address. A value changed since is kept (unless force)."""
    import html
    base, f = f"{url}/api/authors/{str(e['item']).split(':', 1)[-1]}", e['field']
    try:
        r = sess.get(base, timeout=30)
        if r.status_code == 404: return 'gone', 'ℹ️ the author is no longer in ABS - nothing to undo'
        if r.status_code != 200: return 'skip', '⏭️ the author could not be read (ABS busy?) - skipped, undo again later'
        cur = r.json()
        if f == 'author_image':
            if e.get('old'):
                r = sess.post(f"{base}/image", json={'url': e['old']}, timeout=120)
                if r.status_code != 200 and 'content type' in r.text.lower() and (as_ := __import__('authors_meta').as_jpeg1300(e['old'])): r = sess.post(f"{base}/image", json={'url': as_}, timeout=120)  # F1300: an upload at Hardcover
            elif not cur.get('imagePath'): return 'ok', ''
            else: r = sess.delete(f"{base}/image", timeout=30)
        else:
            k = {'author_description': 'description', 'author_asin': 'asin'}[f]
            n_ = lambda v: re.sub(r'\s+', ' ', html.unescape(str(v or ''))).strip()
            if not force and n_(cur.get(k)) not in (n_(e.get('new')), n_(e.get('old'))): return 'skip', '⏭️ changed again since this change - skipped (use --force)'
            r = sess.patch(base, json={k: e.get('old') or None}, timeout=30)
        return ('ok', '') if r.status_code == 200 else ('fail', f"❌ HTTP {r.status_code}: {r.text[:150]}")
    except (requests.RequestException, ValueError, KeyError) as ex: return 'fail', f"❌ {ex}"


def entry_id(e): return f"{e['run']}|{e['item']}|{e['field']}|{e['ts']}"


def main():
    ap = argparse.ArgumentParser(description="Undo abs_ratings.py changes")
    ap.add_argument('--list', action='store_true', help="list runs")
    ap.add_argument('--run', help="run id to undo")
    ap.add_argument('--item', help="ABS item id to undo")
    ap.add_argument('--field', help="only undo this field")
    ap.add_argument('--merge-id', help="undo one series/author merge (web UI)")
    ap.add_argument('--ids-file', help="JSON list of journal entry ids to undo (web UI history search)")
    ap.add_argument('--apply', action='store_true', help="really write to ABS (default: only show)")
    ap.add_argument('--force', action='store_true', help="undo even if the field was changed again since (newer change / by hand)")
    a = ap.parse_args()

    changes = load(CHANGES_FILE)
    done = {x['id'] for x in load(UNDONE_FILE)}
    ids = set(json.load(open(a.ids_file, encoding='utf-8'))) if a.ids_file else None
    if a.list or not (a.run or a.item or a.merge_id or ids):
        runs = Counter(e['run'] for e in changes if entry_id(e) not in done)
        if not runs: print("No changes recorded (or everything was undone already)."); return
        print("Run id            Changes")
        for run, n in sorted(runs.items()): print(f"{run}   {n}")
        return

    sel = [e for e in changes if entry_id(e) not in done
           and (not a.run or e['run'] == a.run) and (not a.item or e['item'] == a.item)
           and (not a.field or e['field'] == a.field) and (not a.merge_id or e.get('merge_id') == a.merge_id) and (ids is None or entry_id(e) in ids)]
    if not sel: print("Nothing to undo for this selection."); return

    url = re.sub(r'[^A-Za-z0-9:/._\-\[\]%]', '', os.getenv('ABS_URL', '')).rstrip('/')
    token = re.sub(r'[^A-Za-z0-9._\-]', '', os.getenv('API_TOKEN', ''))  # strip copy & paste artefacts
    if a.apply and (not url or not token): sys.exit("ABS_URL and API_TOKEN must be set.")
    sess = requests.Session()
    sess.headers.update({"Authorization": f"Bearer {token}", "Content-Type": "application/json"})

    print(f"{'UNDO' if a.apply else 'Would undo (add --apply to execute)'}: {len(sel)} changes")
    ok = fail = skipped = 0; undone_fields = []; moved = {}
    current = {}  # (item, field) -> value in ABS now (read once per book, then follows our own undo steps)
    def now_value(iid, field):
        if (iid, field) not in current:
            r_status = None
            try:
                r = sess.get(f"{url}/api/items/{iid}", timeout=30); r_status = r.status_code
                it_ = r.json() if r.status_code == 200 else {}; shows_ = AY.raw_year(it_)  # F1990: 'publishedYear' in the journal is the book year, FIELD the year ABS shows
                media = AY.inward(SCRIPT_DIR, it_).get('media') or {} if r.status_code == 200 else None
            except (requests.RequestException, ValueError): media = None
            if media is None: return '__gone__' if r_status == 404 else '__unknown__'  # F335: a deleted book is no 'ABS busy'
            for f_, v_ in (media.get('metadata') or {}).items(): current.setdefault((iid, f_), v_)
            current.setdefault((iid, 'tags'), media.get('tags') or []); current.setdefault((iid, 'updatedAt'), r.json().get('updatedAt'))
            current.setdefault((iid, 'chapters'), media.get('chapters') or []); current.setdefault((iid, AY.FIELD), shows_)
            current.setdefault((iid, field), None)
        return current[(iid, field)]
    pos = {id(x): i for i, x in enumerate(changes)}
    sel_ids = {id(x) for x in sel}
    def mark_done(e):
        append_jsonl(UNDONE_FILE, {'id': entry_id(e)})  # F543: a torn last line no longer swallows this id
    # F335 (parallel review round 8): newest first by time AND journal position - two writes of one field in the same second (19 pairs:
    # folder_series + subseries_number, merge remove + add) were undone in file order: the older skipped, the field ended on the middle value
    for e in sorted(sel, key=lambda x: (x['ts'], pos.get(id(x), 0)), reverse=True):  # newest first
        old_show = e['old'] if e['field'] not in ('description', 'author_description') else f"<{len(e['old'] or '')} chars>"
        print(f"  [{e['run']}] {e['title']}: {e['field']} -> {json.dumps(old_show, ensure_ascii=False)[:120]}")
        if not a.apply: continue
        if e['field'] == 'author':  # an EMPTY author object was deleted (no book had it) - nothing to restore
            print('     (empty author removed - nothing to undo)'); mark_done(e); continue  # F335: settled (the run stayed 'open' for good)
        if e['field'] == 'cover' and not a.force and any(x['item'] == e['item'] and x.get('field') == 'cover' and x['ts'] > e['ts'] and id(x) not in sel_ids
                                                         and entry_id(x) not in done for x in changes):
            print("     ⏭️ a newer cover was set since - skipped (newer cover kept; undo the newer change first or use --force)"); skipped += 1; continue
        if e['field'] == 'file_tags':  # 2026-12-06 (EMBED_NEW_BOOKS): ABS embedded the metadata into the audio files
            print("     ℹ️ metadata embedded into the audio files - not undone here (since F634 without a backup copy; earlier embeds: ABS kept one in its metadata folder)"); mark_done(e); continue  # F493 (round 46): settled, like F335 'author'
        if e['field'] == 'series_name':  # F788: a series object got another spelling (item 'series:<id>')
            u_ = f"{url}/api/series/{str(e['item']).split(':', 1)[-1]}"; r_ = sess.get(u_, timeout=30)
            if r_.status_code == 404: print('     ℹ️ the series is no longer in ABS - nothing to undo'); mark_done(e); continue
            if r_.status_code != 200: print('     ⏭️ the series could not be read - skipped, undo again later'); skipped += 1; continue
            if (r_.json() or {}).get('name') != e['new'] and not a.force: print('     ⏭️ renamed again since - skipped'); skipped += 1; continue
            if sess.patch(u_, json={'name': e['old']}, timeout=30).status_code == 200:
                ok += 1; mark_done(e); keep_name818(e)
                if e.get('lib'):  # F3563: ABS renames the series only, not in the metadata.json of its books
                    import scan_memory
                    for i_ in scan_memory.of_series3563(sess, url, e['lib'], str(e['item']).split(':', 1)[-1]):
                        try: scan_memory.write_anew3563(sess, url, i_)
                        except Exception as x: print(f'     (metadata.json of {i_} not written again: {type(x).__name__})')
            else: print('     ❌ not renamed'); fail += 1
            continue
        if str(e['field']).startswith('author_'):  # F773: one field of an ABS author object (item 'author:<id>')
            res_, msg_ = undo_author(sess, url, e, a.force)
            print(f"     {msg_}") if msg_ else None
            if res_ == 'ok': ok += 1; mark_done(e)
            elif res_ == 'gone': mark_done(e)
            elif res_ == 'skip': skipped += 1
            else: fail += 1
            continue
        if e['field'] != 'cover' and not a.force:
            cur = now_value(e['item'], e['field'])
            if cur == '__gone__':
                print("     ℹ️ the book is no longer in ABS - nothing to undo"); mark_done(e); continue
            if cur == '__unknown__':  # F183 (parallel review 2026-12-02): the current value could not be read - no blind write over a newer one
                print("     ⏭️ current value not readable (ABS busy?) - skipped, undo again later (or --force)"); skipped += 1; continue
            if norm(e['field'], cur) != norm(e['field'], e.get('new')):
                # a NEWER change (another run, you, an ABS rescan) is in the field: undoing this old one would overwrite it
                print(f"     ⏭️ changed again since this change - skipped (newer value kept; undo the newer change first or use --force)"); skipped += 1; continue
        try:
            if e['field'] == 'cover' and e.get('cover_move'):
                # the folder cover was copied to /metadata (spin-up fix 2026-11-19). ABS cannot point back to the folder file: PATCH .../cover
                # with that path copies it into /metadata/items/<id>/ again (validateCoverPath). Same image, nothing to restore.
                print("     ℹ️ cover only copied to ABS metadata (same image, folder file untouched) - cannot be undone, nothing to restore"); skipped += 1; continue
            elif e['field'] == 'cover' and e.get('old') and os.path.isfile(str(e['old'])):  # replaced cover: upload the backup again
                data = open(e['old'], 'rb').read()
                ext = 'png' if data[:8] == b'\x89PNG\r\n\x1a\n' else 'webp' if data[:4] == b'RIFF' and data[8:12] == b'WEBP' else 'jpg'
                # ABS accepts only png/jpg/jpeg/webp file names (older backups were saved as .img)
                r = requests.post(f"{url}/api/items/{e['item']}/cover", headers={"Authorization": f"Bearer {token}"},
                                  files={'cover': (f"cover.{ext}", data, 'image/png' if ext == 'png' else f'image/{ext}' if ext == 'webp' else 'image/jpeg')}, timeout=60)
            elif e['field'] == 'cover' and e.get('old'):
                print("     ❌ backup of the old cover is missing - skipped"); fail += 1; continue
            elif e['field'] == 'cover':
                r = sess.delete(f"{url}/api/items/{e['item']}/cover", timeout=30)
            elif e['field'] == 'chapters':
                old_c = [dict(c, id=i) for i, c in enumerate(e['old'] or [])]
                r = sess.post(f"{url}/api/items/{e['item']}/chapters", json={'chapters': old_c}, timeout=30)
            elif e['field'] == 'tags':
                r = sess.patch(f"{url}/api/items/{e['item']}/media", json={"tags": e['old'] or []}, timeout=30)
            elif e['field'] == 'authors' and isinstance(e.get('old'), list) and isinstance(e.get('new'), list) and e['old'] and \
                    (lambda o_, n_: o_ != n_ and (sorted(o_) == sorted(n_) or link_order(n_, o_) != o_))(
                        [str((x or {}).get('name') if isinstance(x, dict) else x) for x in e['old']], [str((x or {}).get('name') if isinstance(x, dict) else x) for x in e['new']]):
                # F335: an ORDER change - one PATCH keeps ABS's link order (F218): first author alone, then the whole old list;
                # F400 (round 33): also when the old first author was removed / renamed (Three-Body Problem: Ken Liu came back second)
                r = sess.patch(f"{url}/api/items/{e['item']}/media", json={"metadata": {'authors': e['old'][:1]}}, timeout=30)
                if r.status_code == 200:
                    for i_ in range(3):  # F340: like abs_author_order - never leave the book with only its first author
                        if i_: time.sleep(3 * i_)  # F342: a short pause between the tries (ABS briefly busy)
                        try:
                            r = sess.patch(f"{url}/api/items/{e['item']}/media", json={"metadata": {'authors': e['old']}}, timeout=30)
                            if r.status_code == 200: break
                        except requests.RequestException as ex_: r = None; print(f"     ⚠️ {ex_} - retry")
                    if r is None or r.status_code != 200:  # the co-authors back as they were (the newer order) - nothing lost
                        try: rl_ = sess.patch(f"{url}/api/items/{e['item']}/media", json={"metadata": {'authors': e['new']}}, timeout=30).status_code == 200
                        except requests.RequestException: rl_ = False
                        print("     ❌ author order not undone - " + ("co-authors linked again" if rl_ else "⚠️ the book may have only its FIRST author now: check it in ABS"))
                        fail += 1; continue  # F342
            elif e['field'] == AY.FIELD:  # F1996
                r = sess.patch(f"{url}/api/items/{e['item']}/media", json={"metadata": {'publishedYear': e['old'] or None}}, timeout=30)
                if r.status_code == 200: AY.undone(SCRIPT_DIR, e, not a.run)
            elif e['field'] == 'publishedYear' and 's' in (AY.store(SCRIPT_DIR).get(e.get('key')) or {}):  # ABS shows the release of the recording: only the kept book year goes back
                AY.undone(SCRIPT_DIR, e, not a.run); r = sess.get(f"{url}/api/items/{e['item']}", timeout=30)
            else:
                r = sess.patch(f"{url}/api/items/{e['item']}/media", json={"metadata": {e['field']: e['old']}}, timeout=30)
                if r.status_code == 200 and e['field'] == 'publishedYear': AY.undone(SCRIPT_DIR, e, not a.run)
            if r.status_code == 200:
                ok += 1; undone_fields.append((e.get('key'), e.get('field'))); current[(e['item'], e['field'])] = e.get('old')
                if e['field'] != AY.FIELD: forget_written([(e.get('key'), e.get('field'))])  # (never in that file, and 0.5 s each) F225: at once (a stopped undo left the fields 'ours' - re-applied every run)
                if e.get('field') == 'asin' and str(e.get('source') or '').startswith(('manual', 'review', 'applied:')): drop_override(e.get('key'))  # F239
                move_ = {'key': e.get('key'), 'ts': time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime(time.time() + 1))} if e.get('source') == 'rating_position' else {}  # F1626
                append_jsonl(UNDONE_FILE, {'id': entry_id(e), **move_})  # F543
                if move_: moved[e['item']] = current.get((e['item'], 'updatedAt'))
                if len(moved) >= 500: ebooks_done1626(moved); moved = {}  # F1627: a stopped undo keeps what it has done
            else:
                fail += 1; print(f"     ❌ HTTP {r.status_code}: {r.text[:150]}")
        except requests.RequestException as ex:
            fail += 1; print(f"     ❌ {ex}")
    if a.apply and undone_fields: forget_written(undone_fields)
    if moved: ebooks_done1626(moved)
    if a.apply: print(f"Done: {ok} undone, {fail} failed{f', {skipped} skipped (changed again since)' if skipped else ''}.")
    return 1 if fail else (2 if skipped else 0)  # F241 (parallel review round 3): an undo that wrote nothing showed a green 'ok'


if __name__ == "__main__":
    sys.exit(main() or 0)
