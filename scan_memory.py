"""F3563 / F3564 (2026-12-31): what a scan of Audiobookshelf takes back.

Audiobookshelf reads a book again as soon as one file in its folder has changed (269 audiobooks on 2026-12-31, their e-books had moved). Then its own `metadata.json`
(folder metadata/items/<id>) counts, and that file is not always what the book shows:
 - A renamed series: PATCH /api/series/<id> changes the series only, the file of every book in it keeps the old name ('Murderbot Diaries' for 'The Murderbot Diaries').
 - A field we emptied stands there as null, and null does not count: the tag of the audio file comes back ('Pendragon, Book 9').
F3563 takes the first cause away (`anew3563` after every rename), F3564 brings both back at the start of a run (`restore3564`)."""
import base64, datetime, json, logging, os, re, time

EMPTY3563 = ('publishedDate', 'subtitle', 'isbn', 'publisher', 'asin', 'language', 'description')  # publishedDate first: nobody writes it


def write_anew3563(sess, url, iid, item=None):
    """F3563: Audiobookshelf writes the metadata.json of a book only with a change. An empty field sent as '' instead of null (or null instead of '') counts as one and stays empty: one request, no scan, no value changed.
    -> (updatedAt before, time after) or None (no field is empty / not taken)."""
    it = item or sess.get(f"{url}/api/items/{iid}", params={'expanded': 1}, timeout=60).json(); m = (it.get('media') or {}).get('metadata') or {}
    f = next((f for f in EMPTY3563 if f in m and not m[f]), None)
    if f is None: return None
    r = sess.patch(f"{url}/api/items/{iid}/media", json={'metadata': {f: '' if m[f] is None else None}}, timeout=60)
    return (it.get('updatedAt') or 0, int(time.time() * 1000) + 1000) if r.status_code == 200 and (r.json() or {}).get('updated') else None


OWN3571 = 'metadata_json3571.json'  # {item key: [updatedAt before our writing, time after it]}


def own3571(A, done=None):
    """F3571: the times of our own writings of a metadata.json. They change no value, so the journal has no line; without them the next run took the new stamp for a change of yours and kept what a scan had brought back. Two in a row: the first stamp counts. Kept for 60 days."""
    p = os.path.join(A.SCRIPT_DIR, OWN3571); d = A.rw_json(p, track=False); d = d if isinstance(d, dict) else {}
    if done:
        for k, (a, b) in done.items():
            o = d.get(k); d[k] = [o[0] if isinstance(o, list) and o[0] < a <= o[1] else a, b]
        A.rw_json(p, {k: v for k, v in d.items() if v[1] > (time.time() - 60 * 86400) * 1000})
    return d


def before3571(A, key, up):
    """The stamp the book had before our own writing of its metadata.json, or the stamp itself: somebody wrote after us, or we never did."""
    w = own3571(A).get(key); return float(w[0]) if isinstance(w, list) and len(w) == 2 and w[0] < up <= w[1] else up


def anew3563(A, keys):
    """F3563: the books [(library, item id)] of a series that was just renamed, each once. The new stamp is ours: no change of yours, no reason to look at the cover again."""
    done, own, no = {}, {}, 0
    for lid, iid in dict.fromkeys(keys):
        try: w = write_anew3563(A.abs_session, A.ABS_URL, iid)
        except Exception as e: w = None; logging.debug(f"metadata.json of {iid}: {type(e).__name__}")
        if not w: no += 1; continue
        done[iid] = w; k = f'{lid}_{iid}'; own[k] = w
        with A.IO_LOCK:
            A.OUR_WRITTEN.add(k)
            if A._JOURNAL_LAST: A._JOURNAL_LAST[(k, 'wrote3540')] = {'ts': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')}
    if done: own3571(A, own); A._stamps1626(done)
    if done or no: logging.info(f"   📚 Renamed series: metadata.json written again for {len(done)} book(s)" + (f", not for {no} (the old name comes back when Audiobookshelf reads the book again; the next run corrects it)" if no else ''))
    return len(done)


def of_series3563(sess, url, lib, sid):
    """F3563: the ids of the books of one series (abs_undo.py: it renames back, too)."""
    f = __import__('urllib.parse').parse.quote(base64.b64encode(str(sid).encode()).decode(), safe='')
    r = sess.get(f"{url}/api/libraries/{lib}/items?filter=series.{f}&limit=0", timeout=120)
    return [i['id'] for i in r.json().get('results') or []] if r.status_code == 200 else []


class Names3564:
    """The names a series had before our renames: the journal (undone ones do not count) and series_aliases.json."""
    def __init__(self, A): self.A, self.by = A, {}
    def note(self, e, undone):
        if e.get('field') != 'series_name' or e.get('dry_run') or not e.get('lib') or f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in undone: return
        self.by.setdefault(e['lib'], {})[str(e.get('old') or '').strip().lower()] = str(e.get('new') or '').strip()
    def became(self, lib, name):
        """All names the series had after this one, in lower case, itself included."""
        out, todo = set(), [str(name or '').strip()]
        while todo:
            n = todo.pop()
            if not n or n.lower() in out: continue
            out.add(n.lower()); todo += [x for x in (self.by.get(lib, {}).get(n.lower()), self.A.alias862(lib, n)) if x]
        return out
    def old(self, lib, now, kept):
        """now / kept: [(name, number)]: the same rows with the same numbers, only under names that we have replaced since."""
        left = [(n.strip().lower(), str(q or '')) for n, q in kept if n]; rows = [(n, str(q or '')) for n, q in now if n]
        if not rows or len(rows) != len(left): return False
        for n, q in rows:
            w = self.became(lib, n); hit = next((x for x in left if x[1] == q and x[0] in w), None)
            if hit is None: return False
            left.remove(hit)
        return True


KEPT3564 = 'audiobook_snapshot.json'  # {item key: {'t': time, 's': size, 'm': {field of the listing: value}}}
FIELDS3564 = {'title': 'title', 'subtitle': 'subtitle', 'authorName': 'authors', 'seriesName': 'series', 'narratorName': 'narrators', 'genres': 'genres', 'language': 'language', 'isbn': 'isbn', 'asin': 'asin', 'publisher': 'publisher'}  # field of the listing: of the journal / the ABS API. Not the year: ABS shows the recording's, the journal holds the book's (F1990)


def shown3564(f, v):
    """A value of the journal in the form of the listing."""
    if f in ('authors', 'series', 'narrators') and isinstance(v, list): return ', '.join((str(x.get('name')) + (f" #{x['sequence']}" if f == 'series' and x.get('sequence') not in (None, '') else '')) if isinstance(x, dict) else str(x) for x in v)
    return v


def journal3564(A, keys):
    """-> ({(key, field of the journal): [(time, before, now, source)]} without undone writes, {(key, field): [undone value]}, Names3564). One pass, only when a book differs."""
    rows, back, names, undone, want = {}, {}, Names3564(A), A._undone_ids(), {k.encode() for k in keys}
    try: h = open(A.CHANGES_FILE, 'rb')
    except OSError: return rows, back, names
    with h:
        for l in __import__('abs_series').steps357(h):
            k = re.search(rb'"key": "([^"]*)"', l); ser = b'"series_name"' in l
            if not ser and (not k or k.group(1) not in want): continue
            try: e = json.loads(l.decode('utf-8', 'replace'))
            except ValueError: continue
            if not isinstance(e, dict) or e.get('dry_run'): continue
            if ser: names.note(e, undone); continue
            f = (e.get('key'), e.get('field')); v = [shown3564(f[1], e.get(x)) for x in ('old', 'new')]
            if f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in undone: back.setdefault(f, []).append(v[1]); continue
            rows.setdefault(f, []).append((str(e.get('ts') or ''), *v, str(e.get('source') or '')))
    return rows, back, names


def restore3564(A, E, libs, st):
    """F3564: at the start of every run, before anything reads an audiobook: the listing against the state kept at the start of the last run and what we wrote since.
    Written back is only what a scan has changed (lastScan is later than the kept state, nobody wrote after it) AND what is proven to be an old value of ours:
     - the same series under a name we have replaced (`Names3564`),
     - a field we had emptied that shows the very text we took out of it,
    Everything else stays and is logged: a full value ABS has in its metadata.json since our write, so an older one there is a person's (F3571). A field you locked or took back stays as it is. -> books written back"""
    p = os.path.join(A.SCRIPT_DIR, KEPT3564); snap = A.rw_json(p, track=False) or {}; snap = snap if isinstance(snap, dict) else {}; n = 0
    now = time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime(time.time() - 60)); plain = lambda f, v: E._plain803('genres' if f == 'genres' else f, v); its = {}
    for lid in dict.fromkeys(libs):
        r = A.abs_session.get(f"{A.ABS_URL}/api/libraries/{lid}/items", params={'limit': 0}, timeout=600)  # not items(): that one notes the new books of a listing
        if r.status_code != 200: continue
        rows = r.json().get('results') or []; its.update({f"{lid}_{i['id']}": i for i in rows}); ids = {f"{lid}_{i['id']}" for i in rows}
        if rows: snap = {k: v for k, v in snap.items() if not k.startswith(lid + '_') or k in ids}
    cur = {k: {f: m.get(f) for f in FIELDS3564 if f in m} for k, i in its.items() for m in [(i.get('media') or {}).get('metadata') or {}]}
    odd = {k for k, c in cur.items() if k in snap and any(f in c and plain(f, c[f]) != plain(f, v) for f, v in (snap[k].get('m') or {}).items())}
    A.journal_last('', ''); api = {v: f for f, v in FIELDS3564.items()}  # a value we wrote after the kept state and the scan took back: the book shows the kept value again
    for (k, f), e in [x for x in A._JOURNAL_LAST.items() if isinstance(x[0], tuple) and x[0][1] in api and x[0][0] in snap and x[0][0] in cur]:
        if api[f] in cur[k] and str(e.get('ts') or '') >= str(snap[k].get('t') or '') and plain(api[f], shown3564(f, e.get('new'))) != plain(api[f], cur[k][api[f]]): odd.add(k)
    J, back, names = journal3564(A, odd) if odd else ({}, {}, None); wait = set()
    for k in sorted(odd):
        o, c, it, lid = snap[k], cur[k], its[k], k.split('_', 1)[0]; want = {}; since = str(o.get('t') or ''); held = (E.lib_series_names732(lid) or set()) | {x.lower() for x in (*(A.SERIES_ALIASES.get(lid) or {}), *names.by.get(lid, {}))}
        split = lambda v: A.split_series_name(v or '', held); tags = __import__('abs_series').expand_locks({t.strip() for t in (it.get('media') or {}).get('tags') or [] if isinstance(t, str)})
        for f, v in (o.get('m') or {}).items():
            if f not in c or f not in FIELDS3564 or E._locked837(FIELDS3564[f], tags): continue
            own = [x for x in J.get((k, FIELDS3564[f]), ()) if x[0] >= since]
            if own:
                if 'undo' in own[-1][3] or E._locked837(f, tags): continue
                v = own[-1][2]
            if plain(f, v) != plain(f, c[f]) and plain(f, v) not in {plain(f, x) for x in back.get((k, FIELDS3564[f]), ())}: want[f] = v
        if 'seriesName' in want and names.old(lid, split(want['seriesName']), split(c['seriesName'])): want.pop('seriesName')  # the kept state is from before a rename
        if not want: continue
        try: full = E.full(it['id'])
        except Exception as e: logging.warning(f"   🎧 '{c.get('title')}': not read ({type(e).__name__}) - again next run"); wait.add(k); continue
        try: at = datetime.datetime.fromisoformat(since).timestamp() * 1000
        except ValueError: at = 0
        if not float(full.get('lastScan') or 0) > at or E.touched3540(k, full): continue  # nobody's scan: a change on the web page or by the chain
        up, open_ = {}, []
        for f, v in want.items():
            olds = {str(plain(f, x[1])) for x in J.get((k, FIELDS3564[f]), ()) if x[1] not in (None, '', [])}; was = str(plain(f, c[f])) in olds
            if f == 'seriesName' and names.old(lid, split(c[f]), split(v)) or was and not v and f not in ('asin', 'narratorName'): up[f] = v
            else: open_.append(f)
        if open_: st['scan_open'] = st.get('scan_open', 0) + 1; logging.info(f"   🎧 '{c.get('title')}': read again by Audiobookshelf; not proven to be an old value, so not written back: " + ', '.join(f"{f} '{str(c[f] or '')[:40]}' (was '{str(o['m'].get(f) or '')[:40]}')" for f in open_))
        if not up: continue
        md = full['media']['metadata']; new = {}
        for f, v in up.items():
            if f == 'seriesName': new['series'] = [{'name': n_, 'sequence': q_ or None} for n_, q_ in split(v)]
            elif f == 'authorName': new['authors'] = [{'name': x} for x in str(v or '').split(', ') if x]
            elif f == 'narratorName': new['narrators'] = [x for x in str(v or '').split(', ') if x]
            else: new[f] = v if v is not None else ([] if f == 'genres' else '')
        try: ok = A.abs_update(it['id'], k, c.get('title'), new, md, 'ebook_moved803')
        except Exception as e: ok = False; logging.warning(f"   🎧 '{c.get('title')}': not written back ({type(e).__name__}: {e})")
        if ok: n += 1; c.update(up)
        else:
            t = o['no'] = [*(o.get('no') or []), A.RUN_ID][-3:]
            if len(set(t)) < 3: wait.add(k)
            else: logging.warning(f"   🎧 '{c.get('title')}' ({k[37:45]}): Audiobookshelf did not take the values back in three runs - given up: {', '.join(sorted(up))}")
    for k, c in cur.items():
        if k not in wait: snap[k] = {'t': now, 's': its[k].get('size'), 'm': c}
    if n: st['scan_restored'] = n; logging.info(f"   🎧 {n} audiobook(s) had old values after Audiobookshelf read them again: written back")
    if its and not A.DRY_RUN: A.rw_json(p, snap)
    return n
