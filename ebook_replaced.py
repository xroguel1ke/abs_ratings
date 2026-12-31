"""F1131 (2026-12-23): the chain replaces wrong e-book files by itself (orders 'ebook_wrong_file' in review.json, its answer in redownload_status.json: searching / replaced / failed / skipped).
Already there: a changed file is read again by ebook_content.py, its order and review entry go, and the book is done like a new one (its state went with the order).
Missing was: ABS does not notice every new file by itself (one item scan); values ABS had taken from the WRONG file stay, as every step only fills empty fields; the Hardcover book found with
them; the cover of the wrong book; a second wrong file looked like the old order ('since').
What the chain gave up on ('failed', 'replaced' with a newer order or one that still stands) is shown by the review page itself (webui/core.chain_split, F1118 / F1120): no entry here. State ebook_replaced.json: orders {key: file at the order}, done {key: ts}."""
import logging, os, re, time
from empty_entries import last_writes

FILE, SOURCE = 'ebook_replaced.json', 'ebook_replaced1131'
FROM_FILE = ('ebook_opf731', 'ebook_moved803', 'ebook_fix837', 'reapply:')   # writes that carry a file's value on: no witness for it
MAX_LOOK, SCANS = 20, 3
RE_DC = re.compile(r'(?is)<dc:(\w+)[^>]*>(.*?)</dc:\1>')


class Replaced:
    """One run of ebook_meta.run_task. begin() before the text check -> the books that have to be done once more; end() with the orders of this run."""
    def __init__(self, A, E, all_, text, state, dry):
        self.A, self.E, self.all, self.text, self.state, self.dry = A, E, all_, text, state, dry or A.DRY_RUN; self.path = os.path.join(A.SCRIPT_DIR, FILE)
        d = A.rw_json(self.path, track=False) or {}; self.st = {'orders': {}, 'done': {}, 'scans': {}, **(d if isinstance(d, dict) else {})}
        s = A.rw_json(A.REDOWNLOAD_STATUS_FILE, track=False) or {}; self.items = {f"{l}_{i['id']}": (l, i) for l, i in all_}
        self.status = {k: v for k, v in (s if isinstance(s, dict) else {}).items() if isinstance(v, dict) and k.split('_', 1)[0] in A.EBOOK_LIBRARY_IDS}; self.fresh = set()

    def begin(self):
        out = []
        if self.dry: return out
        old = self.old = self.A.rw_json(self.A.EBOOK_FAULTS_FILE, track=False) or {}; n = 0
        for k, v in self.status.items():
            ts = str(v.get('ts') or '')
            if v.get('status') != 'replaced' or self.st['done'].get(k) == ts: continue
            k2 = k if k in self.items else next((x for x, (_, i) in self.items.items() if (p := (self.st['orders'].get(k) or {}).get('path') or (old.get(k) or {}).get('path')) and i.get('path') == p), None)   # the new file came as a new entry
            if not k2: continue   # not in ABS yet
            if n >= MAX_LOOK: logging.info(f'   📕 more than {MAX_LOOK} replaced e-book files: the others next run'); break
            n += 1
            try:
                if (x := self.one(k, k2, ts)) is not None: self.st['done'][k] = ts; self.st['scans'].pop(k, None); self.st['orders'].pop(k, None); out += x
            except Exception as e: logging.warning(f"   📕 Replaced file of {k2} not looked at ({type(e).__name__}: {e}) - again next run")
        return out

    def one(self, k, k2, ts):
        """-> [(library, item)] to do like a new book, [] = nothing to do, None = not settled yet."""
        A, E, T = self.A, self.E, self.text; l, it = self.items[k2]; o = self.st['orders'].get(k) or {}; t = A._plain_text(str(it['media']['metadata'].get('title') or ''))
        changed = lambda: k2 != k or T.file(it) not in (None, o.get('p')) if o.get('p') else k2 != k or T.sig(it) != (T.books.get(k2) or {}).get('s') or (T.books.get(k2) or {}).get('v') not in ('wrong', 'unreadable')
        if not changed():
            c = self.st['scans'].get(k) or [ts, 0]; c = c if c[0] == ts else [ts, 0]
            if c[1] < SCANS:
                __import__('one_write').flush(A, 'before a scan', only={it['id']}); r = A.abs_session.post(f"{A.ABS_URL}/api/items/{it['id']}/scan", timeout=300); self.st['scans'][k] = [ts, c[1] + 1]
                if r.status_code == 200: it.clear(); it.update(next(i for i in E.items(l) if i['id'] == k2.split('_', 1)[1]))   # all_ holds the same object
            if not changed(): return None
        check = self.mode() and k2 in T.items   # an EPUB
        was = self.was_wrong(k, k2, it, o)
        if check:
            for x in ('s', 'p'): (T.books.get(k2) or {}).pop(x, None)   # also when an earlier run has read it already: what it says about this book is needed now
            T.look(k2)
        e = (T.books.get(k2) or {}) if check else {}
        if e.get('f') and 'v' not in e: return None   # ABS does not deliver it: tomorrow
        if e.get('v') == 'wrong': self.fresh.add(k2); logging.info(f"   📕 '{t}': the replaced file is another book again"); return []
        if e.get('v') == 'unreadable': return []   # stands on the review list
        if not was: logging.info(f"   📕 '{t}': the chain has replaced the file by another copy of the same book - its values stay"); return []
        logging.info(f"   📕 '{t}': the chain has replaced the file - looked at once more like a new book"); self.renew(k2, l, it); return [(l, it)]

    def was_wrong(self, k, k2, it, o):
        """Did the file that was replaced hold another book? Only then are values of it suspect. Not without an order of ours (the chain found a better copy), nor when today's rule takes the finding back."""
        T = self.text; e = T.books.get(k) or T.books.get(k2) or {}
        if e.get('v') == 'wrong' and e.get('dg') and k2 in T.items:
            import ebook_content as C
            a, b = str(e.get('m')).split(':'), C.meta_sig(T.book(k2)).split(':')
            if a[0] != b[0] or a == b: return True   # other data than then (perhaps of the wrong file): no second opinion
            try: return C.judge(C.unpack(e['dg']), T.book(k2), T.library())['v'] == 'wrong'
            except Exception: return False
        return bool(o.get('wrong') or k in self.old or T.tries.get(it.get('path') or k2))

    @staticmethod
    def mode(): import ebook_content as C; return C.MODE != 'off'

    def renew(self, k, l, it):
        """What came with the wrong file goes: values, the Hardcover book, the picture. Yours, locked and searched values stay."""
        A, E, iid = self.A, self.E, it['id']; f = E.full(iid); m, media = f['media']['metadata'], f['media']; import abs_series as S
        locks = S.expand_locks({t.strip() for t in media.get('tags') or [] if isinstance(t, str)}); self.state.pop(iid, None)
        if 'lock_all' in locks or (A.OVERRIDES.get(k) or {}).get('ignore'): return
        if not (A.OVERRIDES.get(k) or {}).get('hardcover') and A.HC_CACHE.pop(k, None): E._HC_POP760.add(k)
        last, opf = last_writes(A, k), E.read_opf731(iid); up = self.stale(k, it, m, last, opf, locks) if opf else {}
        if up and A.abs_update(iid, k, m.get('title'), up, m, SOURCE):
            logging.info(f"   📕 '{m.get('title')}': {', '.join(sorted(up))} came with the wrong file")
            it['media']['metadata'].update({a: b for a, b in up.items()})
        src = str((last.get('cover') or [{}])[-1].get('source') or '')
        if {'lock_cover'} & locks or src.startswith(('manual', 'applied:', 'review', 'book_page', E.COVER_SOURCE742)) or not E.shown_cover857(media): return
        cur, own = E._abs_cover763(iid), E._file_cover763(iid)
        if cur and not (own and E.same_picture763(cur, own)):   # not the picture of the new file: cover_check763 takes the file's own or searches one
            E._COVERLIST763['d'][k] = {'code': 'WRONG', 'why': 'the picture may belong to the file that was replaced'}; E._COVERLIST763['changed'] = True

    def stale(self, k, it, m, last, opf, locks):
        """{field: the new file's value or empty} for the values that came from a file and are not the new one's."""
        A, E = self.A, self.E; dc = {}
        for n, v in RE_DC.findall(opf): dc.setdefault(n.lower(), []).append(A._plain_text(v).strip())
        o = E.parse_opf731(opf); up = {}; tw = E._AUDIO_BY750.get(('__folder__', E.folder_key739(it.get('path')))); tw = ((tw[1].get('media') or {}).get('metadata') or {}) if tw else {}; seen = self.text.found.get(k) or {}; man = A.MANUAL_FIELDS.get(k) or {}; year = next((y.group() for v in dc.get('date', []) if (y := re.search(r'\b(?:1[5-9]|20)\d\d\b', v))), '')
        free = lambda f: f not in man and not A.yours981(k, f, m.get(f)) and not (f == 'publishedYear' and A.user_year666(k, m.get(f), False)) and f'lock_{f}' not in locks and 'lock_metadata' not in locks and not (f == 'publishedYear' and 'lock_year' in locks) and not (f == 'subtitle' and 'lock_title' in locks) and not (tw.get(f) and A.listing_value(f, tw[f]) == A.listing_value(f, m.get(f)))   # the audiobook has it too
        ours = lambda f: (w := last.get(f)) and not str(w[-1].get('source')).startswith(FROM_FILE) and A.listing_value(f, w[-1].get('new')) == A.listing_value(f, m.get(f))
        for f, new in (('isbn', o.get('isbn') or ''), ('publishedYear', year), ('publisher', (dc.get('publisher') or [''])[0]), ('subtitle', '')):
            if m.get(f) and free(f) and not ours(f) and not (f == 'isbn' and seen.get('isbn')) and A.listing_value(f, m[f]) != A.listing_value(f, new): up[f] = new   # like a new book: the file's own value, the steps look for a better one
        txt = lambda v: A._plain_text(A.strip_rating_block(str(v or ''))).strip(); cur = txt(m.get('description'))
        found = any(txt(w.get('new')) == cur != txt(w.get('old')) and not str(w.get('source')).startswith(FROM_FILE) for w in last.get('description', []))   # a write of ours brought this text (not only the ratings above it)
        if cur and free('description') and not found and txt(o.get('description')) != cur and txt(tw.get('description')) != cur and not seen.get('names'):   # names: the new file speaks of its people and places
            d = o.get('description') if E.desc_ok755(o.get('description') or '', m.get('language')) else ''
            up['description'] = A.build_description(d, {}, {a: b for a, b in A.parse_rating_block(m.get('description') or '').items() if a == 'Goodreads'})
        return up

    def end(self, orders, now_iso):
        """Orders of this run: the file each one was given for, a new date for a new wrong file (the review page then shows it: the chain is through with it)."""
        A = self.A
        if self.dry: return
        for k, v in orders.items():
            i = self.items[k][1] if k in self.items else {}
            if k in self.fresh: v['since'] = now_iso
            if k not in self.st['orders'] and i: self.st['orders'][k] = {'wrong': True, 'p': (self.text.books.get(k) or {}).get('p') or self.text.file(i), 'path': i.get('path')}
        back = lambda k, v: v.get('p') and (self.text.books.get(k) or {}).get('p') == v['p']   # the same file and no order any more: it was a false one
        self.st['orders'] = {k: v for k, v in self.st['orders'].items() if k in orders or not back(k, v) and (self.status.get(k) or {}).get('status') in ('searching', 'replaced') and self.st['done'].get(k) != str(self.status[k].get('ts') or '')}
        self.st['done'] = {k: v for k, v in self.st['done'].items() if k in self.status}; self.st['scans'] = {k: v for k, v in self.st['scans'].items() if k in self.status}
        A.rw_json(self.path, self.st)
