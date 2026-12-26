"""F1570 (2026-12-25): new rules reach the finished audiobooks by themselves, as F1565 does it for the e-books.
'The Big Mysteries of Human Evolution' (authors 'Elen Feuerriegel, The Great Courses'): F1430 knew since the 24th that a lecture brand writes no book, but it sits inside the book step, and a finished book's next turn there is up to
REFRESH_DAYS (90) away. After a program change (ebook_meta.program1291) the rules of the book step that ask nobody look at every finished audiobook once more, newest first, SECS1570 seconds per run, noted book by book.
F2288 (2026-12-26): the title and label rules at the end of the book step (own_title810, label_sub810, tail_label2234, imprint_sub2011) belong to them; 'Pinquickle's Folly' kept its label because they stood in the book step only.
What is NOT here: the rules that see every book in every full run anyway (abs_series.run, main_fields.run, the passes at the end of ebook_meta.run_task), the rules for the first look at a raw file (new_book / recent_ in process_queue:
they take the file's values for junk, a finished book has better ones), and what needs an answer of Hardcover, Audible or a shop.
A new rule of the book step for title, subtitle, authors, narrators, series or publisher that needs no request: into the function a rule below calls, or as one more function in RULES."""
import logging, os, time

SECS1570 = 120            # a run over the library spends at most so long on it; the rest follows in the next ones
STATE1570 = 'audio_rules1570.json'  # {library_item: fingerprint of the program that judged it last, [fingerprint, n] = it failed n times}
SOURCE1570 = 'audio_rules1570'
FIELDS = ('title', 'subtitle', 'authors', 'narrators', 'series', 'publisher')


class Book:
    """One audiobook as the rules see it: m = title, subtitle, authors, narrators (names), series [(name, number)]; aud = the stored facts of its own Audible product, {} unless the book step has confirmed it."""
    def __init__(self, A, lib, it, md, tags=None):
        Q, E = __import__('abs_series'), __import__('ebook_meta'); self.A, self.it, self.lib, self.key, self.md = A, it, lib, f"{lib}_{it['id']}", md
        names = lambda f, joined: [str((x.get('name') if isinstance(x, dict) else x) or '').strip() for x in md[f]] if isinstance(md.get(f), list) else joined
        self.m = {'title': str(md.get('title') or ''), 'subtitle': str(md.get('subtitle') or ''), 'publisher': str(md.get('publisher') or ''), 'authors': names('authors', E.author_list732(md.get('authorName'))),
                  'narrators': names('narrators', [n for n in str(md.get('narratorName') or '').split(', ') if n]),
                  'series': [(s.get('name'), str(s.get('sequence') or '')) for s in md['series'] if s.get('name')] if isinstance(md.get('series'), list) else [(n, str(q or '')) for n, q in A.split_series_name(md.get('seriesName') or '', E.lib_series_names732(lib)) if n]}
        self.tags = Q.expand_locks({t.strip() for t in (tags if tags is not None else (it.get('media') or {}).get('tags')) or [] if isinstance(t, str)})
        a, r = (A.SOURCE_STATE.get(self.key) or {}).get('aud') or {}, A.RESULTS.get(self.key) or {}; self.aud = a if r.get('status') == 'ok' and a.get('asin') and a.get('asin') == md.get('asin') else {}
        self.pub = str((((r.get('compare') or {}).get('Verlag') or ['', ''])[1:2] or [''])[0] or '') if self.aud and r.get('asin') == a['asin'] else ''  # Audible's publisher of exactly this product
        self.recent = 0 < float(it.get('addedAt') or 0) >= (time.time() - A.NEW_BOOK_DAYS * 86400) * 1000
        self.dur = (it.get('media') or {}).get('duration'); self.lang = A.map_language(md.get('language')) if md.get('language') else None
        self.same = bool(self.aud) and A.same_recording(self.dur, self.m['narrators'], self.aud)  # runtime to 2 minutes and a common narrator

    def held(self, f):
        """A lock, a value you gave."""
        return self.A.held1430(self.key, f, self.tags, [{'name': n} for n in self.m[f]] if f == 'authors' else [{'name': n, 'sequence': q} for n, q in self.m[f]] if f == 'series' else self.m[f])

    def ser(self): return [{'name': n, 'sequence': q} for n, q in self.m['series']]


def title(b):
    """F412 '08.5 - Amongst the Fallen', F800 'Conn Iggulden - Emperor - 4 The Gods Of War', F604 broken quotes: judged against the book's own folder."""
    Q, A, t = __import__('abs_series'), b.A, b.m['title']
    if (p := A.folder_prefix_title(t, b.it)) and '-' not in p[1]: return {'title': p[0]}, 'number prefix of the book folder'  # a range ('01-09 - ...') is a number of the series as well: the book step
    if n := Q.folder_title800(t, b.it.get('path'), b.m['authors'], b.ser(), b.md.get('language')): return {'title': n}, "file junk around the folder's title"
    if (n := Q.fix_quotes604(t)) != t: return {'title': n}, 'broken quotes'
    if not b.held('subtitle') and (n := Q.own_title810(t, b.ser(), b.lang, b.aud.get('title_raw'), ((A.HC_CACHE.get(b.key) or {}).get('t'),), A.world2190(b.lib, b.key, t))): return {'title': n}, 'own series name'  # F2288


def subtitle(b):
    """The cleaner of the book step (own series label, foreign text, kind of book): 'A GMA Book Club Pick (A Novel)'. 'An Apocalypse Parenting Standalone' stays: that the book stands outside the count is more than the series' name says. 'A Very Short Introduction' names its collection and
    stays (F659). An empty one takes Audible's tagline / sub-series label when the other volumes carry theirs (F586, F594, F607: 'A LitRPG Adventure' on 'Dual Class 2'). What says nothing gives way to the subtitle of the stored Hardcover title, if it has one (F973)."""
    Q, A, s = __import__('abs_series'), b.A, b.m['subtitle']
    if b.held('title') or A.RE_VSI_SUB659.fullmatch(s) or A.RE_STANDALONE1571.fullmatch(s.strip()): return
    if not s.strip():
        t, sub, own, ser = b.aud.get('title_raw'), b.aud.get('subtitle_raw'), (b.aud.get('meta_raw') or {}).get('series'), b.ser()
        n = b.aud and (b.same and A.genre_tagline586(b.lib, b.key, ser, b.m['title'], t, sub, b.lang) or A.subseries_label594(b.lib, b.key, ser, b.m['title'], t, sub, own) or A.subseries_label607(b.lib, b.key, ser, sub, own))
        return ({'subtitle': n}, "Audible's, like the series' other volumes") if n and not A.sub_dropped672(b.key, n) else None
    # F2288: the label rules at the end of the book step ('The Buccaneers' on 'Pinquickle's Folly', DemonWars: The Buccaneers #1), as there only while the book is new: an older one had its subtitle for months in front of your eyes, and 'Kingsbridge' alone does not say label or tagline
    if b.recent and (Q.label_sub810(s, b.ser()) or Q.tail_label2234(s, b.ser(), b.m['title']) or Q.imprint_sub2011(s, b.ser(), b.m['publisher'])): return {'subtitle': ''}, 'only the own series label'
    n = Q.clean_series_label_subtitle(s, b.ser(), b.lang) or ''
    n = '' if A.RE_GENERIC_SUBTITLE.fullmatch(n.strip()) else Q.tagline_case609(Q.fix_quotes604(n))
    if n == s: return
    if not n: n = __import__('main_fields').stored_subtitle(A, b.key, b.it, {**b.md, 'authorName': ', '.join(b.m['authors'])}, b.m['title'], b.m['series'])
    return {'subtitle': n}, 'series label / kind of book / spelling'


def publisher(b):
    """F1585: the publisher of its own recording at Audible, not the one of the file's tags ('Doss About Publishing' on 'Antimatter Blues')."""
    MF, A, m = __import__('main_fields'), b.A, b.m
    if not b.pub or not m['publisher'].strip() or not MF.own_recording1585(A, b.dur, m['narrators'], b.aud): return
    n = MF.audible_publisher1585(A, b.key, m['publisher'], b.pub, [*m['authors'], *(b.aud.get('authors_raw') or [])], b.lang, m['narrators'])
    if n and not A.publisher_none981(n, {**b.md, **{f: m[f] for f in ('title', 'authors', 'narrators')}, 'series': b.ser()}): return {'publisher': n}, "Audible's, for this very recording"


def nobody(b):
    """F1430 / F1432: a credit that names nobody ('The Great Courses', 'NLS BARD Program') goes, the folder's names stand in when nobody is left. Only while such a credit is there - all else of people1430 is for raw files."""
    FR, A, a, n = __import__('first_run'), b.A, b.m['authors'], b.m['narrators']; p = [x for x in str(b.it.get('relPath') or '').replace('\\', '/').strip('/').split('/') if x.strip()]
    if len(p) < 2 or not (any(map(FR.nobody1430, a)) or any(FR.nobody1430(x, True) for x in n)): return
    ft = A.re.sub(r'\s*\{[^{}]*\}', '', A.re.sub(r'^\d+(?:[.-]\d+)*\s+-\s+', '', p[-1])).strip()
    a_, n_, why = FR.people1430(a, n, p[0], A.folder_narrators(b.it), b.m['title'], [*(x for x, _ in b.m['series']), *p[1:-1]], (), ft)
    if n_ and b.md.get('asin') and not a_ and not any(FR.nobody1430(x, True) for x in n): n_ = None  # 'read by the author' and an ASIN: its product says who reads (first_people1430)
    return {**({'authors': a_} if a_ else {}), **({'narrators': n_} if n_ else {})}, '; '.join(why)


def typo2284(b, names):
    """F2284: Audible's spelling was found to be the typo (author_typo1403 on 2026-12-24: 'Phill Kelly' -> 'Phil Kelly' on 'War of Secrets'); a folder named after that typo is no second witness."""
    e = b.A.journal_last(b.key, 'authors') or {}
    return e.get('source') == 'author_typo1403' and [x.get('name') if isinstance(x, dict) else x for x in e.get('old') or []] == list(names)


def authors(b):
    """F656 a contributor id / an HTML entity in the name; F167 'Cressida Cowell/David Tennant'; F621 'Nora Roberst' where Audible's product and the folder agree; F659 the publisher beside a real author."""
    A, a = b.A, b.m['authors']; aud = b.aud.get('authors_raw') or []
    if not a: return
    n = [x for y in a for x in A.credit_names656(y) if x]
    if (n := list(dict.fromkeys(n))) != a and n: return {'authors': n}, 'a contributor id / an HTML entity in the name'
    if aud and (n := A.joined_authors_split(a, [x for x in aud if not __import__('abs_series').is_role_credit(x)], [*b.m['narrators'], *(b.aud.get('narrators_raw') or [])])): return {'authors': n}, 'names joined in one field'
    if aud and (n := A.audible_author_spelling(a, aud, str(b.it.get('relPath') or '').replace('\\', '/').split('/')[0])) and not typo2284(b, n): return {'authors': n}, "Audible's spelling, the author folder agrees"
    if (n := [x for x in a if not A.publisher_credit(x, b.m['publisher'])]) and n != a: return {'authors': n}, 'the publisher is no author'


def slip2578(A, name, author):
    """'Robert Lous Stevensob' / 'Robert Louis Stevenson': word for word the author, at most one slip in each. Two real names a letter apart ('Stephen' / 'Steven King', 'Jon' / 'John Smith') and a middle initial more are none."""
    from abs_series import one_slip909, two_names909
    a, b = ([w for w in A.re.split(r'[^a-z]+', A.fold_accents_s(str(x or '')).lower()) if w] for x in (name, author)); d = [(x, y) for x, y in zip(a, b) if x != y]
    return len(a) == len(b) > 1 and bool(d) and len(d) < len(a) + (len(a) > 2) and all(min(len(x), len(y)) > 3 and one_slip909(x, y) for x, y in d) and not (len(d) == 1 and two_names909(*d[0]))


def no_reader2578(A, key, item, names, authors, md, aud=(), dur=None):
    """F2578 ('Catriona' by Robert Louis Stevenson, read by 'Robert Lous Stevensob', out of the file): the author's name with a typing error, or an author who lived before audiobooks were made (born by 1860, or the book is from before 1891), is no narrator
    unless a source says he reads: Audible's product, a narrator at Hardcover, the announcement in the recording. The right spelling of a later author stays, and so does every book whose ASIN has not answered here. -> the names that go"""
    k = A.name_key; au = [a for a in authors or [] if a]; out = []
    for n in names or []:
        a = next((x for x in au if k(x) == k(n)), None); t = a is None and next((x for x in au if slip2578(A, n, x)), None)
        if not a and (not t or A.READ1471.get(k(n), 0) > 1): continue  # a narrator of other books is a person of his own
        y = str((md or {}).get('publishedYear') or ''); born = __import__('author_sources').births2447().get(A.re.sub(r'[\W_]+', '', str(a or t)).casefold()) or 9999
        if a and not (born <= 1860 or y.isdigit() and 0 < int(y) <= 1890): continue
        said = [*(aud or []), *(((c or {}).get('author') or {}).get('name') for c in hc2578(A, key, md) if 'narrat' in str((c or {}).get('contribution') or '').lower())]
        if (md or {}).get('asin') and not aud or any(x and (k(x) in (k(n), k(a or t)) or A.same_person_name(x, a or t)) for x in said): continue
        SN = __import__('spoken_narrators'); e = SN.read(A).get(item) or {}; text = f"{e.get('intro') or ''} {e.get('credits') or ''}"
        if key in SN.SET or any(SN.nearly(A, h, a or t) for h in e.get('heard') or [] if isinstance(h, str)) or any(SN.RE_AUTHOR.match(text, m.end()) for m in SN.RE_CREDIT.finditer(text)): continue
        out.append(n)
    return out


def readers2579(A, key, item, names, md):
    """F2579: may these names be the readers here? The ONE question of every step that writes the field by itself ('Catriona' 2026-12-26: F2578 took 'Robert Lous Stevensob' away, seven minutes later file_narrator873 wrote him back from the file's name).
    `abs_update` asks it for all of them. md: the book as it will be ({authors, asin, publishedYear ...}). -> the names that may stand"""
    au = [a.get('name') if isinstance(a, dict) else a for a in (md or {}).get('authors') or []] or [a.strip() for a in str((md or {}).get('authorName') or '').split(',') if a.strip()]
    try: o = no_reader2578(A, key, item, names, au, md, ((A.SOURCE_STATE.get(key) or {}).get('aud') or {}).get('narrators_raw')) if au and names else []
    except Exception as e: A.logging.debug(f"F2579 {key}: {type(e).__name__}: {e}"); return list(names or [])
    return [n for n in names or [] if n not in o]


def hc2578(A, key, md):
    """Who did what in the kept answer of Hardcover for this book."""
    E = __import__('ebook_meta'); E.A = A; r = __import__('kept_answers').record(E, key, md or {}); return (r or {}).get('contributions') or []


def narrators(b):
    """One spelling per narrator, nobody twice, no role text (F618, F650, F656); F1325 / F1400 the author who reads along in Audible's same recording; F1432 an empty field takes the folder's {names}."""
    Q, FR, A, n = __import__('abs_series'), __import__('first_run'), b.A, b.m['narrators']
    if n and (o := no_reader2578(A, b.key, b.it.get('id'), n, b.m['authors'], b.md, b.aud.get('narrators_raw'))): return {'narrators': [y for y in n if y not in o]}, f"{', '.join(o)}: the author, and no source says he reads (F2578)"
    if not n:
        x = [y for y in A.folder_narrators(b.it) if not FR.nobody1430(y)] if A.re.search(r'\}\s*$', str(b.it.get('relPath') or '')) else []
        o = no_reader2578(A, b.key, b.it.get('id'), x, b.m['authors'], b.md, b.aud.get('narrators_raw')); x = [y for y in x if y not in o]
        return ({'narrators': x}, 'the folder names the reader') if x else None
    role = lambda y: A.credit_names656(Q.narr_role650(Q.role_base(y) if Q.is_role_credit(y) else y))
    raw = [y for y in dict.fromkeys(z for y in b.aud.get('narrators_raw') or [] if y for z in role(y)) if A.name_key(y) not in A.NARR_NONPERSON647]
    h_ = Q.heard1825(b.aud.get('narrators_raw')); intro = {A.name_key(z) for y in b.aud.get('narrators_raw') or [] if isinstance(y, str) and y not in h_ for z in role(y)} - {A.name_key(z) for y in h_ for z in role(y)}  # F1825
    raw = [y for y in raw if A.name_key(y) not in intro]
    au, theirs = b.m['authors'], b.aud.get('authors_raw') or []
    if raw and (FR.author_reads1400(n, raw, [*au, *theirs] if A.match_author(au, ', '.join(theirs)) else au, b.dur, b.aud.get('runtime_sec'), A.name_key)
                or FR.author_reads_too(n, raw, au, A) and FR.same_book_1pct(b.dur, b.m['title'], au, b.aud, A)): return {'narrators': raw}, "the author reads along in Audible's same recording"
    new = []
    for y in (z for x in n for p in A.re.split(r'\s*;\s*', x) if p for z in role(p) if z):
        c = 'Full Cast' if A.name_key(y) in ('fullcast', 'afullcast') else A.narrator_canonical(y)
        if not any(A.narr_fold(c) == A.narr_fold(x) for x in new): new.append(c)
    new, why = A.narr_list_fix(new, raw, au, b.same, publisher=[p for p in [b.m['publisher']] if p.strip()])
    near = b.same or b.dur and b.aud.get('runtime_sec') and abs(b.dur - b.aud['runtime_sec']) <= 0.02 * b.aud['runtime_sec'] and {A.name_key(y) for y in new} == {A.name_key(y) for y in raw} | intro  # 'Childhood's End': three minutes off, the same people
    if near and intro and len(x := [y for y in new if A.name_key(y) not in intro]) < len(new) and {A.name_key(y) for y in x} & {A.name_key(y) for y in raw}: new = x; why.append('only speaks the introduction')
    return ({'narrators': new}, '; '.join(why) or 'one spelling per narrator') if new and new != n else None


def series(b):
    """F659: the subtitle 'A Very Short Introduction' names the collection of a book without any series."""
    if b.m['series'] or not b.A.RE_VSI_SUB659.fullmatch(b.m['subtitle']) or not b.A.without_user_dropped_series(b.key, [{'name': 'Very Short Introductions', 'sequence': None}], []): return  # F636: a series you took off this book does not come back
    return {'series': [('Very Short Introductions', '')]}, 'the subtitle names the collection'


def place(b):
    """F2380 - F2382: the publisher's line of books in title and subtitle, and the number of a sub-series that stands on the umbrella."""
    A, E = b.A, __import__('ebook_meta'); E.A = A; au = b.aud and (b.aud.get('title_raw'), b.aud.get('subtitle_raw'), [x.get('name') for x in (b.aud.get('meta_raw') or {}).get('series') or [] if x.get('name')]); h = A.hc_facts(b.key)
    up = __import__('franchise_place').judge(b.m['title'], b.m['subtitle'], b.m['series'], b.m['publisher'] or b.pub, au or None, h.get('sp'), lambda n, q: E.place_taken2384(b.lib, b.key, b.m['title'], n, q, ((b.it.get('media') or {}).get('metadata') or {}).get('language')), [A.folder_title2380(b.it), h.get('t')], b.recent, lambda n: str(n or '').strip().lower() in (A.LIB_SERIES_NAMES.get(b.lib) or ()))
    if 'series' in up and (b.held('series') or not A.without_user_dropped_series(b.key, value('series', up['series']), b.ser())): up.pop('series'); up.pop('title', None); up.pop('subtitle', None)
    return up, "the publisher's line / the place in the franchise"


RULES = (publisher, title, nobody, authors, narrators, series, place, subtitle)  # the order of the book step; each sees what the ones before it have made


def judge(b):
    """-> ({field: new value}, [reasons]) of all rules for one book; a field under a lock or with a value of yours is never touched."""
    was = dict(b.m); up, why = {}, []
    for rule in RULES:
        n, w = rule(b) or ({}, '')
        n = {f: v for f, v in n.items() if v != b.m[f] and not b.held(f)}
        if n: b.m.update(n); up.update(n); why.append(f"{', '.join(n)}: {w}")
    return {f: v for f, v in up.items() if v != was[f]}, why


def plain(f, v):
    """The other way round: what abs_update has really sent, in the form of the rules."""
    return [x.get('name') if isinstance(x, dict) else x for x in v or []] if f in ('authors', 'narrators') else [(x.get('name'), str(x.get('sequence') or '')) for x in v or []] if f == 'series' else v


def value(f, v): return [{'name': n} for n in v] if f == 'authors' else [{'name': n, 'sequence': q or None} for n, q in v] if f == 'series' else v


def write(A, lib, it):
    """The book as ABS has it now, judged again (the listing joins names: 'Robert Downey, Jr.'), and written through abs_update: brake, undone values and every guard are there. -> what was written ({} = refused or held back by the brake, whose release looks at the book by itself; None = ABS gave no answer)"""
    E = __import__('ebook_meta'); f = E.full(it['id']); md = (f.get('media') or {}).get('metadata') or {}; b = Book(A, lib, {**it, **f}, md, (f.get('media') or {}).get('tags')); up, why = judge(b)
    if 'subtitle' in up and not up['subtitle'] and (tag := A.file_tag_subtitle(f)) and E.fold(tag) == E.fold(md.get('subtitle')): up.pop('subtitle')  # ABS takes an empty subtitle from the file's tag at the next scan: nothing won
    up = {k: v for k, v in up.items() if A.listing_value(k, value(k, v)) not in A._UNDONE_VAL.get((b.key, k), ())}; done = {}
    if not up: return {}
    A.scan_gate()
    if not A.abs_update(it['id'], b.key, md.get('title'), {k: value(k, v) for k, v in up.items()}, md, SOURCE1570, written=done):
        return {} if A.BR.held(b.key, SOURCE1570) or done.get('_undone') else None  # undone after a guard had changed its form: an answer as well, without it the book was asked for in every run
    done = up if A.DRY_RUN else {k: plain(k, v) for k, v in done.items() if k in up}  # what was sent, a guard may have changed it. Nothing: refused by a guard, not tried again before the next program version
    if 'narrators' in done and not A.DRY_RUN and any(w.startswith('narrators') and 'folder names' in w for w in why):
        with A.IO_LOCK: A.FILLED_NARR.add(b.key); A.rw_json(A.FILLED_NARR_FILE, sorted(A.FILLED_NARR))  # the folder's name is no second witness for a recording (F203); main has saved the list before this pass
    if done: logging.info(f"   📚 '{md.get('title')}': {', '.join(f'{k} -> {v!r}' for k, v in done.items())} ({'; '.join(why)}){' (DRY_RUN, not saved)' if A.DRY_RUN else ''}")
    return done


def full1585(A, up):
    """F1585: 108 books got another publisher at once, the brake (100 in 24 hours) would have kept the rest from it for weeks: the pass stays at three quarters, the others follow a day later."""
    B = A.BR
    if 'publisher' not in up or not B.ON: return False
    now = time.time(); return sum(t >= now - B.WINDOW_H * 3600 for t in (B.RUN.seen.get(B.rule_of(SOURCE1570, 'publisher')) or {}).values()) >= B.limit('publisher') * 3 // 4


def due(A, rows, state, history):
    """The finished audiobooks last judged by another program, the newest first. A book without a complete run of its own (not in the history, still 'new') is the book step's."""
    fp = __import__('ebook_meta').program1291()
    return sorted(((l, i) for l, i in rows if fp and state.get(k := f"{l}_{i['id']}") not in (fp, [fp, 3]) and k in history and k not in A.NEW_PENDING and not i.get('isMissing') and not (A.OVERRIDES.get(k) or {}).get('ignore')), key=lambda x: -float(x[1].get('addedAt') or 0))


BACK2289 = 'series_back2289.json'  # {library_item: 1}: Hardcover was asked how many volumes the lost series has


def year2385(A, lib, it):
    """F2385: a year protected only by an old 'manual' line of the journal (F2243) was weighed only when the finished book was due again, up to REFRESH_DAYS away. Here once per program version from the kept answers, nobody is asked: do our sources give the same
    year, it is noted and the book is one like any other. The year itself is never changed here. Where the kept Hardcover record does not say who translated the book, both cases have to give this year. -> noted?"""
    E, K = __import__('ebook_meta'), __import__('kept_answers'); E.A = A; k = f"{lib}_{it['id']}"; f = K.listed(E, lib, it); em = f['media']['metadata']; cur = str(em.get('publishedYear') or '').strip()
    if not cur or (A.HAND2243.get(k) or {}).get('y') == cur or not A.hand_only2243(k, cur): return False
    b = Book(A, lib, it, it['media']['metadata']); t = str(em.get('title') or ''); hc = K.record(E, k, em); au = [*b.m['authors'], *(b.aud.get('authors_raw') or [])]
    if {'lock_year', 'lock_publishedYear', 'lock_metadata', 'lock_all'} & b.tags or A.hc_facts(k).get('id') and not K.fits(E, k, em, hc, it.get('path')): return False
    said = []
    with K.quiet(A):
        for who in [hc['contributions']] if hc and hc['known'] else [[], [{'contribution': 'Translator', 'author': {'name': '?'}}]] if hc else [None]:
            n, a, unc = A.HC_STATE.get('unasked1660', 0), {}, k in A.UNCLEAR840
            A.year690(it['id'], k, t, dict(em), b.tags, A.year690_titles(t, t.split(':')[0].strip(), b.aud.get('title_raw')), list(dict.fromkeys(au)), A.parse_release_year((b.aud.get('meta_raw') or {}).get('releaseDate')), (hc or {}).get('year'), True,
                      hc_weak=A.hc_weak697(hc, em.get('language')) if hc else None, contributions=who, live=False, _ask=a)
            (A.UNCLEAR840.add if unc else A.UNCLEAR840.discard)(k)
            if a.get('y') != cur or A.HC_STATE.get('unasked1660', 0) > n: return False
            said.append(a)
    A.hand_given2243(k, t, cur, said[0].get('src'), said[0].get('why')); return True


def back2289(A, rows):
    """F2289 ('Freakonomics' #1, taken off on 2026-12-23 as "named like the book, its only book" before F2211 knew better): F2211 needs the number of main volumes at Hardcover ('sn'), which came only when the book was due again. The finished books without a
    series whose last own write took a series called like their title off, and whose Hardcover entry has no 'sn': asked for in one question per 100, once per book, from the stock's share of the day. The row comes back when F2211 says it is one
    (three main volumes and more, the same name and number); nothing is taken off here. The e-book follows its audiobook (F834). -> number of books"""
    if not A.HARDCOVER_ENABLED or A.HC_STATE.get('disabled') or A.hc_backlog_used(): return 0
    E = __import__('ebook_meta'); path = os.path.join(A.SCRIPT_DIR, BACK2289); d = A.rw_json(path, track=False); d = d if isinstance(d, dict) else {}; todo, n = {}, 0
    for l, i in rows:
        k = f"{l}_{i['id']}"; m = i['media']['metadata']; h = A.hc_facts(k); e = A.journal_last(k, 'series') or {}; old = e.get('old')
        if d.get(k) or m.get('seriesName') or not h.get('id') or e.get('new') or e.get('source') != 'audible_meta' or not isinstance(old, list) or len(old) != 1 or not isinstance(old[0], dict): continue
        if A.normalize_title_text(str(old[0].get('name') or '')) in {A.normalize_title_text(str(t)) for t in (m.get('title'), e.get('title')) if t}: todo[k] = (l, i, old[0], h)
    ask = sorted({h['id'] for _, _, _, h in todo.values() if not h.get('sn')})
    books, silent = {}, set()
    for x in range(0, len(ask), 100):
        r = E.hc_ask760(f"query($ids:[Int!]){{ books(where:{{id:{{_in:$ids}}}}, limit:100){{ {A.HC_BOOK_FIELDS} }} }}", {'ids': ask[x:x + 100]})
        if r is None: silent |= set(ask[x:x + 100])
        else: books.update({b['id']: b for b in r.get('books') or []})
    A.note849(books)
    for k, (l, i, row, h) in todo.items():
        if h['id'] in silent: continue
        b = books.get(h['id']); f = {**A.hc_facts(k), **({'sn': A.main_volumes2211(b), 'sp': A.hc_series849(b)} if b else {})}
        if A.volumes2211(f, row.get('name'), row.get('sequence')):
            it = E.full(i['id']); md = it['media']['metadata']; tags = __import__('abs_series').expand_locks({t.strip() for t in it['media'].get('tags') or [] if isinstance(t, str)})
            new = [{'name': row['name'], 'sequence': row.get('sequence') or None}]
            if not md.get('series') and not A.held1430(k, 'series', tags, []) and A.without_user_dropped_series(k, new, []):
                w = {}
                if not A.abs_update(i['id'], k, md.get('title'), {'series': new}, md, 'series_back2289', written=w):
                    if not A.DRY_RUN and not w.get('_undone'): continue  # ABS did not take it: again next run
                    d[k] = 1; continue
                n += 1; logging.info(f"   📚 '{md.get('title')}': series '{row['name']}' #{row.get('sequence')} is back (Hardcover counts {f['sn']} main volumes){' (DRY_RUN, not saved)' if A.DRY_RUN else ''}")
        d[k] = 1
    if todo and not A.DRY_RUN: A.rw_json(path, d)
    return n


def run(A, history, seconds=None):
    """The pass of a full run, behind the book step and before the library passes, which see its result. Judged from the listing; ABS is asked only for a book that would change. -> number of books changed"""
    if not history or not __import__('ebook_meta').program1291(): return 0  # no finished book / program not readable: no listing asked for nothing
    E = __import__('ebook_meta'); E.A = A; t0 = time.monotonic(); path = os.path.join(A.SCRIPT_DIR, STATE1570); limit = SECS1570 if seconds is None else seconds
    A.journal_last('', 'title')  # loads what you undid
    rows = [(l, i) for l in A.LIBRARY_IDS for i in E.items(l)]; old = A.rw_json(path, track=False); old = old if isinstance(old, dict) else {}; here = {f"{l}_{i['id']}" for l, i in rows}
    try: back2289(A, rows)
    except Exception as e: logging.warning(f"   📚 Lost series called like their book: failed ({type(e).__name__}: {e}) - next run")
    state = {k: v for k, v in old.items() if k in here or k.split('_', 1)[0] not in A.LIBRARY_IDS}; todo, fp, n, hit, bad = due(A, rows, state, history), E.program1291(), 0, 0, 0
    def save():
        if state != old and not A.DRY_RUN: A.rw_json(path, state)
    for l, i in todo:
        if time.monotonic() - t0 > limit or n and n % 50 == 0 and E.audio_waiting799(): break  # a new audiobook waits: it goes first
        n += 1; k = f"{l}_{i['id']}"
        if n % 200 == 0: save()  # a stopped container does not begin again
        try:
            year2385(A, l, i)
            if full1585(A, up := judge(Book(A, l, i, i['media']['metadata']))[0]) or (w := up and write(A, l, i)) is None: continue
            hit += bool(w)
        except Exception as e:
            bad += 1; net = isinstance(e, A.requests.exceptions.RequestException); m = 0 if net else state[k][1] + 1 if isinstance(state.get(k), list) and state[k][0] == fp else 1
            logging.warning(f"   📚 '{i['media']['metadata'].get('title')}': rules of this version failed ({type(e).__name__}: {e}) - {'again next run' if m < 3 else 'for the third time, left alone until the program changes'}")
            if net and bad >= 5: break  # ABS does not answer: 60 s for each
            if m: state[k] = [fp, m]  # as F1565: a book that fails every time would warn in every run
            continue
        state[k] = fp
    if todo: logging.info(f"   📚 New program version: titles, subtitles, authors, narrators, series and publishers of {n} finished audiobooks judged once more, {hit} changed, {len(todo) - n} more wait ({time.monotonic() - t0:.0f} s)")
    save(); return hit
