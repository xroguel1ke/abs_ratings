"""F924-F937 (stock reading 2026-12-23): the main fields - title, authors, series, narrators, ASIN - against what this library and the stored answers
already prove. run() looks at the listing of all books in every run of the e-book task (quick mode: only the new books), asks nobody outside and writes only
what stored evidence shows: Audible's record of this very recording (source_state.json), the folder, the other volumes. What it settled stands in
main_fields924.json, and guard() keeps every source from turning it back - so audiobook, e-book and Audible never write against each other."""
import collections, functools, html, logging, os, re, time

FILE = 'main_fields924.json'
RE_ASIN = re.compile(r'B0[A-Z0-9]{8}')
RE_EDITION = re.compile(r'(?i),\s*(?:\d+(?:st|nd|rd|th)|second|third|fourth|fifth|revised(?: and updated)?)\s+edition$')
RE_SUB_AUDIO = re.compile(r'(?i)\s*(?:[;,–-]\s*|[(\[])(?:un)?gekürzte\s+(?:lesung|fassung|ausgabe)[)\]]?$')
STATE = {}  # {library_item: {'t': title, 'so': [series names that are only the title], 'nar': {spelling: the right one}, 'gr': id of the Goodreads page taken off}}
NO_NUMBER = set()  # F930: series (key) without an order in this library
WORLDS = set()  # F1084: worlds that are no subtitle ('warhammer 40 000')


RE_MC994 = re.compile(r"\bMc(?!u|h(?!al|ar|at|en|ug))([a-z])(?=[a-z]{2,})")  # not 'Mchunu', 'Mcunu'; 'Maclean', 'Macey' are names of their own
from abs_series import RE_DR994, RE_MS2714


def mc_name994(name):
    """F994 ('Patrick Mcenroe', Audible's cast of 'Carrie Soto Is Back'): a surname with Mc writes its next letter large. Never the first name ('Mckenna Grace')."""
    a, _, b = str(name or '').partition(' '); return f'{a} {RE_MC994.sub(lambda m: "Mc" + m[1].upper(), b)}' if b else str(name or '')


def readers2714(A, books, aud):
    """F2714: every reader's name the audiobooks here and their kept Audible products have, lower case."""
    out = set()
    for k, _, _, m, _ in books:
        if k not in aud: continue
        raw = ((A.SOURCE_STATE.get(k) or {}).get('aud') or {}).get('narrators_raw') or []
        out |= {str(n.get('name') if isinstance(n, dict) else n).strip().lower() for n in (*re.split(r',\s*', str(m.get('narratorName') or '')), *(raw if isinstance(raw, list) else re.split(r',\s*', str(raw))))}
    return out


def plain_names994(names, here, writers=(), mc=True, plain=False, readers=()):
    """F994: the names of one book as the book itself proves them -> {spelling: the right one}. 'Mcenroe'; the doctor's title goes when the same person stands without it on
    this book or on its other edition (here: 'Dr Brian Klaas' reads the book of Brian Klaas) - never on the title's word alone ('Dr. Seuss'), but in the non-fiction libraries (plain, F1243: 'Dr Paul Goldsmith') always: there it is no pen name; mc: not for authors - ABS finds an author case-blind,
    'Seanan McGuire' would be written over 'Seanan Mcguire' in every run. A reader one slip
    away from an author of the book (writers) is that author ('Feurriegel')."""
    from abs_series import one_slip909
    out = {}
    for n in names:
        x = mc_name994(n) if mc else n
        if (p := RE_MS2714.sub('', x)) != x and (p in here or mc and (p in names or p.lower() in readers)): x = p  # F2714: only when the plain name is a reader's elsewhere ('Kim Mai Guest'; 'Mr. Creepy Pasta' is a stage name), an author's only beside it
        if (p := RE_DR994.sub('', x)) != x and (plain or p in here): x = p
        for a in writers:
            v, w = x.split(), a.split()
            if x.lower() != a.lower() and len(v) == len(w) >= 2 and v[:-1] == w[:-1] and min(len(v[-1]), len(w[-1])) >= 6 and one_slip909(v[-1].lower(), w[-1].lower()): x = a
        if x != n: out[n] = x
    return out


def hc_pairs991(A, E, k):
    """Every series with number the stored Hardcover data holds for this book: [(name, number)]; no request. A range ('#1-4', 'Four Past Midnight') is no volume, and then no other number
    of that book counts either; nor does 0."""
    h = A.hc_facts(k); out = set(); sp = h.get('sp')
    if isinstance(sp, (list, tuple)) and len(sp) > 1 and sp[1] is not None: out.add((E.fold(sp[0]), E.num(sp[1])))
    txt = [str((((A.RESULTS.get(k) or {}).get('compare') or {}).get('Reihe') or ['', '', ''])[-1])]
    if h.get('id') and not re.search(r'#\d', txt[0]): txt.append(str(((E.answer_get855(E.key863(h['id'])) or {}).get('b') or ['', ''])[-1]))
    for t in txt: out |= {(E.fold(n), q) for n, q in E.source_series859(t)}
    if any('-' in q for _, q in out): return set()
    return {(n, q) for n, q in out if n and re.fullmatch(r'\d+(?:\.\d+)?', q) and float(q) > 0}


RE_ORDER991 = re.compile(r'\b(?:chronological|publication|published|reading)(?: order)?$')


def numbers991(rows, doubt=None, left=None, box=None):
    """F991 (imports 2026-12-23: the audiobooks 'Dead Moon' and '14' stood in Threshold Universe without a number, Hardcover has Threshold #3 and #1): that Hardcover's series is ours
    is proved by the BOOKS, not by the name - same_counting915 rightly refuses 'Universe' in one name only ('Jack Ryan' #20 is 'Jack Ryan Universe' #29); a series of the same name is judged by
    hc_number915 / number_pass859 alone. Over all libraries, by title: (a) two other volumes have in our series exactly the number they have in Hardcover's, none another one, AND the
    neighbours fit: #n+1 is one of them, #n-1 too (or n = 1). Review: a sub-series counts like the main series at first ('Rincewind' #1, #2, then #3 is Discworld #5), a prequel is Hardcover's last volume ('The
    Ballad of Songbirds and Snakes' #4 = #0) - both stand behind the last common volume; (b) one other volume, and the book's other edition carries the number; (c) no book of our series has a number, it is called like the
    book that is Hardcover's #1, and Hardcover numbers all of them 1, 2, ... without a gap in one series ('Sapiens' #1, 'Homo Deus' #2 in Hardcover's 'Homo'). Without that name the first books of a sub-series
    would count for the whole ('Ship of Magic' #1 in Realm of the Elderlings), or another order ('Lilac Girls'). Never: an umbrella, a collection most of whose volumes have none, a number another
    book holds, a book of several volumes (box), a book that stands in Hardcover's series under its own name already. rows [(key, title, author keys, [(series, number)], {(Hardcover's series,
    number)})] -> {key: new series list}"""
    from ebook_meta import core_title, fold, num, same_counting915, same_series859, series_key732
    from abs_series import umbrella_series692
    T, has, hc, out, by, given = {}, {}, {}, {}, {}, {}
    for _, t, au, _, H in rows:
        for a in au: by.setdefault((core_title(t), a), set()).update(H)
    rows = [(k, t, au, ser, H or set().union(*(by[(core_title(t), a)] for a in au))) for k, t, au, ser, H in rows]  # the e-book without a Hardcover book: its audiobook's
    for k, t, au, ser, H in rows:
        c = core_title(t)
        for n, q in ser:
            s = series_key732(n); T.setdefault(s, set()).add(c)
            if num(q): has.setdefault(s, {}).setdefault(c, set()).add(num(q))
            for h, p in H: hc.setdefault((s, h), {}).setdefault(c, set()).add(p)
    ed = {(series_key732(n), core_title(t), a, num(q)) for _, t, au, ser, _ in rows for n, q in ser if num(q) for a in au}
    for k, t, au, ser, H in rows:
        c, new = core_title(t), list(ser)
        for x, (n, q) in enumerate(ser):
            s = series_key732(n)
            if num(q) or not s or not H or umbrella_series692(n) or s in NO_NUMBER or box and box(k): continue
            no, rest, hit = has.get(s) or {}, T[s] - {c}, set()
            if any(num(b) and any(same_series859(a, h) or num(b) == p and fold(a) != fold(n) for h, p in H) for a, b in ser): continue  # stands in that series already ('Solar Cycle' beside 'The Book of the New Sun' #1)
            for h, p in H:
                if umbrella_series692(h) or same_counting915(h, n) or RE_ORDER991.search(h): continue
                there = hc[(s, h)]; both = [y for y in rest if y in no and y in there]; same = sum(no[y] == there[y] for y in both); at = {float(z) for y in both for z in no[y]}
                if len(there[c]) != 1 or same != len(both) or any(p in v for y, v in no.items() if y != c) or any(p in v for y, v in there.items() if y != c): continue
                if no.get(c, {p}) != {p} or len(rest) >= 2 and 2 * len(rest & no.keys()) < len(rest) and no: continue
                if same >= 2 and '.' not in p and float(p) + 1 in at and (p == '1' or float(p) - 1 in at) or same and any((s, c, a, p) in ed for a in au): hit.add(p)
                elif (not no or all(no.get(y) == there.get(y) for y in rest)) and there.get(fold(n)) == {'1'}:  # F3516 ('Homo Deus' beside 'Sapiens' #1): also when the others have their numbers already, the same ones
                    v = [there.get(y) or set() for y in T[s]]
                    if len(v) >= 2 and all(len(y) == 1 for y in v) and sorted(next(iter(y)) for y in v) == sorted(str(i + 1) for i in range(len(v))): hit.add(p)
            if len(hit) != 1: continue
            p = hit.pop()
            if left and left(k) or doubt and doubt(k, n, p) or given.setdefault((s, p), c) != c: continue
            new[x] = (n, p)
        if new != list(ser): out[k] = new
    return out


def lead_editors(A):
    """F924 ('The End of the World As We Know It', edited by Christopher Golden and Brian Keene): {title: keys of the editors Audible names first} of the
    verified audiobooks. They are the anthology's authors: remove_role_credits took Keene off, 'editor' is all he is elsewhere. By title, so the e-book too."""
    from ebook_meta import core_title
    from abs_series import author_key
    out = {}
    for k, s in (A.SOURCE_STATE or {}).items():
        try:
            a = (s or {}).get('aud') if isinstance(s, dict) else None
            if not isinstance(a, dict) or (A.RESULTS.get(k) or {}).get('status') != 'ok': continue
            if not (eds := A.anthology_editors(a.get('authors_raw'))): continue
            for t in {core_title(a.get('title_raw')), core_title(((A.RESULTS[k].get('compare') or {}).get('Titel') or [''])[0])} - {''}: out.setdefault(t, set()).update(map(author_key, eds))
        except Exception as e: logging.debug(f"lead_editors: {k} ({type(e).__name__}: {e})")  # one odd entry never stops the library task
    return out


def editors_missing(A, authors, raw):
    """F924: the authors with every editor Audible names first - only for a book that carries nobody but some of them (beside a real author the editors stay
    away: 'A - editor, B - editor, The Author'); None = nothing to add."""
    eds = A.anthology_editors(raw); own = {A.name_key(a): a for a in authors}; k = {A.name_key(e) for e in eds}
    return [own.get(A.name_key(e), e) for e in eds] if own and own.keys() < k else None


def credited(A, em, am, akey):
    """F925 (the e-book of the same anthology stands under Stephen King, who wrote its introduction): everybody the e-book names as author has a credit in
    Audible's record of the audiobook, whose authors are the editors Audible names first -> the e-book's metadata with the audiobook's authors, to be compared like that; else
    unchanged (an audiobook under its translator never takes the author off the e-book)."""
    from abs_series import role_base
    a = (A.SOURCE_STATE.get(akey) or {}).get('aud') or {}; n = lambda L: {A.name_key(x.get('name') if isinstance(x, dict) else x) for x in L or []} - {''}
    mine = n(em.get('authors')); raw = {A.name_key(role_base(x)) for x in a.get('authors_raw') or [] if isinstance(x, str)}
    if not mine or (A.RESULTS.get(akey) or {}).get('status') != 'ok' or mine & n(am.get('authors')) or not mine <= raw or not n(am.get('authors')) <= n(A.anthology_editors(a.get('authors_raw'))): return em
    return {**em, 'authors': am['authors']}


def foreign_asins(rows, once=None):
    """F927 (e-books 'The Assassin's Blade' and 'House of Sky and Breath' with the ASINs of Seth Ring's 'Nova Terra' 8 and 3: the import's metadata.json holds them, a
    scan brings them back): one ASIN on two books of different authors. It belongs to the one whose audiobook once held it (once: {ASIN: titles}, from the journal), whose
    title's tail the other carries as subtitle ('Stone King'), or whose series has ASINs on three other volumes while the other's has none. rows [(key, title,
    authors, series keys, asin, subtitle)] -> {key: the owner's title}. No proof, or one for both: nothing."""
    from ebook_meta import core_title, fold, surname
    by, ser, out = {}, {}, {}
    for r in rows:
        if r[4]: by.setdefault(r[4], []).append(r)
        for s in r[3]: ser.setdefault(s, []).append(r)
    def backed(r): return max([sum(1 for x in ser[s] if x[4] and x[0] != r[0]) for s in r[3]] or [0])
    def owns(r, o): return fold(r[1]) in (once or {}).get(r[4], ()) or bool(fold(o[5])) and f' {fold(r[1])}'.endswith(' ' + fold(o[5])) and fold(o[5]) != fold(r[1]) or r[3] and o[3] and backed(r) >= 3 and not backed(o)
    for g in by.values():
        if len(g) != 2 or set(g[0][2]) & set(g[1][2]) or not all(r[2] for r in g): continue
        a, b = g
        # the same book twice, the author only written otherwise (another alphabet, a pen name): it is the ASIN of both
        if core_title(a[1]) == core_title(b[1]) or set(a[3]) & set(b[3]) or {surname(x) for x in a[2]} & {surname(x) for x in b[2]}: continue
        if bool(owns(a, b)) != bool(owns(b, a)): out[(b if owns(a, b) else a)[0]] = (a if owns(a, b) else b)[1]
    return out


def other_volume(url, title, series, firsts=()):
    """F929 ('Heretical Fishing' #1 with the link and rating of '...-heretical-fishing-6', 'Trust', The Remaining #7, with volume 1's page 'the-remaining'): the name in a
    Goodreads link is the book's own series with ANOTHER number - or it is the very page of volume 1 in this library (firsts: their ids; 'high-druid-of-shannara' alone is how Goodreads
    writes 'High Druid of Shannara: Straken' and proves nothing). -> bool"""
    from ebook_meta import fold, num, series_key732
    m = re.search(r'/book/show/(\d+)[-.]([^/?#]+)', str(url or '')); slug = re.sub(r'[-_]+', ' ', m[2]).strip().lower() if m else ''
    if not slug or fold(slug) == fold(title): return False
    tail = re.fullmatch(r'(.+?)(?: (?:book|vol|volume))? (\d{1,3})', slug)
    if tail and any(fold(tail[1]) == fold(n) and num(tail[2]) == num(q) for n, q in series): return False  # one of its series has that number
    for n, q in series:
        if not re.fullmatch(r'\d+', num(q) or '') or num(q) == '0' or len(series_key732(n)) < 4: continue
        if tail and fold(tail[1]) == fold(n) and num(tail[2]) != num(q) and not re.search(rf'(?<!\d){int(tail[2])}(?!\d)', title): return True
        if fold(slug) == fold(n) and num(q) != '1' and m[1] in firsts: return True
    return False


def missing_narrators(A, have, raw, folder, runtime, duration):
    """F928 ('You Like It Darker' lacks Maggie Siff): Audible's record of this very ASIN, the same length (2 %) and the folder name them all -> the full list in Audible's
    order; None otherwise. A name one slip away from one the book has is that one ('Joy Osmanksi')."""
    from abs_series import one_slip909, role_base
    k = A.name_key; raw = [role_base(n) for n in __import__('abs_series').heard1825(raw) if isinstance(n, str) and k(n) not in A.NARR_PLACEHOLDERS]; h, r = {k(n) for n in have}, {k(n) for n in raw}
    if not h or not h < r or not runtime or not duration or abs(runtime - duration) > 0.02 * runtime or not r - h <= {k(n) for n in folder or []}: return None
    if any(one_slip909(a, b) for a in r - h for b in h): return None
    own = {k(n): n for n in have}
    return list(dict.fromkeys(own.get(k(n), n) for n in raw))


RE_CAST1370 = re.compile(r"(?:[Rr]ead|[Nn]arrated|[Pp]erformed) by ((?:(?:(?:[A-ZÀ-Þ]\.){1,3}|[A-ZÀ-Þ][\w'’-]*)\s){1,3}[A-ZÀ-Þ][\w'’-]+)\s*(?=<|[,;.]|\n|$)")


def cast_texts1370(books):
    """[(publisher, description)] -> {publisher key: {names its own cast lists print}} ('Rod Reyes, read by Henry Leyva' in the text of 'Daisy Jones & The Six', Random House Audio)."""
    from abs_series import spell_key790
    out = {}
    for p, d in books:
        if p and 'by ' in (d := str(d or '')) and (n := set(RE_CAST1370.findall(html.unescape(d)))): out.setdefault(spell_key790(p), set()).update(n)
    return out


def same_people(rows, known=(), casts=None):
    """F932 ('Will M. Watt' / 'Will Watt', 'Gary Sinese' / 'Gary Sinise'): one narrator in two spellings - a middle name or initial more, or one slip - only on a book
    that proves it: two colleagues of its cast, or its series together with a colleague, also stand beside the other spelling; for a slip the series and the author. Never
    two names that stand on one book, only a spelling that more books have, and a full middle name is never taken off ('John Rafter Lee' is not John Lee). A name with its middle part ('Will M. Watt') proved on two books is that person on every book (known: proved in earlier runs, {spelling: the
    other}); a shorter one ('Justin James') may be somebody else elsewhere. rows [(key, narrators, series keys, author keys[, publisher key])] -> {key: {spelling: the one most books have}}.
    F1370: a book read by one person alone has no colleagues to prove anything ('The Forever War' George Wilson, 'Forever Peace' George K. Wilson; 'Camelot' Phillip Stevens between two books of Philip Stevens): there
    the same series, author AND publisher, both read alone, prove a middle initial and also two real first names a letter apart. One book against one ('Upgrade': Henry Levya) counts only with a cast list
    (casts: cast_texts1370) of the SAME publisher that prints the other form, for two neighbours swapped in a surname nobody else here has. 'Jennifer Kim' / 'Lim', 'Dean Robertson' / 'Robertson Dean' are no pair at all."""
    from abs_series import one_slip909, two_names909
    n_, by, cast, ser, out = collections.Counter(), {}, {}, {}, {}
    solo, last = {}, collections.defaultdict(set); rows = [(*r, '')[:5] for r in rows]
    for k, ns, s, au, pub in rows:
        for n in ns:
            last[n.split()[-1].lower() if n.split() else ''].add(n)
            if len(ns) == 1 and pub: solo.setdefault(n, set()).update((x, a, pub) for x in s for a in au)
            n_[n] += 1; cast.setdefault(n, set()).update(x for x in ns if x != n); ser.setdefault(n, set()).update((x, a) for x in s for a in au)
            w = n.split()
            if len(w) > 1: by.setdefault((w[0][:1].lower(), len(w[0])), set()).add(n); by.setdefault(w[-1].lower(), set()).add(n)
    def kin(a, b):
        x, y = a.lower().replace('.', '').split(), b.lower().replace('.', '').split()
        if sorted((len(x), len(y))) == [2, 3] and x[0] == y[0] and x[-1] == y[-1] and not (len(x) == 3 and len(x[1]) > 1): return 'middle'
        if len(x) == len(y) and sum(p != q for p, q in zip(x, y)) == 1:
            p, q = next((p, q) for p, q in zip(x, y) if p != q)
            if min(len(p), len(q)) >= 5 and one_slip909(p, q): return 'slip' if x[0] == y[0] or not two_names909(p, q) else 'names'
    def printed(n, o, pub):  # F1370: one book each - the publisher of this very book prints the other form elsewhere
        x, y = n.lower().split(), o.lower().split(); a, b = x[-1], y[-1]
        return n_[n] == 1 and x[:-1] == y[:-1] and len(a) >= 5 and a != b and sorted(a) == sorted(b) and one_slip909(a, b) and last[a] == {n} and o in (casts or {}).get(pub, ()) and not any(n in c for c in casts.values())
    for k, ns, s, au, pub in rows:
        for n in ns:
            w = n.split()
            if len(w) < 2: continue
            for o in sorted((by.get((w[0][:1].lower(), len(w[0])), set()) | by.get(w[-1].lower(), set())) - {n}):
                if o in cast[n] or not (how := kin(n, o)): continue
                if n_[o] <= n_[n]:
                    if pub and n_[o] == n_[n] and printed(n, o, pub): out.setdefault(k, {})[n] = o
                    continue
                if len(ns) == 1 and pub and {(x, a, pub) for x in s for a in au} & solo.get(o, set()): out.setdefault(k, {})[n] = o; continue
                if how == 'names': continue
                shared = len((set(ns) - {n}) & cast[o]); line = bool({(x, a) for x in s for a in au} & ser[o])
                if shared >= 2 or line and (shared or how == 'slip'): out.setdefault(k, {})[n] = o
    hits = collections.Counter((n, o) for v in out.values() for n, o in v.items()); sure = {**dict(known), **{n: o for (n, o), c in hits.items() if c >= 2 and len(n.split()) > len(o.split())}}
    sure = {n: o for n, o in sure.items() if o not in cast.get(n, ()) and kin(n, o) == 'middle'}  # a book with both of them: two people after all
    for k, ns, *_ in rows:
        for n in ns:
            if n in sure and sure[n] not in ns: out.setdefault(k, {}).setdefault(n, sure[n])
    return out


def numbered_at_source(A):
    """The series (keys) for which a stored answer of Audible or Hardcover holds a number: they have an order, whatever the library's books show."""
    from ebook_meta import series_key732
    aud, hc = set(), set()
    for s in (A.SOURCE_STATE or {}).values():
        try: aud |= {series_key732(x.get('name')) for x in ((s.get('aud') or {}).get('meta_raw') or {}).get('series') or [] if re.search(r'\d', str(x.get('part') or ''))}
        except AttributeError: pass  # an odd entry
    for h in (A.HC_CACHE or {}).values():
        sp = h.get('sp') if isinstance(h, dict) else None
        if isinstance(sp, (list, tuple)) and len(sp) > 1 and sp[1] is not None: hc.add(series_key732(sp[0]))
    return aud - {''}, hc - {''}


def unnumbered(rows, ordered=()):
    """F930 (5 e-books 'The Cosmere #9' ... '#16', the import's folder numbers): a collection without an order - eight or more books of it, at most a fifth with a number, and no
    volume 1 in it, and Audible numbers none of its books (ordered). rows [(title, [(series, number)])] of all libraries -> the series keys."""
    from ebook_meta import num, series_key732
    from abs_series import umbrella_series692
    all_, no = {}, {}
    for t, ser in rows:
        for n, q in ser:
            k = series_key732(n)
            if k and not umbrella_series692(n): all_.setdefault(k, set()).add(t); q and no.setdefault(k, {}).setdefault(num(q), set()).add(t)
    return {k for k, v in all_.items() if len(v) >= 8 and 5 * sum(map(len, no.get(k, {}).values())) <= len(v) and '1' not in no.get(k, {}) and k not in ordered}


def title_series(rows, ordered=()):
    """F931 ('Unfinished Tales', 'Cold Comfort Farm'): the only series of a book is its own title, has no number and no other book. rows [(key, title, [(series, number)])]
    of all libraries -> {key: name}. A numbered one ('Jaws' #1) stays, also one that Audible or Hardcover number (ordered): a first volume that waits for its second."""
    from ebook_meta import fold, series_key732
    held, out = {}, {}
    for k, t, ser in rows:
        for n, _ in ser: held.setdefault(fold(n), set()).add(fold(t))
    for k, t, ser in rows:
        if len(ser) == 1 and not str(ser[0][1] or '').strip() and fold(ser[0][0]) == fold(t) and held[fold(t)] == {fold(t)} and series_key732(ser[0][0]) not in ordered: out[k] = ser[0][0]
    return out


RE_ED_ONLY = re.compile(r'(?i)^\W*(?:(?:fully|completely|newly)\s+)?(?:revised|updated|expanded)(?:\s*(?:,|and|&)\s*(?:revised|updated|expanded))*(?:\s+(?:edition|version))?\W*$')


# F1826: subtitles that say which edition it is, which prize it won, what kind of text it is or which film it inspired
# an ordinal is written out here: 'The Best Edition', 'The Lost Edition', 'The Standard Edition' only end like one
_ORD1826 = r'(?:\d+(?:st|nd|rd|th)?|(?:(?:twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety)[\s-]?)?(?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth)|(?:ten|eleven|twelf|(?:thir|four|fif|six|seven|eigh|nine)teen|hundred(?:\s+and\s+fif)?)th|(?:twent|thirt|fort|fift|sixt|sevent|eight|ninet)ieth)'
RE_ANNIV1826 = re.compile(rf'(?i)\W*(?:(?:the|an?)\s+)?(?:(?:{_ORD1826}|\d+\s+year|centenary|centennial)[\s-]+(?:anniversary[\s-]+)?|anniversary\s+)(?:(?:special|deluxe|collector\W?s|limited)\s+)?edition\W*')
RE_PRIZE1826 = re.compile(r"(?i)\s*[(\[](?!\s*(?:or|and|how|why|what|when|where|who|my|our|after|before|without|with)\b)(?=[^()\[\]]*\b(?:prize|award|bestseller|book club|finalist|winner)\b)[^()\[\]]*[)\]]\s*$")
RE_KIND1826 = re.compile(r'(?i)(?<=\w)\s*\((?:an?\s+|the\s+)?(?:light\s+)?novel\)\s*$')
RE_PICK1826 = re.compile(r"(?i)(?:.*\b(?:book club|book club pick|pick|prize|award)|.*\b(?:bestseller|(?:prize|award)[\w\s-]*\b(?:winner|finalist)))")  # what is left beside '(A Novel)' is the advert itself: 'A GMA Book Club Pick (A Novel)'
RE_INSPIRED1826 = re.compile(r'(?i)(?:the|a)\s+(?!(?:[\w-]+\s+){0,2}(?:true|real|untold)\s)(?:[\w-]+\s+){0,3}(?:classic|novel|book|story)s?\s+(?:that|which|behind)\s+(?:has\s+)?inspired\s+(?:the|a|an)\s+(?:[\w-]+,?\s+){0,5}(?:film|movie|series|show|adaptation|musical)\W*')


def remark1826(sub):
    """F1826 ('Tenth Anniversary Special Edition', 'A Novel (Pulitzer Prize for Fiction)', 'Complete Metamorphosis (Novel)', 'The classic that inspired the beloved animated film', "Or `The Modern Prometheus'"): the remark goes, what stands beside it
    stays; new books lose the first two on the way in (F642), the stock had kept them. Names stay: 'Dunkle Edition', 'The Complete Illustrated Edition', 'A LitRPG Adventure'. -> subtitle"""
    s = str(sub or '').strip()
    if RE_ANNIV1826.fullmatch(s) or RE_INSPIRED1826.fullmatch(s): return ''
    x = RE_KIND1826.sub('', RE_PRIZE1826.sub('', s)).strip(' ,;:-–—') if RE_PRIZE1826.search(s) or RE_KIND1826.search(s) else s
    if x != s and (re.fullmatch(r'(?i)(?:an?\s+|the\s+)?(?:novel|book|roman)', x) or RE_PICK1826.fullmatch(x)): return ''  # 'A Memoir' says what it is and stays
    return re.sub(r"(?<!\w)`([^`'‘’]{2,}(?:['’](?=\w)[^`'‘’]*)*)'(?!\w)", '‘\\1’', x)


# F993: one quoted text from end to end, and who said it. The praise words alone decide nothing: 'The Magnificent Seven' in quotation marks is a name
_Q993 = r'"[^"“”„]+"|[“„][^"“”„]+[”“"]|«[^«»]+»|»[^«»]+«|[\'‘‚](?:[^\'‘’]|(?<=\w)[\'’](?=\w))+[\'’‘]'
RE_QUOTE993 = re.compile(rf'^\s*({_Q993})\s*[.,!]?\s*(?:(?:[-–—|,:]\s*|\(\s*|\b(?:by|from|says)\s+)?([^"“”„«»]{{2,60}}?)\)?)?\s*$')
RE_PRAISE993 = re.compile(r"""(?i)\b(?:excellent|brilliant\w*|gripping|masterpiece|masterful\w*|masterly|superb\w*|stunning\w*|wonderful\w*|compelling|fascinating|riveting|unputdownable|page[- ]turner|must[- ]read|magnificent|
extraordinary|outstanding|hilarious|dazzling|remarkable|essential reading|enthralling|delightful|spellbinding|breathtaking|beautifully written|un(?:missable|forgettable)|tour de force|triumph|a joy|best book|
großartig\w*|meisterhaft\w*|meisterwerk|brillant\w*|fesselnd\w*|hervorragend\w*|grandios\w*|packend\w*|lesenswert\w*|glänzend\w*)\b""".replace('\n', ''))
RE_PRESS993 = re.compile(r'(?i)^(?:the\s+|die\s+|der\s+)?(?:(?:sunday|daily|new york|financial|irish|los angeles|washington|london|literary)\s+)?(?:times|guardian|telegraph|observer|independent|economist|spectator|mail|express|'
                         r'post|wall street journal|new yorker|new statesman|kirkus(?: reviews)?|publishers weekly|booklist|library journal|scotsman|herald|usa today|review|spiegel|zeit|faz|stern|bbc\b.*|tls)(?:\s+(?:book\s+review|bestseller|magazine|literary supplement))?$')


RE_NO_NAME993 = re.compile(r'(?i)\b(?:an?|the|and|of|in|to|for|from|with|my|novel\w*|books?|volume|part|story|stories|tales?|memoir|thriller|mystery|romance|series|edition|one|two|three|ein\w*|der|die|das|und|roman\w*|band|teil|buch|krimi)\b|\d')
RE_NOUN993 = re.compile(r'(?i)masterpiece|meisterwerk|triumph|magnificent|extraordinary|remarkable|essential')  # one word alone in quotation marks may be a name


# F1261: 'The second epic Arthurian tale' - which book of the author it is and that it is exciting; written like a sentence. 'The Last Castle Rock Story', 'The First Book of A Pitiless Rain', 'First Fall' are names
_ORD1261 = r'(?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|twelfth|final|last|latest|next|new|newest|brand[- ]new|\d+(?:st|nd|rd|th))'
_PAIR1261 = r'(?!\s+(?:contact|world|chances?|stand|days?|age|love|girls?|class|lady|nations?|person|night|man|men|people)\b)'  # 'A gripping first contact novel', 'second chance', 'final girl': the number belongs to that word
_ADJ1261 = r'(?:epic|gripping|thrilling|exciting|stunning|brilliant|breathtaking|unputdownable|spellbinding|addictive|heart-?stopping|page-turning|bestselling|unforgettable|enthralling|action-packed)'
RE_PITCH1261 = re.compile(rf"(?:[Tt]he|[Aa]n?)\s+(?:{_ORD1261},?\s+(?:and\s+(?:final|last)\s+)?(?:[\w'’-]+,?\s+){{0,3}}{_ADJ1261},?\s+(?:and\s+)?(?:[\w'’-]+,?\s+){{0,3}}|{_ADJ1261},?\s+{_ORD1261}{_PAIR1261}\s+(?:[\w'’-]+,?\s+){{0,3}}|{_ORD1261}\s+)"
                          r"(tale|novel|book|instal?ment|adventure|thriller|story|mystery|volume|entry)(?:\s+in\s+the\s+series)?\s*[.!]?")


# F1371 ('The Ember Blade': 'A breathtaking fantasy adventure'): praise, the shelf and a word for 'book', nothing else, written like a sentence. 'epic' alone is a shelf here ('An epic fantasy adventure' stays like
# 'An Epic Portal Fantasy'), and a kind the shelf words do not know stays as a genre label ('A LitRPG Adventure', 'A thrilling LitRPG adventure', 'A gripping first contact novel')
_PRAISE1371 = _ADJ1261.replace('epic|', '').replace('exciting|', '')[:-1] + r'|captivating|riveting|mesmeri[sz]ing|pulse-pounding)'
_SHELF1371 = r'(?:new|epic|dark|young adult|fantasy|historical|crime|mystery|science[- ]fiction|sci-fi|psychological|suspense|horror|space opera|romantic)'
RE_PITCH1371 = re.compile(rf"(?:[Tt]he|[Aa]n?)\s+(?:(?:absolutely|utterly|truly|completely)\s+)?{_PRAISE1371}(?:,?\s+(?:and\s+)?(?:{_PRAISE1371}|exciting))*,?\s+(?:{_SHELF1371}\s+){{0,3}}"
                          r"(?:tale|novel|book|adventure|thriller|story|mystery|fantasy|romance|read|debut|page-turner|saga|series)\s*[.!]?")


def pitch1261(sub):
    """F1261 (import 2026-12-24 'Camelot': Audible's 'The second epic Arthurian tale by the Sunday Times bestselling author of Lancelot' was cut to its first half): only a number, praise and 'tale / novel /
    instalment ...' in small letters. Without praise only the bare 'The second novel'. 3,444 subtitles of the library, the sources and the journal: this one. -> bool"""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip(); return bool(RE_PITCH1261.fullmatch(s) or RE_PITCH1371.fullmatch(s))


# F1786: a pitch for the edition, not a line of the book. 'beloved' alone decides nothing ('My Beloved World', 'The Beloved Children's Story' as the name of a retelling): praise + 'collection / anthology / classic of ...',
# a classic that inspired a film ('The True Story That Inspired the Movie' says what a non-fiction book is about and stays), an invitation at the start
RE_AD1786 = re.compile(r"(?i)^\W*(?:(?:an?|the) (?:much[- ])?beloved (?:[\w'’-]+ ){0,2}?(?:anthology|collection|classic|novel|story|tale|series|bestseller) of\b"
                       r"|(?:an?|the) (?!(?:[\w'’-]+ ){0,2}?(?:true|real|untold) )(?:[\w'’-]+ ){0,3}?(?:classic|novel|book|story|series|bestseller) (?:that|which) inspired (?:the|an?) (?:[\w'’-]+ ){0,4}?(?:film|movie|motion picture|tv series|series|show|musical|anime)\b"
                       r"|(?:enter|step into|escape to|escape into|dive into|return to) (?:an?|the) (?:[\w'’-]+ ){0,3}?world of\b)")


# F1862: 'The third novel in the classic science-fiction fantasy adventure series for kids' ('Messenger'): which volume it is and praise for its series. Ordinal in front, a word for the volume (one, not 'The First 3 Books in ...'), 'in / of / from', a word for the series
RE_NTH1862 = re.compile(rf"(?i)^\W*(?:the\s+)?(?:{_ORD1261}|concluding)\s+(?:[\w'’#-]+,?\s+){{0,6}}?(?:novel|book|instal?ment|volume|entry|adventure|thriller|mystery|story|chapter)\s+(?:in|of|from)\s+(?:the|an?|his|her|their|[\w'’.-]+(?:\s+[\w'’.-]+){{0,3}}['’]s?)\s+(?:.*?\s)?(?:series|saga|trilogy|quartet|(?<!\blife )(?<!\bbusiness )(?<!\bcarbon )(?<!\bwater )(?<!\bnews )(?<!\bcredit )(?<!\beconomic )(?<!\brock )(?<!\bnitrogen )cycle)\b")
_VERB1863 = re.compile(r"(?i)\b(?:is|are|was|were|isn['’]t|aren['’]t|has|have|had|can|can['’]t|will|won['’]t|must|knows?|changed|decides?|happened|ist|sind|war|waren|hat|hatte|kann|wird|will|muss)\b")
_YOU1863 = re.compile(r"(?i)\b(?:you|your|yours|we|our|du|dir|dich|dein\w*|ihr\w*)\b")


def tagline1863(sub):
    """F1863 ('Playlist': 'Music is her life. 15 songs decide how long it lasts...', 'The Silent Patient', 'Jade City': 'Family is duty. Magic is power. Honour is everything.'): two or more whole sentences are the line on the cover, no subtitle.
    Each has three words or more, the first and one more have a verb, the last one ends like a sentence. Not when they speak to the reader or explain (non-fiction: 'Start Where You Are. Use What You Have.'), nor with a colon, nor with a question ('What Is
    Life? And Why Is It Here?'), nor when it is written like a title ('The Economy Is Rigged. It Can Be Fixed.'): that is how non-fiction writes its subtitles (review). Of 139,000
    subtitles of the stock, the journal, Audible and Hardcover it takes thirteen, all of this kind; none of the stock. -> bool"""
    s = re.sub(r'\s+', ' ', str(sub or '')).strip(); ps = [p for p in re.split(r"(?<=[^\W\d_][\w'’\")][.!?…])\s+(?=[A-ZÄÖÜ\d])", s) if p.strip()]
    w = [x for p in ps for x in re.findall(r"[^\W\d_][\w'’-]*", p)[1:] if len(x) > 3]
    if '?' in s or 2 * sum(x[:1].islower() for x in w) < len(w): return False
    return len(ps) >= 2 and ':' not in s and bool(re.search(r'[.!?…]$', s)) and all(len(p.split()) >= 3 for p in ps) and bool(_VERB1863.search(ps[0])) and sum(bool(_VERB1863.search(p)) for p in ps) >= 2 and not _YOU1863.search(s)


def blurb993(sub):
    """F993 (import 2026-12-23 'The Story of Russia' with "'An excellent short study'" from Audible): the subtitle is nothing but a quoted line of praise, with or without the
    paper that wrote it. A name in quotation marks stays ('"The Music Room"', '"The Magnificent Seven"'), so does a quotation inside a subtitle ("A Prequel to 'Vicious'"). -> bool"""
    if __import__('abs_series').RE_CALL3100.fullmatch(str(sub or '')): return True  # F3100
    if pitch1261(sub) or RE_AD1786.match(str(sub or '')) or RE_NTH1862.match(str(sub or '')) or tagline1863(sub): return True  # F1786, F1862, F1863
    m = RE_QUOTE993.match(str(sub or ''))
    if not m: return False
    q, who = m[1][1:-1].strip(), (m[2] or '').strip(); w = [x for x in re.findall(r"[^\W\d_][\w'’-]*", q)[1:] if len(x) > 3]
    said = bool(w) and 2 * sum(x[:1].islower() for x in w) >= len(w)  # written like a sentence, not like a title
    if who: return bool(RE_PRESS993.match(who)) or said and who == who.upper() and 1 < len(who.split()) <= 3 and not RE_NO_NAME993.search(who)  # 'HEIDI SWAIN' (F675), never '"Dead End" - BOOK ONE'
    return bool(RE_PRAISE993.search(q)) and (said or not w and not RE_NOUN993.fullmatch(q.strip(' .,!')))


_BY1089 = (r"(?:(?:re-?)?(?:tagged|ripped|encoded|converted|uploaded|scanned|proofed|proof-?read|posted)(?:\s*(?:,|&|/|and)\s*(?:re-?)?(?:tagged|ripped|encoded|converted|uploaded|scanned|proofed|proof-?read|posted))*\s+by"
           r"|(?:getaggt|gerippt|[ck]odiert|encodiert|konvertiert|umgewandelt|hochgeladen|gescannt|korrigiert|korrekturgelesen|gepostet)(?:\s*(?:,|&|/|und)\s*(?:getaggt|gerippt|[ck]odiert|encodiert|konvertiert|umgewandelt|hochgeladen|gescannt|korrigiert|korrekturgelesen|gepostet))*\s+(?:von|durch))\b\s*:?\s*")
RE_CREDIT1089 = re.compile(rf'(?i)^\W*{_BY1089}\S+(?:\s+\S+){{0,3}}\s*$')
RE_CREDIT_IN1089 = re.compile(rf'(?i)\s*(?:\[\s*{_BY1089}[^\[\]]{{1,60}}\]|\(\s*{_BY1089}[^()]{{1,60}}\)|\{{\s*{_BY1089}[^{{}}]{{1,60}}\}})')


def no_credit1089(s, whole=True):
    """F1089 (import 2026-12-23 'The Force Unleashed', subtitle "[Tagged By 'Pamar']" from the file's tags): who tagged, ripped, scanned ... the FILE says nothing about the book. The bracket goes,
    a subtitle that is nothing else goes whole (whole=False: a title keeps its words). 'Read by the Author' belongs to other rules. -> text"""
    s = str(s or ''); x = RE_CREDIT_IN1089.sub('', s)
    if x != s: x = re.sub(r'\s{2,}', ' ', x).strip(' -–—:;,')
    if whole: return '' if RE_CREDIT1089.match(x) else x
    return x or s


def clean_subtitle(sub, title, series):
    """F936: 'A Very Short Introduction (Very Short Introductions)' -> without the own series behind it; '...; ungekürzte Lesung' -> without the recording. F973 (import 2026-12-23
    Freakonomics, the file's tag 'Revised Edition' came back with every scan): a subtitle that is nothing but 'Revised / Updated / Expanded Edition' is none; a named edition ('Dunkle Edition') stays; an anniversary does not (F1826). -> subtitle"""
    from ebook_meta import fold
    if RE_ED_ONLY.match(str(sub or '')) or blurb993(sub) or WORLDS and fold(sub) in WORLDS or not (r_ := remark1826(sub)): return ''  # F1084, F1826
    s = RE_SUB_AUDIO.sub('', no_credit1089(r_).strip()).strip()
    if (m := re.match(r'^(.{4,}?)\s*\(([^()]+)\)$', s)) and fold(m[2]) in {fold(n) for n in series}: s = m[1]
    return s


RE_VOL1828 = re.compile(r'(?i)^(.*?)(?:\s*\((?:light )?novel\))?\s*[,:]?\s+(?:vol(?:ume|\.)?|band)\s*#?0*(\d+(?:\.\d+)?)$')


def names1828(A, E, books):
    """F1828 ('Spice and Wolf, Vol. 7' without 'Side Colors', 'Black Summoner: Volume 2' without 'The False Champions', 'Ishura, Vol. 3 / 4 / 6'): a volume called after its series and number has no name, at least three other volumes of the
    series here - and most of them - have one, each its own, as subtitle. Its name stands in the title of the stored Hardcover entry behind the same series and the same number ('Spice and Wolf, Vol. 7: Side Colors') or in the folder the import chain
    named ('The False Champions - Black Summoner, Volume 2'). No request. -> {key: name}"""
    rows, by, out, names = [], {}, {}, {}
    for k, l_, it, m, ser in books:
        v = RE_VOL1828.match(str(m.get('title') or '').strip())
        if not v or it.get('isMissing'): continue
        for n, q in ser:
            if E.num(q) != E.num(v[2]) or not E.series_key732(v[1]) or E.series_key732(v[1]) != E.series_key732(n): continue
            s = (E.series_key732(n), E.lang_of(m.get('language'))); x = by.setdefault(s, {}); sub = str(m.get('subtitle') or '').strip(); x[E.num(q)] = x.get(E.num(q)) or E.fold(sub); rows.append((k, s, E.num(q), it, m, n)); sub and clean_subtitle(sub, str(m.get('title') or ''), [n]) == sub and not re.fullmatch(r'(?i)\W*(?:light novel|vol(?:ume|\.)?\s*\d+)\W*(?:light novel\W*)?', sub) and names.setdefault((s, E.num(q)), sub); break
    for k, s, q, it, m, n in rows:
        if str(m.get('subtitle') or '').strip(): continue
        others = [x for p, x in by[s].items() if p != q]; have = [x for x in others if x and not RE_ED_ONLY.match(x) and not re.search(r'\d', x)]
        if len(set(have)) < 3 or len(set(have)) != len(have) or 2 * len(have) < len(others): continue
        if (s, q) in names: out[k] = names[(s, q)]; continue  # its other edition has it already ('Dum Spiro, Spero: Part 1')
        name = ''; h = str(A.hc_facts(k).get('t') or ''); f = re.sub(r'\s*\{[^{}]*\}\s*$', '', re.sub(r'^\d+(?:\.\d+)?\s+-\s+', '', str(it.get('path') or '').rstrip('/').split('/')[-1]))
        if ': ' in h and s[1] in ('', 'english') and (v := RE_VOL1828.match(h.rpartition(': ')[0].strip())) and E.series_key732(v[1]) == s[0] and E.num(v[2]) == q: name = h.rpartition(': ')[2].strip()
        if not name and ' - ' in f and (v := RE_VOL1828.match(f.rpartition(' - ')[2].strip())) and E.series_key732(v[1]) == s[0] and E.num(v[2]) == q: name = f.rpartition(' - ')[0].strip()
        if len(re.findall(r'[^\W\d_]', name)) < 4 or '_' in name or E.fold(name) in have or (E.series_key732(name) or '').startswith(s[0]) or A.name_key(name) in {A.name_key(x) for x in [*E.author_list732(m.get('authorName')), *str(m.get('narratorName') or '').split(', ')]} or not clean_subtitle(name, str(m.get('title') or ''), [n]) or re.search(r'(?i)\b(?:light novel|audiobook|edition|vol(?:ume)?)\b', name): continue
        out[k] = name; names.setdefault((s, q), name)
    for k, s, q, it, m, n in rows:  # the audiobook and the e-book of the volume alike
        if k not in out and (s, q) in names and not str(m.get('subtitle') or '').strip(): out[k] = names[(s, q)]
    return out


def audible_sub1827(A, a, it, m, ser, other=''):
    """F1827 ('The Better Angels of Our Nature', 'Packing for Mars', 'The Coming Wave' without any subtitle): in non-fiction the subtitle belongs to the title. Audible's own for this very recording (same ASIN, checked by the caller, running time within
    2 %) comes into an empty field as it does for a new book, through the same checks. other: the subtitle of its e-book here - the fuller form of the same words is right ('My Battle with Stephen Hawking to Make the World Safe for
    Quantum Mechanics', Audible leaves Hawking out). -> subtitle or ''"""
    from ebook_meta import fold
    sub, dur, rt = str(a.get('subtitle_raw') or '').strip(), (it.get('media') or {}).get('duration') or 0, a.get('runtime_sec') or 0; md = a.get('meta_raw') or {}; pub = md.get('publisher'); t = str(m.get('title') or '')
    if not sub or not dur or not rt or abs(dur - rt) > 0.02 * rt: return ''
    s = [{'name': n, 'sequence': q} for n, q in ser]; p = pub.get('name') if isinstance(pub, dict) else pub
    x = A.new_book_subtitle(sub, s, md.get('series'), A.map_language(m.get('language')), t, authors=[y for y in str(m.get('authorName') or '').split(', ') if y], publisher=p)
    x = x and clean_subtitle(x, t, [n for n, _ in ser])
    if not x or A.RE_GENERIC_SUBTITLE.fullmatch(x) or len(x.split()) < 3 or RE_EDWORD1827.search(x) or A.sub_repeats667(x, t, s): return ''
    w = [y for y in re.findall(r"[^\W\d_][\w'’-]*", x)[1:] if len(y) > 3]
    if A.map_language(m.get('language')) in (None, '', 'English') and len(w) > 3 and 2 * sum(y[:1].islower() for y in w) >= len(w): return ''  # a sentence of the shop: "A 'fascinating, accessible' guide to thriving in a world our brains weren't made for"
    return other if other and set(fold(x).split()) < set(fold(other).split()) and clean_subtitle(other, t, [n for n, _ in ser]) == other and not RE_EDWORD1827.search(other) else x


RE_EDWORD1827 = re.compile(r'(?i)\b(?:edition|unabridged|abridged|audiobook|bestseller|winner|prize|translation|foreword)\b')



def stored_subtitle(A, k, it, m, title, ser):
    """F973: the subtitle in the title of the book's stored Hardcover entry ('Freakonomics: A Rogue Economist Explores the Hidden Side of Everything') under the checks of the
    new-book fill, for a book whose own subtitle said nothing. No request. -> subtitle or ''"""
    d, g, lang = A.strip_rating_block(m.get('description')), m.get('genres') or [], m.get('language'); s = [{'name': n, 'sequence': q} for n, q in ser]
    hs = d and A.hc_title_tail(A.hc_facts(k).get('t'), title, s, lang)
    hs = hs and A.hc_sub_ok697(hs, {'series': s, 'genres': g, 'description': d}, {'summary': d}, lang, title, [x for x in str(m.get('authorName') or '').split(', ') if x], it.get('path'))
    return hs if hs and not A.sub_repeats667(hs, title, [{'name': n, 'sequence': q} for n, q in ser]) and not A.sub_dropped672(k, hs) else ''


def split2434(title, hc_title, series, lang, slug=''):
    """F2434 ('War: How Conflict Shaped Us', 'Benjamin Franklin: An American Life', 'Cicero: The Life and Times of Rome's Greatest Politician': Audible itself writes the subtitle into the title, the e-book took it from the audiobook): a non-fiction book
    without a series and without a subtitle whose title is Hardcover's title, colon and all. Hardcover's own subtitle field is what stands behind the one colon in 6,799 of 7,048 such records. An edition, a number, a volume behind it is no subtitle.
    -> (title, subtitle) or None"""
    from ebook_meta import fold
    t = re.sub(r'\s+', ' ', str(title or '')).strip(); h = re.sub(r'\s+', ' ', str(hc_title or '')).strip()
    if series or ': ' not in t: return None
    if t.count(': ') > 1:  # 'To Heaven and Back: A Doctor's ... Account ...: A True Story' (address 'to-heaven-and-back'): Hardcover has the same line and calls the page by what stands before the first colon
        a, b = t.split(': ', 1); sl = re.sub(r'-(?:1[89]|20)\d\d$', '', str(slug or ''))
        return (a, b) if len(t) >= 80 and fold(h) == fold(t) and fold(sl) == fold(re.sub(r"['’*]", '', a)) != '' and len(b.split()) > 2 and not re.search(r'(?i)\b(?:edition|volume|vol\.?|band|bd\.?|teil|part|books?|buch|unabridged|collection|ausgabe|summary|box|novel|romance|fantasy|litrpg|thriller|roman|\w+roman)\b|\d+\s*$', t) else None
    if h: ok = h.count(': ') == 1 and [fold(x) for x in t.split(': ')] == [fold(x) for x in h.split(': ')]
    else: ok = re.sub(r'-(?:1[89]|20)\d\d$', '', str(slug or '')); ok = bool(ok) and fold(ok) == fold(re.sub(r"['’*]", '', t))  # older entries kept only the page's address: 'war-how-conflict-shaped-us'
    if not ok: return None
    a, b = t.split(': '); w = b.split()
    if len(w) < 2 or not fold(a) or RE_ED_ONLY.match(b) or clean_subtitle(b, a, []) != b or re.search(r'(?i)\b(?:edition|volume|vol\.?|band|teil|part|book|buch|unabridged|collection|ausgabe)\b|^\d+$', b) or b.isupper() and not a.isupper(): return None
    return a, b


def clean_title(title, sources, series, lang):
    """F937: 'Human Evolution, 2nd Edition' - the edition goes when Audible or Hardcover call the book what remains; 'Three men on the bummel' in the series 'Three Men' -
    a title in small letters is written like its series, when Hardcover has the same words. -> title or None"""
    from ebook_meta import fold, lang_of
    from abs_series import small_words795
    t = str(title or '').strip()
    if (c := RE_EDITION.sub('', t)) != t and fold(c) in {fold(re.split(r':\s', str(x))[0]) for x in sources if x}: return c
    w = t.split(); caps = sum(x[:1].isupper() for x in w)
    if lang_of(lang) == 'english' and len(w) >= 4 and caps * 3 <= len(w) and any(fold(x) == fold(t) for x in sources if x) \
            and any(len(n.split()) > 1 and n.lower() in t.lower() and n not in t and all(x[:1].isupper() for x in n.split()) for n in series):
        return small_words795(' '.join(x[:1].upper() + x[1:] for x in w))
    return None


_NO_WITNESS = frozenset("""about after against along among around because before behind being between book books beyond could every first from have into just last life like many more most much never novel only other over
part roman some story stories such than that their them then there these they this those through true under volume what when where which while whose with within without world year years your eine einen einer eines nach oder ohne
uber vom und unter wenn wird
also been does each even here know made make must none onto some upon were well very both come goes take want ever story tale tales history novella thing things
aber alle allem allen aller alles auch beim beide dann dass dein deine denen denn dich diese diesem diesen dieser dieses doch durch euch ganz gegen geschichte geschichten hatte haben ihre ihren ihrem ihrer immer jede jeder jedes
kein keine leben mehr mein meine mich nicht noch nichts nur schon sein seine seinem seinen seiner sich sind uber viel viele waren warum welt werden wieder wird wurde zwei zwischen
classic classics classical klassiker klassische klassischer klassischen""".split())  # F3583: praise ('1962 sci-fi classic') is no witness for 'Classic Rock'


def sub_backed(sub, *texts):
    """F972 (import 2026-12-23 'The Westing Game' with 'Stories of Faith and Doubt from Atlantic Canada', 'Third Girl' with 'Tercera Muchacha': Hardcover's record itself carries another book's
    subtitle): a subtitle only Hardcover has needs one word of its own in the book's text, genres or series, or in the other edition's title. True = backed, or it has no word that could tell."""
    from ebook_meta import fold
    # the callers take the rating block off; links and tags are no text either, '&uuml;' is a letter
    f = lambda t: [w[:5] for w in fold(re.sub(r'<[^>]+>|https?://\S+', ' ', html.unescape(str(t or '')))).split() if len(w) >= 4 and w not in _NO_WITNESS]
    own = set(f(sub)); return not own or bool(own & {w for t in texts for w in f(t)})


def folder_tail(E, path):
    """The words of the book's own folder ('The Romanovs - The Final Chapter {Geoffrey Howard}'): named after the release, not by this tool."""
    return (E.folder_key739(path) or ('',))[-1]


def partners972(A, E, books, aud):
    """F972: the two editions of one book. -> (keys(k, it, m), {key: texts of the e-books}, {key: subtitles of Hardcover their audiobook has lost}). Partners = the same folder, the same title
    and author, or the same Hardcover book ('The Romanovs' / the e-book 'The Final Chapter' in a folder of its own)."""
    def keys(k, it, m):
        h = A.hc_facts(k).get('id')
        return [x for x in (E.folder_key739(it.get('path')), (E.core_title(m.get('title')), E.person_key871((E.author_list732(m.get('authorName')) or [''])[0])), h and ('hc', str(h))) if x]
    texts, lost = {}, {}
    # F3583 ('Fuzzy Nation': the chain brought the e-book an hour after Hardcover's 'Classic Rock' was written to the audiobook, with a copy of its data): a subtitle that came after ours and is the same is no second witness; nor is it the book's own once ours was taken off again
    ms = lambda j: __import__('datetime').datetime.fromisoformat(str(j.get('ts')).replace('Z', '+00:00')).timestamp() * 1000 if j.get('ts') else 0; ours = {}
    for k, _, it, m, _ in books:
        if k in aud and (j := A.journal_last(k, 'subtitle') or {}).get('source') in ('hardcover_subtitle', 'main_fields924') and ms(j):
            for q in keys(k, it, m): ours[q] = (E.fold(j.get('new') or j.get('old')), ms(j), not j.get('new'))
    def copied(k, it, m):
        s = E.fold(m.get('subtitle')); return bool(s and it.get('addedAt')) and any((o := ours.get(q)) and o[0] == s and (float(it['addedAt']) < o[1] if o[2] else float(it['addedAt']) > o[1]) for q in keys(k, it, m))
    for k, _, it, m, _ in books:
        if k in aud:
            j = A.journal_last(k, 'subtitle') or {}
            x = j.get('new') if j.get('source') == 'hardcover_subtitle' else j.get('old') if j.get('source') == 'main_fields924' and not j.get('new') else ''
            if x and not str(m.get('subtitle') or '').strip():
                for q in keys(k, it, m): lost.setdefault(q, set()).add(E.fold(x))
            continue
        # its subtitle speaks only when it was not written by us (a copy of the audiobook's proves nothing); the title it had before ours, too
        t = [m.get('title'), (A.journal_last(k, 'title') or {}).get('old'), folder_tail(E, it.get('path')), A.strip_rating_block(m.get('description')), *(m.get('genres') or []), '' if A.journal_last(k, 'subtitle') or copied(k, it, m) else m.get('subtitle')]
        if copied(k, it, m) and not A.journal_last(k, 'subtitle'): lost.setdefault(('copy', k), set())
        for q in keys(k, it, m): texts.setdefault(q, []).extend(t)
    return keys, texts, lost


def wrong_sub972(A, E, k, it, m, aud, keys, texts, lost):
    """Hardcover's subtitle of another book: in the audiobook when nothing speaks for it (also when a scan has put the one we cleared back), in the e-book when it is the copy of one its
    audiobook has lost. No description = nothing to judge by."""
    sub = str(m.get('subtitle') or ''); j = A.journal_last(k, 'subtitle') or {}
    if k not in aud: return (j.get('source') in ('ebook_twin725', 'ebook_hc725', 'ebook_moved803') and j.get('new') == sub or ('copy', k) in lost) and any(E.fold(sub) in lost.get(q, ()) for q in keys(k, it, m))
    if not (j.get('source') == 'hardcover_subtitle' and j.get('new') == sub or j.get('source') == 'main_fields924' and j.get('old') == sub and not j.get('new')): return False
    d = A.strip_rating_block(m.get('description'))
    return bool(d) and not sub_backed(sub, d, *(m.get('genres') or []), m.get('seriesName'), folder_tail(E, it.get('path')), *(t for q in keys(k, it, m) for t in texts.get(q, ())))


RE_ART1083 = re.compile(r'(?i)^(?:the|an?|der|die|das)\s+')
RE_PLAY1087 = re.compile(r'(?i)hörspiel|\bradio (?:play|drama)\b|\bdramati[sz](?:ation|ed)\b')


RE_NOPLAY1087 = re.compile(r'(?i)dramati[sz]ed adaptation|graphic\s?audio')  # the novel itself with a cast: Audible names its authors, never the adapter


def worlds1084(names, had=()):
    """F1084 ('Sabbat War', 'Voice of Command' with Audible's subtitle 'Warhammer 40,000'): the world behind the colon of three or more series of the library ('Dark Imperium: Warhammer
    40,000', 'Ciaphas Cain: Warhammer 40,000') says nothing about one book. A title a book of its own has is none. Review: two series or a single word are no proof
    (159,578 Audible books: 'Legacy', 'Homecoming', 'Season One', 'Next Generation', 'Most Wanted' stand behind two series each); one that counted (had) stays with two. -> {fold(name)}"""
    from ebook_meta import fold
    by = {}
    for n in names:
        a, s, b = str(n).rpartition(': ')
        if s and fold(b): by.setdefault(fold(b), set()).add(fold(a))
    return {k for k, v in by.items() if ' ' in k and len(v) >= (2 if k in had else 3)}


def old1085(year):
    """F1085: first published 15 years ago or more - by then a second volume is known to the sources; the first volume of a new series keeps its series."""
    y = str(year or '')[:4]; return y.isdigit() and 0 < int(y) <= time.localtime().tm_year - 15


def plain1083(title, hc, text):
    """F1083 ('Soul of an Octopus', 'Making of the Atomic Bomb', as Audible has them): the article is missing. Hardcover alone errs as often as not ('The First King of Shannara', 'The Dragon
    Keeper'), so the book's own text has to write the name with its article, too, and never without. Three words or more: 'The World ...' stands in any text. -> title or None"""
    from ebook_meta import fold
    head = re.split(r':\s', str(title or ''))[0]; art = RE_ART1083.match(str(hc or ''))
    if not art or RE_ART1083.match(head) or len(head.split()) < 3 or fold(re.split(r':\s', str(hc)[art.end():])[0]) != fold(head): return None
    a = art[0].strip().capitalize(); t = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>|https?://\S+', ' ', html.unescape(str(text or ''))))
    w = re.escape(head); n = len(re.findall(rf"(?<!\w){w}(?!\w)", t))
    return f'{a} {title}' if n and n == len(re.findall(rf"(?<!\w){a} {w}(?!\w)", t)) else None


def article2552(title, hc, aud=(), files=(), covers=(), text='', german=False):
    """F2552 (the whole stock, both editions together: 63 books whose sources write the article differently, judged one by one): the title has an article Hardcover does not have, or the other way round. Hardcover alone errs ('The Ashes of Prospero', 'Adventures of Tom Bombadil'),
    so the sources are counted: Hardcover, the e-book's own file, the cover of each edition, the text, Audible. Three or more against the present title;
     - an article comes in when a cover shows it and more sources have it than not ('The Dangerous Gift', 'The Path to Peace');
       F3520: for "The" Hardcover and one more witness (cover, text, Audible; not the file) are enough, when they are more than those against it.
         The text ('... into the Dark Forest') counts only when Audible does not write the title without 'The'; not for German books ('Shining').
     - an article goes out when at least two more are without it ('Iron Dragoons', 'Duchess of Terra'): both forms can be in print ('The Taggerung' in Britain, 'Taggerung' in America) - then the title stays.
    covers: `cover_text.article2552`. -> title or None"""
    from ebook_meta import fold
    cut = lambda t: re.split(r':\s|\s[(\[]', re.sub('[“”"]', '', str(t or '')).strip())[0].strip(); art = lambda t: (RE_ART1083.match(cut(t)) or [''])[0].strip().lower(); core = lambda t: fold(RE_ART1083.sub('', cut(t)))
    c, p, h = core(title), art(title), art(hc)
    if c and core(hc) == c and not p and not h and 'the' in covers and any(core(x) == c and art(x) == 'the' for x in files): return f'The {title}'  # F3324 ('Guns of Tanith'): Hardcover and Audible leave the article out, the publisher's cover AND the e-book's own file have it; the original title keeps its 'The'
    if not c or core(hc) != c or p == h or p and h: return None  # 'A' against 'The': two books may be called so
    said = [h, *(art(x) for x in {fold(cut(y)): y for y in files}.values() if core(x) == c), *(art(x) for x in {fold(cut(y)): y for y in aud}.values() if core(x) == c), *(x for x in covers if x), *([''] if '' in covers else [])]  # review: a cover without an article is a weak word (a small 'the' is often not read) and both editions have the same picture: one voice
    w = re.escape(RE_ART1083.sub('', cut(title))); t = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>|https?://\S+', ' ', html.unescape(str(text or '')))); n, m = len(re.findall(rf"(?<!\w){w}(?!\w)", t)), len(re.findall(rf"(?i:(?<!\w){p or h}) {w}(?!\w)", t))
    if n: said.append((p or h) if (m if p else 2 * m >= n) else '')  # one 'the Taggerung' in the text speaks for the article that is there
    yes, no = said.count(h), said.count(p)
    if h == 'the' and not german and yes >= 2 and yes > no and ('the' in covers or any(core(x) == c and art(x) == 'the' for x in aud) or n and said[-1] == 'the' and not any(core(x) == c and art(x) != 'the' for x in aud)): return f'The {title}'  # F3520 ('The Dangerous Gift', 'The Seventh Realm'): right after the import Hardcover and ONE more witness have to do - the cover, the text or Audible -, more than are against it. The file alone is none: it comes from the same shops as Hardcover's entry ('The First King of Shannara', both wrong)
    if yes < 3 or yes <= no or (h and h not in covers) or (p and (yes < no + 2 or p in covers or any(core(x) == c and art(x) == p for x in files))): return None  # review: an article the e-book's own file or a cover shows is never taken off
    return f'{h.capitalize()} {title}' if h else (x := RE_ART1083.sub('', title))[:1].upper() + x[1:]


def split1082(title, sub, slug):
    """F1082: (title, subtitle) of 'Collapse: How Societies Choose to Fail or Succeed', when Hardcover's address of the book is its title alone ('collapse', also with a year or number
    behind it for a second book of that name). -> pair or None"""
    if str(sub or '').strip(): return None
    for x in re.finditer(r':\s+', str(title or '')):
        a, b = title[:x.start()].strip(), title[x.end():].strip()
        w = re.sub(r"['’]", '', __import__('abs_series').fold_accents(a).lower()); w = re.sub(r'[^a-z0-9]+', '-', w).strip('-')
        if re.match(r'(?i)(?:\d|(?:books?|vol(?:ume)?s?|b(?:and|d)|teil|part|[ivx]+)\b)', b): return None  # which volume it is, not what it is about
        if a and b and w and re.fullmatch(re.escape(w) + r'(?:-\d{4})?', str(slug or '')): return a, b
    return None


def orders1101(A, E, books, aud, info):
    """F1101 ('Threat Vector': audiobook Greaney, Clancy, e-book Clancy, Greaney; 'Guernsey': Barrows / Shaffer): the two editions of a book name the same authors in another order. One source
    alone errs as often as not (Hardcover: Straub before King; Audible: whom it lists first), so: (1) two other books or more of the series with exactly these authors, all in one order;
    (2) else Hardcover's order, when the e-book's own file has the same and no other volume another one. Hardcover and Audible together prove nothing (review: 'Threat Vector' - both name Greaney
    first, the cover says 'Tom Clancy with Mark Greaney'; Hardcover takes its editions from the shops). Nothing else is touched. -> {key: [names]}"""
    P = E.person_key871; au = {k: E.author_list732(m.get('authorName')) for k, _, _, m, _ in books}; ks = {k: tuple(P(x) for x in v) for k, v in au.items()}; grp, sers, out = {}, {}, {}
    for k, _, it, m, ser in books:
        if len(set(ks[k])) < 2 or len(set(ks[k])) != len(ks[k]): continue
        grp.setdefault((E.fold(m.get('title')), frozenset(ks[k]), E.lang_of(m.get('language'))), []).append((k, it, ser))
        for n, q in ser: sers.setdefault((E.series_key732(n), frozenset(ks[k])), {}).setdefault(E.num(q) if q else E.fold(m.get('title')), set()).add(ks[k])  # by number: a volume and its translation are one
    opf = None
    for (t, who, _), v in grp.items():
        if len({ks[k] for k, *_ in v}) < 2 or len({k in aud for k, *_ in v}) < 2: continue
        best, seen = None, set()
        for s in {E.series_key732(n) for _, _, ser in v for n, _ in ser} - {''}:
            own = {t} | {E.num(q) for _, _, ser in v for n, q in ser if q and E.series_key732(n) == s}; o = [x for w, x in sers.get((s, who), {}).items() if w not in own]; seen.update(*o)
            if len(o) >= 2 and len(set().union(*o)) == 1 and (x := next(iter(o[0]))) in {ks[k] for k, *_ in v}: best = x  # an order one of the two editions has, never a third
        if not best:
            if opf is None: opf = A.rw_json(os.path.join(A.SCRIPT_DIR, E.OPF_FILE871), track=False) or {}
            keys = lambda x: tuple(P(y) for y in (re.split(r'\s*;\s*|,\s+', x) if isinstance(x, str) else x or ()) if y)
            hc = {q for k, *_ in v if frozenset(q := keys(info[k]['hca'])) == who}
            two = {keys('; '.join(str(x) for x in (opf.get(it['id']) or {}).get('a') or ())) for k, it, _ in v if k not in aud}
            if len(hc) == 1 and hc & two and seen <= hc: best = next(iter(hc))
        for k, *_ in v if best else ():
            if ks[k] != best: out[k] = sorted(au[k], key=lambda x: best.index(P(x)))
    return out


def wider1244(A, E, books):
    """F1244 ("Two's Company" without a number in 'The First Law Trilogy', Hardcover: 'First Law World'): the stock has the narrow series twice, once as part of a wider one. A book without a number in our series a goes
    to our series b when Hardcover names b for it and not a, and b holds every numbered volume of a (two or more) and others besides. Audible names a: it stays. -> {key: (a, b, Hardcover's number or None)}"""
    from abs_series import umbrella_series692
    P, vol, out = E.person_key871, {}, {}
    who = lambda m: (E.core_title(m.get('title')), P((E.author_list732(m.get('authorName')) or [''])[0]))
    for k, l_, _, m, ser in books:
        for n, q in ser: vol.setdefault((l_, n), {}).setdefault(bool(q), set()).add(who(m))
    for k, l_, _, m, ser in books:
        for a, q in ser:
            if q or umbrella_series692(a) or len(vol[l_, a].get(True, ())) < 2 or not (h := A.hc_facts(k)).get('id'): continue
            says = [z for t in (str((((A.RESULTS.get(k) or {}).get('compare') or {}).get('Reihe') or ['', '', ''])[-1]), str(((E.answer_get855(E.key863(h['id'])) or {}).get('b') or ['', ''])[-1])) for z in E.source_series859(t)]
            says += [(x.get('name'), '') for x in (((A.SOURCE_STATE.get(k) or {}).get('aud') or {}).get('meta_raw') or {}).get('series') or [] if isinstance(x, dict) and E.same_series859(x.get('name'), a)]
            if any(E.same_series859(s, a) or E.same_series859(s, n) for s, _ in says for n, _ in ser): continue
            b = {(n, p) for s, p in says for l2, n in vol if l2 == l_ and E.fold(n) == E.fold(s) and vol[l_, a][True] < vol[l2, n].get(True, set())}
            if len(b) == 1: out[k] = (a, *next(iter(b)))
    return out


def order_kept1101(A, key, title, cur):
    """F1101: run() put this book's authors into the order cur - Audible's first name does not go in front again."""
    from ebook_meta import fold
    e = STATE.get(key) or {}
    return bool(e.get('ord')) and fold(title) == fold(e.get('t')) and [A.name_key(x) for x in cur or []] == e['ord']


def stock1082(A, E, books, aud):
    """F1082-F1087: what the stored answers of BOTH editions prove about a work, so that the audiobook and the e-book never get two answers. books as in run().
    -> {None: the keys a source puts into a series, key: {'title', 'subtitle', 'sub_off', 'so1', 'off': {series: number}, 'noau': [author keys]}}
    F1082 non-fiction only (a novel's colon belongs to its name, and there 'nova-terra' is whichever volume came first): the title holds the subtitle, too. The audiobook is as Audible's record of
      it says; the e-book goes with its audiobook, without one Hardcover's address decides (split1082). A title that Audible itself writes in one stays, in both editions.
    F1084 a subtitle that is only the name of a world, or the title of another book of the author in the same series ('The Fork, the Witch, and the Worm': 'Eragon').
    F1085 ('Tigana' #1, 'Die unendliche Geschichte' #1, from the import's folder): a series called like its only book, although Audible's verified record and Hardcover's entry name none.
      F931 has those without a number; here both sources must have answered ('Jaws' #1 is Audible's). Review: of the three books here on which both are silent one IS the first
      volume of a series ('Even If This Love Disappears Tonight', 2019) - so only a book first published 15 years ago or more (old1085), and the series may come back as soon as a source names it.
    F1086 ('The Maze Runner Files' beside 'The Maze Cutter', both The Maze Runner #6): one number, two works - Audible or Hardcover give it to the other one, and Hardcover lists this one in
      the series without a number. Only the folder had it.
    F1087 ('Passagier 23': 'Das ungekürzte Hörspiel' by Fitzek and Johanna Steiner, who wrote the radio play): a verified radio play names somebody Hardcover's entry of the book does not know
      and who has no other book here -> no author, in either edition."""
    from abs_series import umbrella_series692
    P = E.person_key871; out, info, by, au_n, nums = {}, {}, {}, collections.Counter(), {}
    first = lambda m: P((E.author_list732(m.get('authorName')) or [''])[0])
    head = lambda t: E.fold(re.split(r':\s', str(t or ''))[0])
    held = {}
    for k, l_, it, m, ser in books:
        t = str(m.get('title') or ''); c = ((A.RESULTS.get(k) or {}).get('compare') or {}) if k in aud else {}; a = (A.SOURCE_STATE.get(k) or {}).get('aud') or {} if k in aud else {}
        ok = bool(k in aud and (A.RESULTS.get(k) or {}).get('status') == 'ok' and a.get('asin') and a['asin'] == m.get('asin')); h = A.hc_facts(k)
        last = lambda f: str((c.get(f) or [''])[-1] or '')
        info[k] = dict(t=t, a=a if ok else {}, h=h, hct=str(h.get('t') or last('Titel')), hca=last('Autor'), hcs=last('Reihe'), w=(E.fold(t), first(m)))
        by.setdefault(info[k]['w'], []).append(k); by.setdefault(('head', head(t), first(m)), []).append(k)
        if f_ := E.folder_key739(it.get('path')): by.setdefault(('folder', f_), []).append(k)
        for x in {P(x) for x in E.author_list732(m.get('authorName'))}: au_n[x, E.core_title(t)] += 1
        for n, q in ser:
            held.setdefault(E.series_key732(n), set()).add(E.fold(t))
            if q and not umbrella_series692(n): nums.setdefault((E.series_key732(n), E.num(q)), []).append((k, n, m))
    works = collections.Counter(x for x, _ in au_n); give = lambda k, **v: out.setdefault(k, {}).update(v)
    aud_ser = lambda i: [(x.get('name'), E.num((re.search(r'\d+(?:\.\d+)?', str(x.get('part') or '')) or [''])[0])) for x in (i['a'].get('meta_raw') or {}).get('series') or [] if isinstance(x, dict)]
    titles = {}  # the title of another volume: only with another number (the other edition may be called like this one's subtitle)
    for _, _, _, m, ser in books:
        for n, q in ser: titles.setdefault((first(m), E.series_key732(n), E.fold(m.get('title'))), set()).add(E.num(q))
    other = lambda m, sub, ser: any(E.num(q) and (v := titles.get((first(m), E.series_key732(n), E.fold(sub)))) and all(v) and E.num(q) not in v for n, q in ser)
    named = lambda k: bool(aud_ser(info[k]) or info[k]['hcs'] or info[k]['h'].get('sp') or hc_pairs991(A, E, k))  # a source puts this edition into a series
    lists = {E.series_key732(n) for n in getattr(A, 'SERIES_ASINS', None) or ()}  # the series Audible has
    rows2552 = {k: (it, m) for k, _, it, m, _ in books}; opf2552 = []
    def by_sources2552(k, t, hct, same):
        CT = __import__('cover_text')
        if not opf2552: opf2552.extend([A.rw_json(os.path.join(A.SCRIPT_DIR, E.OPF_FILE871), track=False) or {}, CT._S['d'] or A.rw_json(os.path.join(A.SCRIPT_DIR, CT.STORE), track=False) or {}, (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}])  # never CT.store(): before its begin() it would keep an empty one
        x, at = (opf2552[1].get(f) or {} for f in ('x', 'i'))
        if any((A.HC_CACHE.get(y) or {}).get('id') and info[y]['hct'] and bool(RE_ART1083.match(info[y]['hct'])) != bool(RE_ART1083.match(hct)) for y in same): return None  # Hardcover has the two editions as two books, in two forms
        c = [CT.article2552((x.get((at.get(rows2552[y][0]['id']) or ['', ''])[1]) or {}).get('x'), RE_ART1083.sub('', t)) for y in same]
        c += [z for y in same if y not in aud if (z := (opf2552[2].get(y) or {}).get('ta')) is not None]  # F3544: the file's own title page counts like a cover
        return article2552(t, hct, [info[y]['a'].get('title_raw') for y in same if y in aud], [x_ for y in same if y not in aud for o_ in [opf2552[0].get(rows2552[y][0]['id']) or {}] for x_ in (o_.get('t'), *(z_.strip() for a_ in o_.get('a') or () for z_ in str(a_).split('#')))], c, A.strip_rating_block(m_.get('description')) if (m_ := rows2552[k][1]) else '', E.lang_of((m_ or {}).get('language')) == 'german')
    for k, l_, it, m, ser in sorted(books, key=lambda x: x[0] not in aud):  # the audiobooks first
        try:
            i, t, sub = info[k], info[k]['t'], str(m.get('subtitle') or ''); a = i['a']; same = by[i['w']]; s = None
            if '/non_fiction' in str(it.get('path')) and ': ' in t and not sub:
                if a:
                    s = next(((t[:x.start()], t[x.end():]) for x in re.finditer(r':\s+', t) if E.fold(a.get('title_raw')) == E.fold(t[:x.start()]) and E.fold(a.get('subtitle_raw')) == E.fold(t[x.end():])), None)
                elif k not in aud:
                    tw = [x for x in [*(by.get(('folder', E.folder_key739(it.get('path')))) or ()), *by[('head', head(t), first(m))]] if x in aud]
                    rest = lambda x: E.fold(x) if x else ''
                    alone = all(info[x]['w'] == i['w'] for x in by[('head', head(t), first(m))]) and not any(E.fold(n) == head(t) for n, _ in ser)
                    s = split1082(t, sub, i['h'].get('slug')) if not tw and alone else None  # the only book of that name, not a volume of a series called so
                    if tw:
                        g = out.get(tw[0]) or {}; tm = next(x[3] for x in books if x[0] == tw[0]); tt, ts = g.get('title', tm.get('title')), g.get('subtitle', tm.get('subtitle'))
                        a_, b_ = rest(ts), rest(t.split(': ', 1)[1]); fits = tw[0] in (by.get(('folder', E.folder_key739(it.get('path')))) or ()) or bool(a_ and b_ and (a_.startswith(b_) or b_.startswith(a_)))
                        # by the name alone it may be another book ('Sapiens: A Graphic History' beside 'Sapiens: A Brief History of Humankind')
                        if fits and E.fold(tt) == head(t) and E.fold(tt) != E.fold(t): s = (tt, ts or t.split(': ', 1)[1])
                else: s = None
                if s: give(k, title=s[0], subtitle=s[1])
            if x := plain1083(t, i['hct'], A.strip_rating_block(m.get('description'))):
                for y in same: give(y, title=x)
            elif not s and i['hct'] and (E.fold(RE_ART1083.sub('', t)) or 0) == E.fold(RE_ART1083.sub('', i['hct'].split(': ')[0])) and not (RE_ART1083.match(t) and RE_ART1083.match(i['hct'])) and (x := by_sources2552(k, t, i['hct'], same)):  # F2552; F3324: also when neither has one
                for y in same: give(y, title=x)
            # F1100 (import 2026-12-23: 'CATCH-22', 'Infernal Battalion' - the e-book task put them right only later, the file kept them): Hardcover's spelling of the same title, an article only when the other edition has it
            elif not s and (x := E.better_title875(t, i['hct'], lambda: next((info[y]['t'] for y in same if (y in aud) != (k in aud) and len(info[y]['t']) > len(t)), ''))):
                for y in same: give(y, title=x)
            if sub and (E.fold(sub) in WORLDS or other(m, sub, ser) and E.fold(sub) != E.fold(t) and not any(E.fold(sub) == E.fold(n) for n, _ in ser)): give(k, sub_off=True)
            if named(k): out.setdefault(None, set()).update(same)
            if a and old1085(m.get('publishedYear')) and not any(named(y) for y in same) and E.series_key732(ser[0][0] if ser else '') not in lists and len(ser) == 1 and E.num(ser[0][1]) == '1' and E.fold(ser[0][0]) == E.fold(t) and held[E.series_key732(ser[0][0])] == {E.fold(t)} and not aud_ser(i) and i['h'].get('id') and i['hct'] and not i['hcs'] and not i['h'].get('sp') and not hc_pairs991(A, E, k):
                for y in same: give(y, so1=ser[0][0])
            if a and RE_PLAY1087.search(x_ := f"{a.get('title_raw')} {a.get('subtitle_raw')}") and not RE_NOPLAY1087.search(f"{x_} {m.get('publisher')}") and i['hca']:
                mine, his = [P(x) for x in E.author_list732(m.get('authorName'))], {P(x) for x in i['hca'].split(', ')}; no = [x for x in mine if x not in his and works[x] == 1]
                if no and set(mine) & his and len(no) == len(set(mine) - his):
                    for y in same: give(y, noau=no)
        except Exception as e: logging.debug(f"stock1082: {k} ({type(e).__name__}: {e})")
    for k, x in orders1101(A, E, books, aud, info).items(): give(k, order=x)
    def says(k, n):  # the numbers a source gives this book in this series; '' = it stands there without one
        i = info[k]; v = {q for s, q in aud_ser(i) if E.same_series859(s, n)} | {q for s, q in hc_pairs991(A, E, k) if E.same_series859(s, n)}
        for x in (i['hcs'], str(((E.answer_get855(E.key863(i['h']['id'])) or {}).get('b') or ['', ''])[-1]) if i['h'].get('id') else ''):
            for s, q in E.source_series859(x): 
                if E.same_series859(s, n): v.add(q)
            if x and '#' not in x and E.same_series859(x, n): v.add('')
        return v
    for (s, q), v in nums.items():
        w = {}
        for k, n, m in v: w.setdefault(E.core_title(m.get('title')), []).append((k, n, m))
        if len(w) < 2: continue
        say = {c: set().union(*(says(k, n) for k, n, _ in x)) for c, x in w.items()}
        for c, x in w.items():
            if say[c] == {''} and any(q in say[o] and E.lang_of(w[o][0][2].get('language')) == E.lang_of(x[0][2].get('language')) for o in w if o != c):
                for k, n, _ in x: give(k, off={n.lower(): q})
    return out


def guard(A, key, up, old, source=''):
    """What run() settled for this book is not written back (guard867). -> updates"""
    if 'publisher' in up and market_back1240(A, key, up['publisher']): up = {f: v for f, v in up.items() if f != 'publisher'}
    from ebook_meta import fold, series_key732
    e = STATE.get(key) or {}
    if e.get('was') and up.get('title') and fold(up['title']) == e['was'] and fold(old.get('title')) == fold(e.get('t')):  # F1082 / F1083
        up = {f: v for f, v in up.items() if f != 'title'}
    if fold(up.get('title') or old.get('title') or e.get('t')) != fold(e.get('t')): e = {}  # another book in this entry now
    if e.get('ni') and up.get('isbn') and refused_in1311(A, e, up['isbn'], source): up = {f: v for f, v in up.items() if f != 'isbn'}  # F1311
    if isinstance(up.get('series'), list):
        q = lambda x: str(x.get('sequence') or '').strip(); ent = lambda L: sorted((str(x.get('name')), q(x)) for x in L or [] if isinstance(x, dict))
        s = [{**x, 'sequence': None} if isinstance(x, dict) and q(x) and series_key732(x.get('name')) in NO_NUMBER else x for x in up['series']]
        s = [x for x in s if not (isinstance(x, dict) and (not q(x) or e.get('so1') and q(x) == '1') and str(x.get('name') or '').lower() in e.get('so', ()))]  # F931 / F1085
        if e.get('off'): s = [{**x, 'sequence': None} if isinstance(x, dict) and q(x) and e['off'].get(str(x.get('name') or '').lower()) == q(x) else x for x in s]  # F1086
        if e.get('num'):  # F991: Audible's 'Threshold Universe' without a number does not take the proved one off
            have = {(str(x.get('name') or '').lower(), q(x)) for x in old.get('series') or [] if isinstance(x, dict)}
            s = [{**x, 'sequence': n} if isinstance(x, dict) and not q(x) and (n := e['num'].get(str(x.get('name') or '').lower())) and (str(x['name']).lower(), n) in have else x for x in s]
        if ent(s) != ent(up['series']):
            up = {**up, 'series': s}
            if ent(s) == ent(old.get('series')): up.pop('series')
    if e.get('noau') and isinstance(up.get('authors'), list):  # F1087
        nm = lambda x: str((x.get('name') if isinstance(x, dict) else x) or ''); au = [x for x in up['authors'] if A.name_key(nm(x)) not in e['noau']]
        if au and len(au) != len(up['authors']):
            up = {**up, 'authors': au}
            if [nm(x) for x in au] == [nm(x) for x in old.get('authors') or []]: up.pop('authors')
    if e.get('ord') and isinstance(up.get('authors'), list):  # F1101
        nm = lambda v: [A.name_key(str((x.get('name') if isinstance(x, dict) else x) or '')) for x in v or []]
        if nm(old.get('authors')) == e['ord'] != nm(up['authors']) and sorted(nm(up['authors'])) == sorted(e['ord']): up = {f: v for f, v in up.items() if f != 'authors'}
    if e.get('nar') and isinstance(up.get('narrators'), list):
        n = list(dict.fromkeys(e['nar'].get(x, x) if isinstance(x, str) else x for x in up['narrators']))
        if n != up['narrators']:
            up = {**up, 'narrators': n}
            if n == list(old.get('narrators') or []): up.pop('narrators')
    return up


def load(A):
    STATE.clear(); d = A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), track=False); ok = {'t': str, 'so': list, 'nar': dict, 'num': dict, 's': list, 'gr': str, 'was': str, 'so1': bool, 'off': dict, 'noau': list, 'ord': list, 'ni': list}
    # only what has the right form: guard() stands in every write of the run
    STATE.update({k: {f: v for f, v in e.items() if isinstance(v, ok.get(f, ()))} for k, e in (d.items() if isinstance(d, dict) else ()) if isinstance(e, dict)})
    NO_NUMBER.clear(); NO_NUMBER.update(x for x in (STATE.get('no_number') or {}).get('s') or () if isinstance(x, str))
    WORLDS.clear(); WORLDS.update(x for x in (STATE.get('worlds') or {}).get('s') or () if isinstance(x, str))


def run(A, E, ebooks, audio, dry, st, only=None):
    """All of it over the listing [(library id, item)]. only: the item ids of a quick run (nothing else is written)."""
    Q = __import__('abs_series'); A.journal_last('', 'title'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; P = E.person_key871
    books = [(f"{l_}_{it['id']}", l_, it, md(it), [(n, q) for n, q in A.split_series_name(md(it).get('seriesName') or '', E.lib_series_names732(l_)) if n]) for l_, it in [*audio, *ebooks]]
    aud = {f"{l_}_{it['id']}" for l_, it in audio}; names = lambda m: [n for n in str(m.get('narratorName') or '').split(', ') if n]
    keys = lambda ser: {E.series_key732(n) for n, _ in ser} - {''}
    NO_NUMBER.clear(); aud_no, hc_no = numbered_at_source(A); NO_NUMBER.update(unnumbered([(E.fold(m.get('title')), ser) for _, _, _, m, ser in books], aud_no))
    had_ = set(WORLDS); WORLDS.clear(); WORLDS.update(worlds1084({n for *_, ser in books for n, _ in ser}, had_) - {E.fold(m.get('title')) for _, _, _, m, _ in books})
    p1082 = stock1082(A, E, books, aud); named1085 = p1082.pop(None, ())  # the works a source puts into a series
    alone = title_series([(k, m.get('title'), ser) for k, _, _, m, ser in books], aud_no | hc_no)
    seen = collections.Counter((n, o) for e in STATE.values() for n, o in (e.get('nar') or {}).items())
    one = same_people([(k, names(m), keys(ser), {P(a) for a in E.author_list732(m.get('authorName'))}, Q.spell_key790(m.get('publisher') or '')) for k, _, _, m, ser in books if k in aud],
                      {n: o for (n, o), c in seen.items() if c >= 2 and len(n.split()) > len(o.split())}, cast_texts1370([(m.get('publisher'), m.get('description')) for k, _, _, m, _ in books if k in aud]))
    once = {}
    for k, _, _, m, _ in books:
        if k in aud and RE_ASIN.fullmatch(str(o := (A.journal_last(k, 'isbn') or {}).get('old') or '')): once.setdefault(o, set()).add(E.fold(m.get('title')))
    alien = foreign_asins([(k, m.get('title'), [P(a) for a in E.author_list732(m.get('authorName'))], keys(ser), m.get('asin'), m.get('subtitle')) for k, _, _, m, ser in books if k not in aud], once)
    editions = collections.Counter((l_, E.fold(RE_EDITION.sub('', str(m.get('title') or '').strip()))) for _, l_, _, m, _ in books)  # F937: 1st and 2nd edition side by side keep their names
    held = {}
    for _, _, _, m, ser in books:
        for n, _ in ser: held.setdefault(E.fold(n), set()).add(E.fold(m.get('title')))
    now = {k: E.fold(m.get('title')) for k, _, _, m, _ in books}
    vol = {k: (m, it) for k, _, it, m, _ in books}
    def doubt991(k, n, p):  # what another volume proves counts for the series, not for this title: a part, a translation and another order stay a doubt; a book called like its series is its #1
        m, it = vol[k]; fo = E.folder_number858(it); c = ((A.RESULTS.get(k) or {}).get('compare') or {}).get('Reihe') or []; h = A.hc_facts(k)
        return E.number_doubt915(n, p, m.get('title'), m.get('subtitle'), fo, str(h.get('t') or m.get('title')), '', E.source_series859(c[1]) if len(c) > 1 else (), int(p == '1' and E.fold(n) == E.fold(m.get('title'))))
    def box991(k):
        t, sub = (str(vol[k][0].get(f) or '') for f in ('title', 'subtitle')); return ' / ' in t or bool(A.is_boxset_title(t) or E.RE_OMNI759.search(t) or A.is_boxset_subtitle(sub))
    open991 = {E.series_key732(n) for *_, ser in books for n, q in ser if not q and not Q.umbrella_series692(n)} - NO_NUMBER  # the kept answers are read only for these series
    no991 = numbers991([(k, m.get('title'), {P(a) for a in E.author_list732(m.get('authorName'))}, ser, hc_pairs991(A, E, k)) for k, _, _, m, ser in books if keys(ser) & open991], doubt991, E.left_alone915, box991)
    p994 = {}  # F994: {folder / title and author: names of the edition}
    nf1243 = lambda it: '/non_fiction' in str(it.get('path'))
    ed994 = lambda it, m: [E.folder_key739(it.get('path')), (E.core_title(m.get('title')), P(RE_DR994.sub('', (E.author_list732(m.get('authorName')) or [''])[0])))]
    for _, _, it, m, _ in books:
        for q in ed994(it, m):
            if q: p994.setdefault(q, set()).update([*names(m), *E.author_list732(m.get('authorName'))])
    p972 = partners972(A, E, books, aud)  # F972
    wide = wider1244(A, E, books)
    v1828 = names1828(A, E, books)
    split2434_, stay = {}, set()  # F2434: both editions in the same round, or none (the e-book copies its audiobook's title: ebook_twin725)
    for k, l_, it, m, ser in books:
        t = str(m.get('title') or '')
        if ': ' not in t: continue
        q = (E.fold(t), P((E.author_list732(m.get('authorName')) or [''])[0])); h = A.hc_facts(k)
        if x := split2434(t, h.get('t'), ser, m.get('language'), h.get('slug')): split2434_.setdefault(q, x)
        if ser or not nf1243(it) and t.count(': ') == 1 or str(m.get('subtitle') or '').strip() or editions[(l_, E.fold(t.split(': ')[0]))] or any(held_(A, Q, k, it, f) for f in ('title', 'subtitle')): stay.add(q)
    split2434_ = {q: x for q, x in split2434_.items() if q not in stay}
    sub1827 = {q: str(m['subtitle']).strip() for k, _, it, m, _ in books if k not in aud and nf1243(it) and str(m.get('subtitle') or '').strip() for q in ed994(it, m) if q}
    new = {k: dict(e) for k, e in STATE.items() if k not in ('no_number', 'worlds') and now.get(k, E.fold(e.get('t'))) == E.fold(e.get('t'))}  # a book that is not listed keeps its entry
    for k, e in new.items():
        if any(held.get(E.fold(n), set()) - {E.fold(e['t'])} for n in e.get('so', ())) or e.get('so1') and k in named1085: e.pop('so'); e.pop('so1', None)  # another volume has come, or a source names it now: a real series
    if NO_NUMBER: new['no_number'] = {'s': sorted(NO_NUMBER)}
    if WORLDS: new['worlds'] = {'s': sorted(WORLDS)}
    link = lambda k, m: [u for u in (A.GR_CACHE.get(k), *(x[0] for x in re.finditer(r'https?://www\.goodreads\.com/book/show/[^"\'\s<>]+', str(m.get('description') or '')))) if u]
    firsts = {x[1] for k, _, _, m, ser in books for n, q in ser if E.num(q) == '1' and E.fold(n) == E.fold(m.get('title')) for u in link(k, m) if (x := re.search(r'/show/(\d+)', u))}
    known2714 = readers2714(A, books, aud)
    for k, l_, it, m, ser in books:
        if only is not None and it['id'] not in only: continue
        t = str(m.get('title') or ''); up, why, d994 = {}, [], {}; a = (A.SOURCE_STATE.get(k) or {}).get('aud') or {} if k in aud else {}; ok = (A.RESULTS.get(k) or {}).get('status') == 'ok' and a.get('asin') and a.get('asin') == m.get('asin')
        try:
            if ok and (x := editors_missing(A, E.author_list732(m.get('authorName')), a.get('authors_raw'))) and not any(E.removed889(k, n) for n in x): up['authors'] = [{'name': n} for n in x]; why.append('the editors Audible names first')
            if k in aud:
                ns = names(m); n2 = [n for n in ns if A.name_key(n) not in A.NARR_NONPERSON647] or ns
                if ok and (x := missing_narrators(A, n2, a.get('narrators_raw'), A.folder_narrators(it), a.get('runtime_sec'), (it.get('media') or {}).get('duration'))): n2 = x
                if k in one: n2 = list(dict.fromkeys(one[k].get(n, n) for n in n2))
                if d994 := plain_names994(n2, here := {x for q in ed994(it, m) for x in p994.get(q, ())}, [RE_DR994.sub('', a) if nf1243(it) or RE_DR994.sub('', a) in here else a for a in E.author_list732(m.get('authorName'))], plain=nf1243(it), readers=known2714): n2 = list(dict.fromkeys(d994.get(n, n) for n in n2))
                if n2 != ns: up['narrators'] = n2; why.append('narrators as Audible, the folder and the other books of the cast show them')
                if RE_ASIN.fullmatch(str(m.get('isbn') or '').strip()) and not m.get('asin') and (A.RESULTS.get(k) or {}).get('status') == 'not_found': up['isbn'] = ''; why.append('an ASIN is no ISBN')
            elif k in alien:
                up['asin'] = ''; why.append(f"the ASIN of '{alien[k]}'")
                if m.get('subtitle') and E.fold(alien[k]).endswith(E.fold(m['subtitle'])): up['subtitle'] = ''
            if 'authors' not in up and (au := E.author_list732(m.get('authorName'))) and (a994 := plain_names994(au, {x for q in ed994(it, m) for x in p994.get(q, ())}, mc=False, plain=nf1243(it))):
                up['authors'] = [{'name': n} for n in dict.fromkeys(a994.get(n, n) for n in au)]; why.append('the name as the book and its other edition write it')
            ser0, ser = ser, no991.get(k, ser)  # F991
            s2 = [(n, None if q and E.series_key732(n) in NO_NUMBER else q) for n, q in ser if k not in alone]
            if w_ := wide.get(k): s2 = [(w_[1], w_[2] or None) if n == w_[0] and not q else (n, q) for n, q in s2]
            if s2 != ser0: up['series'] = [{'name': n, 'sequence': q} for n, q in s2]; why.append('only its own title' if k in alone else 'the wider series, as Hardcover has it' if w_ else 'a collection without an order' if s2 != ser else "Hardcover's number, its series counts like ours")
            cmp_ = ((A.RESULTS.get(k) or {}).get('compare') or {}).get('Titel') or []; hc = A.hc_facts(k)
            if (x := clean_title(t, [*cmp_[1:], hc.get('t'), re.sub(r'-', ' ', str(hc.get('slug') or ''))], [n for n, _ in ser], m.get('language'))) and not (E.fold(x) != E.fold(t) and editions[(l_, E.fold(x))] > 1): up['title'] = x; why.append('title as the sources have it')
            if (x := no_credit1089(up.get('title', t), False)) != up.get('title', t): up['title'] = x; why.append('without the credit of the file')  # F1089
            if k in aud and 'isbn' not in up and (w2311 := A.RI.other(E.isbn13_755(m.get('isbn')), m)) and 'cassette' not in w2311: up['isbn'] = ''; why.append(f'the ISBN is the number of {w2311}')  # F2311
            sub = str(m.get('subtitle') or ''); p, more = p1082.get(k) or {}, {}
            if p:  # F1082 - F1087
                if p.get('title') and 'title' not in up:
                    up['title'] = p['title']; more['title'] = {'was': E.fold(t)}; why.append('title as the sources and the other edition have it')
                    if 'subtitle' in p: up['subtitle'] = p['subtitle']
                if p.get('sub_off'): up['subtitle'] = ''; why.append('subtitle without label / repeat')
                s3 = [(n, None if q and p.get('off', {}).get(n.lower()) == E.num(q) else q) for n, q in s2 if n != p.get('so1')]
                if s3 != s2: up['series'] = [{'name': n, 'sequence': q} for n, q in s3]; more['series'] = {'so1': True} if p.get('so1') else {'off': p['off']}; why.append('only its own title' if p.get('so1') else 'the number is another book\'s')
                if p.get('noau') and 'authors' not in up and len(au := [x for x in E.author_list732(m.get('authorName')) if P(x) not in p['noau']]) < len(E.author_list732(m.get('authorName'))) and au:
                    up['authors'] = [{'name': x} for x in au]; more['authors'] = {'noau': sorted(A.name_key(x) for x in E.author_list732(m.get('authorName')) if P(x) in p['noau'])}; why.append('who wrote the radio play is not the author')
                if p.get('order') and 'authors' not in up: up['authors'] = [{'name': x} for x in p['order']]; more['authors'] = {'ord': [A.name_key(x) for x in p['order']]}; why.append('authors in the order the other volumes / Hardcover and the e-book file name them')
            if sub and 'subtitle' not in up and (x := '' if A.RE_GENERIC_SUBTITLE.fullmatch(sub.strip()) or A.sub_repeats667(sub, up.get('title', t), [{'name': n, 'sequence': q} for n, q in ser]) or E.RE_NOVEL_OF1371.fullmatch(sub) and E.sub_series761(sub, [{'name': n} for n, _ in ser]) else clean_subtitle(sub, t, [n for n, _ in ser])) != sub:
                if not x and (RE_ED_ONLY.match(sub) or blurb993(sub) or not no_credit1089(sub) or not remark1826(sub)): x = stored_subtitle(A, k, it, m, up.get('title', t), ser)  # F973
                up['subtitle'] = x; why.append('subtitle without label / repeat')
            # RE_GENERIC_SUBTITLE (F2462): 'A Novel' on 'Timeline' - the book step takes it off only while the book is new; 'A Memoir', 'A Life', 'A Biography' stay
            if re.search(r':\s+\([^()]+\)$', up.get('title', t)): up['title'] = re.sub(r':\s+(\([^()]+\))$', r' \1', up.get('title', t)); why.append('no colon in front of a bracket')  # F1829: 'EvP: (Environment vs. Player)'
            if not sub and 'subtitle' not in up and 'title' not in up and (x := split2434_.get((E.fold(t), P((E.author_list732(m.get('authorName')) or [''])[0])))):
                up['title'], up['subtitle'] = x; why.append('title and subtitle as Hardcover has them')  # F2434
            if not sub and 'subtitle' not in up:
                if x := v1828.get(k) if up.get('title', t) == t else None: up['subtitle'] = x; why.append('the name of the volume, as the other volumes have theirs')  # F1828
                elif ok and nf1243(it) and (x := audible_sub1827(A, a, it, m, ser, next((sub1827[q] for q in ed994(it, m) if q in sub1827 and not E.lecture1823(it)), ''))) and not A.sub_dropped672(k, x): up['subtitle'] = x; why.append("Audible's own for this recording")  # F1827
            if sub and 'subtitle' not in up and A.RI.RE_ACTS.search(sub) and not A.RI.stage(m): up['subtitle'] = ''; why.append('the subtitle of the play')  # F2311
            if w972 := bool(sub) and 'subtitle' not in up and wrong_sub972(A, E, k, it, m, aud, *p972): up['subtitle'] = ''; why.append("Hardcover's subtitle of another book")
            if up and put(A, E, Q, k, it, m, up, '; '.join(why), new, {**(one.get(k) or {}), **d994} if k in aud else None, alone.get(k) or p.get('so1'), dry, st, {n.lower(): q for n, q in no991.get(k, ()) if (n, q) not in ser0}, more) and w972 and k in aud:
                for q in p972[0](k, it, m): p972[2].setdefault(q, set()).add(E.fold(sub))  # the e-books come behind the audiobooks: the copy goes in the same run
            g = next((u for u in link(k, m) if other_volume(u, t, ser, firsts)), ''); w2304 = '' if g else A.SR.line(A, m, k in aud, None if k in aud else E.twin_votes2455(it)); g = g or w2304 and A.SR.link(m.get('description')); g_ = g and re.search(r'/show/(\d+)', g)[1]
            # once per page: when the search brings the same one back the pages' own check has let it pass - no search and no two writes in every run
            if g and (new.get(k) or {}).get('gr') != g_ and not held_(A, Q, k, it, 'description') and E.goodreads_step779(k, it, {}, {}, st, other=g.rsplit('/', 1)[-1] + (f' ({w2304})' if w2304 else '')): new[k] = {**new.get(k, {}), 't': new.get(k, {}).get('t', t), 'gr': g_}
        except Exception as e: logging.warning(f"   📚 '{t}': main fields failed ({type(e).__name__}: {e})")
    if new != STATE and not dry and not A.DRY_RUN: A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), new)
    STATE.clear(); STATE.update(new)


# ---------------------------------------------------------------- F1311: one ISBN on two volumes
SRC_ISBN1311 = 'isbn_volumes1311'
SRC_OWN1311 = ('isbn_fix', 'isbn_fill_print', 'ebook_isbn_pub755', 'ebook_hc725')  # writes that take the number from the edition list of the book itself
_NO1311 = {w: i for i, ws in enumerate(('1 i one eins', '2 ii two zwei', '3 iii three drei', '4 iv four vier', '5 v five fünf', '6 vi six sechs'), 1) for w in ws.split()}


def vol1311(A, t):
    """The number at the end of a title ('..., Part II' -> 2, 'Vol. 11' -> 11), None without one. '(1 of 2)' is half of a recording, no volume."""
    m = A.RE_VOLTAIL849.search(t := str(t or '').strip())
    if not m or not m.start() or re.search(r'(?i)\d\s*(?:of|von|/)\s*\d', m[0]): return None
    w = re.findall(r'\w+', m[0].lower())[-1]; return int(w) if w.isdigit() else _NO1311.get(w)


def other_volume1311(A, E, a, b):
    """Two books are two volumes: another number in a series both are in (and none where they stand at the same number), or - no common series - the same author and title with another number at the end ('..., Part I' / '..., Part II').
    a, b: (title, authors, [(series, number)]). Another edition, a translation, a volume beside its omnibus ('1-3') are no proof."""
    na, nb = ({E.series_key732(n): x for n, q in s if (x := A.num849(q)) is not None} for s in (a[2], b[2])); both = na.keys() & nb.keys()
    # one book, whatever the numbers say: a counting that differs ('The Gunslinger' 0 / 1, Narnia by year or by story, e-book against audiobook), 'Oathbringer' 3 beside 'Oathbringer (Part 1 of 2)' 3.1, an omnibus beside its first volume
    if E.RE_OMNI759.search(str(a[0])) or E.RE_OMNI759.search(str(b[0])): return False
    core = lambda t: E.fold(A.RE_VOLTAIL849.sub('', re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', str(t or '').strip()))); ca, cb = core(a[0]), core(b[0]); sers = {E.fold(n) for n, _ in (*a[2], *b[2])}
    if E.fold(a[0]) == E.fold(b[0]) and E.fold(a[0]): return False
    if both and ca and cb and (ca == cb or f' {ca} ' in f' {cb} ' or f' {cb} ' in f' {ca} ') and not {ca, cb} & sers and E.same_volume767(a[0], b[0]) and not (vol1311(A, a[0]) and vol1311(A, b[0]) and vol1311(A, a[0]) != vol1311(A, b[0])): return False
    if both and any(int(na[k]) == int(nb[k]) and na[k] != nb[k] and ca == cb for k in both): return False
    if both: return all(na[k] != nb[k] for k in both)
    x, y = vol1311(A, a[0]), vol1311(A, b[0]); cut = lambda t: str(t).strip()[:A.RE_VOLTAIL849.search(str(t).strip()).start()]
    return bool(x and y and x != y and E.fold(cut(a[0])) == E.fold(cut(b[0])) and any(E.same_author761(p, q) for p in a[1] for q in b[1]))


def refused_in1311(A, e, isbn, source=''):
    """The number was taken off this book. The book's own edition list may bring it back - not when the lists of two volumes both have it ('<isbn>!'): each filling step looks at its own kind of books only,
    so the audiobook of volume 1 and the e-book of volume 2 would get it again in every run and lose it again here."""
    import ebook_meta as E; E.A = E.A or A  # the audiobooks are written before the e-book task binds it
    i = E.isbn13_755(isbn); return bool(i) and (i in e.get('ni', ()) and source not in SRC_OWN1311 or f'{i}!' in e.get('ni', ()))


def refused1311(A, key, isbn): return refused_in1311(A, STATE.get(key) or {}, isbn)


def isbn_volumes1311(A, E, ebooks, audio, dry, st, only=None):
    """F1311 (2026-12-24, audiobooks 'The Book of Lost Tales, Part I' and 'Part II' with 9781442027503, both from the tags of their files: no source of the tool ever wrote it, so no journal line). The book step
    only compares books with two different ASINs, these have none. One ISBN on two volumes: it stays on the volume whose own Hardcover book lists it as an edition (kept answers or our own journal, no request), or that you gave it / locked it on;
    is that not exactly one volume, it goes from all of them - an empty field is filled by the next step that knows the edition. 'ni' in main_fields924.json: this number does not come back to this book (Goodreads
    has one page for both parts, a rescan reads the tag again), except from its own edition list. only: the item ids of an import run; the old volume is then judged by the next full run."""
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; by, no = {}, {}
    for l_, it in [*audio, *ebooks]:
        m, k = md(it), f"{l_}_{it['id']}"; i = E.isbn13_755(m.get('isbn')) if m.get('isbn') else None
        if not i: continue
        by.setdefault(i, []).append((k, it, (m.get('title') or '', E.author_list732(m.get('authorName')), E.eb_series849(m, l_))))
        if i in (e := STATE.get(k) or {}).get('ni', ()) and E.fold(e.get('t')) == E.fold(m.get('title')): no.setdefault(i, set()).add(k)
    groups = {i: v for i, v in by.items() if i in no or any(other_volume1311(A, E, x[2], y[2]) for n, x in enumerate(v) for y in v[n + 1:])}
    if not groups: return st
    if not E._KEEP855['path'] and only is not None: E.open_answers855()  # an audiobook import runs before the e-book task has opened them
    def note(k, t, i, both=False): e = {**(STATE.get(k) or {}), 't': t}; e['ni'] = sorted({*e.get('ni', ()), i, *([f'{i}!'] if both else [])}); STATE[k] = e
    hids, kept = {}, set()
    for h, e in E.kept_editions1011():
        if e.get('isbn_13'): kept.add(str(h))
        for i in {E.isbn13_755(e.get(f)) for f in ('isbn_13', 'isbn_10') if e.get(f)} & groups.keys(): hids.setdefault(i, set()).add(str(h))
    changed = False
    for i, v in groups.items():
        hid = lambda k: str((A.HC_CACHE.get(k) or {}).get('id') or '')
        # the list is not kept: the tool has written the number from it ('Mushoku Tensei' 11, 9781648275289; on volume 5 it is a tag of the file and volume 5's own list does not have it)
        lists = {k for k, *_ in v if hid(k) in hids.get(i, ()) or hid(k) not in kept and (j := A.journal_last(k, 'isbn') or {}).get('source') in SRC_OWN1311 and E.isbn13_755(j.get('new')) == i}
        yours = {k for k, it, _ in v if held_(A, Q, k, it, 'isbn') or A.yours981(k, 'isbn', md(it).get('isbn')) or '' in A._UNDONE_VAL.get((k, 'isbn'), ())}
        own = yours or lists; mine = [x for x in v if x[0] in own]; two = False
        if any(other_volume1311(A, E, x[2], y[2]) for n, x in enumerate(mine) for y in mine[n + 1:]): two = not yours; own = yours  # both volumes list it: nothing is proven
        mine = [x for x in v if x[0] in own]
        for k, it, b in v:
            if k in own: continue
            rest = [x for x in mine or v if x[0] != k and other_volume1311(A, E, b, x[2])]
            if not rest and (mine or k not in no.get(i, ())): continue  # the other edition of the owner's volume
            if only is not None and it['id'] not in only:
                if not dry and not A.DRY_RUN and k not in no.get(i, ()): note(k, b[0], i, two); changed = True  # an old book is not written to in an import run: the next full run does it
                continue
            try:
                em = (f_ := E.full(it['id']))['media']['metadata']
                if em.get('title') != b[0] or E.isbn13_755(em.get('isbn')) != i or held_(A, Q, k, it, 'isbn', f_['media'].get('tags')): continue
                if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'isbn': ''}, em, SRC_ISBN1311)): continue
            except Exception as e: logging.warning(f"   📚 '{b[0]}': ISBN not checked ({type(e).__name__}: {e})"); continue
            st['isbn1311'] = st.get('isbn1311', 0) + 1
            logging.info(f"   📚 '{b[0]}': ISBN {i} removed (" + (f"it is '{mine[0][2][0]}'" if mine else f"also on another volume: '{rest[0][2][0]}'" if rest else 'taken off before') + ')')
            if dry or A.DRY_RUN: continue
            md(it)['isbn'] = ''; A.ISBN_OWNERS.get(A.normalize_isbn(em.get('isbn')), set()).discard(k)
            note(k, em.get('title'), i, two); changed = True
    if changed: A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), STATE)
    return st


def new_audio(A, keys):
    """The audiobooks of a single-book / quick run ('<lib>_<item>') before their metadata go into the files: the e-book task comes after that, or not at all."""
    if A.recorder.RECORD_DIR or A.recorder.REPLAY_DIR: return {}  # recordings know nothing of these listings
    import ebook_meta as E
    E.A = A; st = {}; ls = lambda libs: [(l_, i_) for l_ in libs for i_ in E.items(l_)]
    ids = {k.partition('_')[2] for k in keys if k.partition('_')[0] in A.LIBRARY_IDS}; __import__('cover_text').letters3545(A, E, [x for x in ls(A.LIBRARY_IDS) if x[1]['id'] in ids]); run(A, E, ls(A.EBOOK_LIBRARY_IDS), ls(A.LIBRARY_IDS), A.DRY_RUN, st, only=ids)
    if ids: A.SP.run(A, E, ls(A.EBOOK_LIBRARY_IDS), ls(A.LIBRARY_IDS), A.DRY_RUN, st, only=ids)  # F1610
    if ids: now = ls(A.LIBRARY_IDS); isbn_volumes1311(A, E, ls(A.EBOOK_LIBRARY_IDS), now, A.DRY_RUN, st, ids); nobody1017(A, E, now, A.DRY_RUN, st, ids); publishers(A, E, [], now, A.DRY_RUN, st, ids)  # F1010 / F1012 / F1017: the first result, before the embed
    if ids: E.number_pass880(ls([*A.LIBRARY_IDS, *A.EBOOK_LIBRARY_IDS]), A.DRY_RUN, st, ids)  # F1500: the number of another book
    if ids:
        try: __import__('twin_rows').run(A, E, ls([*A.LIBRARY_IDS, *A.EBOOK_LIBRARY_IDS]), A.DRY_RUN, st, ids)  # F2686: before the embed and before the e-book follows
        except Exception as e: logging.warning(f"   📚 Numbered sub-series: failed ({type(e).__name__}: {e})")
        try: A.FINAL.run(A, E, ls([*A.LIBRARY_IDS, *A.EBOOK_LIBRARY_IDS]), A.DRY_RUN, st, ids)  # F2660
        except Exception as e: logging.warning(f"🔎 Final check failed ({type(e).__name__}: {e})")
        try: __import__('series_watch').look2470(A, E, ls([*A.LIBRARY_IDS, *A.EBOOK_LIBRARY_IDS]), ids)  # F2470: nothing is written to the book
        except Exception as e: logging.warning(f"🔢 Series watch failed ({type(e).__name__}: {e})")
    return st


def held_(A, Q, k, it, field, tags=None):
    tags = Q.expand_locks({x.strip() for x in (tags if tags is not None else (it.get('media') or {}).get('tags')) or [] if isinstance(x, str)})
    return bool({'lock_all', 'lock_metadata', f'lock_{field}'} & tags or field in (A.MANUAL_FIELDS.get(k) or {}))


def put(A, E, Q, k, it, m, up, why, new, nar, so, dry, st, num=None, more=None):
    up = {f: v for f, v in up.items() if not held_(A, Q, k, it, f)}  # from the listing: a locked book is not read in every run
    if not up: return
    f_ = E.full(it['id']); em = f_['media']['metadata']; tags = f_['media'].get('tags')
    now = {'title': em.get('title'), 'subtitle': em.get('subtitle') or '', 'asin': em.get('asin') or '', 'isbn': em.get('isbn') or '', 'narrators': em.get('narrators') or [], 'authors': [a.get('name') for a in em.get('authors') or []],
           'series': [(s.get('name'), str(s.get('sequence') or '')) for s in em.get('series') or []]}
    val = lambda f, v: [x['name'] for x in v] if f == 'authors' else [(x['name'], str(x['sequence'] or '')) for x in v] if f == 'series' else v
    up = {f: v for f, v in up.items() if not held_(A, Q, k, it, f, tags) and val(f, v) != now[f] and not (A.listing_value(f, v) in A._UNDONE_VAL.get((k, f), ()))}
    if up.get('subtitle') == '' and 'without label' in why and E.fold(tag := A.file_tag_subtitle(f_)) == E.fold(now['subtitle']) and tag and not A.embed_clears_subtitle(k, f_, em.get('asin')):
        # F973: the file has it as tag and is not embedded in this run - cleared once; when a scan has put it back it stays (the rule of the book step: no write in every run)
        j = A.journal_last(k, 'subtitle') or {}  # F1089: a credit is never right and goes every time
        if no_credit1089(tag) and j.get('source') == 'main_fields924' and not j.get('new') and E.fold(j.get('old')) == E.fold(tag): up.pop('subtitle')
    if not up or em.get('title') != m.get('title'): return
    w_ = {}
    if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), up, em, 'main_fields924', written=w_):
        st['main_fields'] = st.get('main_fields', 0) + 1; logging.info(f"   📚 '{em.get('title')}': {', '.join(sorted(up))} corrected ({why})")
        if up.get('subtitle'): A.embed_sub973(k)
        e = {**new.get(k, {}), 't': up['title'] if 'title' in up and (not w_ or 'title' in w_) else em.get('title')}  # F3523: a title abs_update left out is not noted
        if 'series' in up and so: e['so'] = sorted({*e.get('so', []), so.lower()})
        if 'narrators' in up and nar: e['nar'] = {**e.get('nar', {}), **nar}
        if 'series' in up and num: e['num'] = {**e.get('num', {}), **num}
        for f, v in (more or {}).items(): f in up and e.update(v)  # F1082 - F1087
        if len(e) > 1: new[k] = e
        return 'subtitle' in up


# ---------------------------------------------------------------- F1010-F1014: the empty publisher and the empty year
PUB_FILE = 'publisher1010.json'  # {library_item: {'q': what was asked, 'n': answers without a publisher, 't': time of the last one}}
PUB_MAX, PUB_WAIT = 300, (30, 90, 180)  # books per run that ask Hardcover; days until a book without an answer is asked again
SRC_PUB, SRC_BLOCK, SRC_HC, SRC_WRONG, SRC_MARKET = 'publisher_audible1010', 'publisher_isbn1011', 'publisher_hc1012', 'publisher_house1164', 'publisher_market1240'
SRC_BACK1646 = 'publisher_back1646'
SRC_SWAP1780, SRC_SELF1785 = 'publisher_swap1780', 'publisher_self1785'
SRC_ODD1844 = 'publisher_series1844'
RE_SELF1011 = re.compile(r'(?i)independently published|self[- ]?published|createspace|kindle direct|\bkdp\b|amazon digital services|lulu|bookbaby|ingram')  # their number block belongs to thousands of authors
HC_AUDIO1012 = ("query($ids:[Int!]){ books(where:{id:{_in:$ids}}){ id editions(where:{_or:[{reading_format_id:{_eq:2}}, {audio_seconds:{_gt:0}}]}, order_by:{users_count:desc_nulls_last}, limit:40){ "
                "asin isbn_13 audio_seconds publisher{ name } language{ language } contributions{ contribution author{ name } } } } }")
HC_ISBN1013 = ("query($a:[String!], $b:[String!]){ editions(where:{_or:[{isbn_13:{_in:$a}}, {isbn_10:{_in:$b}}]}, limit:400){ "
               "book_id book{ title } isbn_13 isbn_10 audio_seconds reading_format_id publisher{ name } } }")


def house_key1011(p):
    """One key per publishing house, whatever stands behind its name ('Titan Books' / 'Titan Books Limited'); '' = no publisher, or one whose numbers belong to its customers."""
    from abs_series import house980, spell_key790
    from ebook_meta import publisher_clean755
    n, st = publisher_clean755(p)
    if st != 'ok' or RE_SELF1011.search(n): return ''
    n = house980(n); return spell_key790(re.sub(r'(?i)\b(?:limited|ltd|inc|llc|publishing group|publishing|publishers|books|verlag|group|press)\b\.?', '', n)) or spell_key790(n)


def audible_house1010(own, pub, ours, theirs, dur, sec, siblings=(), moved=False):
    """F1010 ('Flag in Exile', 'Dragons of Autumn Twilight', 2026-12-23): Audible's publisher of the product the book carries was known all the time, the book step takes narrators / publisher / year only
    when the length fits to two minutes. All narrators the same and the length within 1 % = that edition (a product the book does not carry, own = False: 0.5 %). Beyond that the British and the American edition
    of ONE recording are told apart by nothing: they differ by 1 to 4 % ('Song of Susannah': Hodder & Stoughton 49,186 s, Simon & Schuster 50,940 s), and of the books whose publisher did not come from this very
    record a third had the other house there ('Steelheart' Gollancz, 'Blackwing' Orion). So up to 10 % only with the other volumes of its series read by the same people: two or more, nine of ten this
    house ('Shadow and Bone', 'Flag in Exile': 12 of 13). moved = the ASIN was another one before we replaced it ('Valour', 'The Girl Who Loved Tom Gordon'): the file is that other edition - volumes only.
    'Holly', "Lisey's Story", 'Rules of Civility', 'The Silent Patient', 'Inkheart', 'The 7 1/2 Deaths ...' (its product is a new recording date of 2026) stay empty. -> publisher or ''"""
    from abs_series import house980, spell_key790
    if not pub or not ours or ours != theirs or not dur or not sec: return ''
    d, k = abs(sec - dur) / dur, lambda p: spell_key790(house980(p, True)); same = sum(k(p) == k(pub) for p in siblings)
    return pub if d <= (0.01 if own else 0.005) and not moved or d <= 0.1 and same >= 2 and same >= 0.9 * len(siblings) else ''


RE_AUDIO1585 = re.compile(r'(?i)audio|audible|h(?:ö|oe)r(?:buch|verlag|spiel)|sprechende b(?:ü|ue)cher|recorded books|books on tape|listening library|young listeners|soundbooth|w\.? ?f\.? howes|argon verlag|lausch medien|oetinger media|'
                          r'\b(?:tantor|brilliance|podium(?! publishing)|blackstone|highbridge|dreamscape|oakhill|bolinda|naxos|osterwold|skyboat|goya|griot|steinbach|headroom)\b')  # a house that makes recordings: its name says so, or it makes nothing else ('Podium Publishing' is its e-book side)
_LABEL1585 = {'osterwold': 'horbuchhamburg', 'argon': 'argonverlag'}  # a label Audible files under the company that sells it ('Die Zwerge': OSTERWOLDaudio is a label of Hörbuch Hamburg)


def core1585(p):
    """One house whatever it calls its audio arm: 'Tantor Audio' / 'Tantor Media', 'Random House Audio, Deutschland', 'Audible Gmbh' / 'Audible Studios', 'HarperAudio' / 'Harper', 'Macmillan Audio' / 'Macmillan Young Listeners'."""
    from abs_series import spell_key790
    k = spell_key790(re.sub(r'(?i)(?:audio)?(?:books?)?\b|\byoung listeners\b|\b(?:digital|media|studios?|originals?|publishing|publishers?|publications?|group|verlag|gmbh|limited|ltd|llc|inc|deutschland)\b', lambda m: '', str(p or '')))
    return _LABEL1585.get(k, k) or spell_key790(p)


def reads_for1585(A, key, cur, narrators):
    """Another audiobook here, read by one of these narrators, whose own product Audible files under the house `cur`: it does make recordings with them."""
    c, n = core1585(cur), {A.name_key(x) for x in narrators or () if x} - {''}
    return any(core1585(p) == c and n & {A.name_key(x) for x in ((A.SOURCE_STATE.get(k) or {}).get('aud') or {}).get('narrators_raw') or () if x} for k, r in list(A.RESULTS.items())
               if k != key and isinstance(r, dict) and r.get('status') == 'ok' and (p := ((r.get('compare') or {}).get('Verlag') or ['', ''])[1:2]) and (p := p[0]))


def own_press3175(p, authors):
    """F3175 ('Kingdom Come', 'Warsinger', 'Spear of Destiny': Audible's publisher 'James Baldwin', the author and publisher of the row is James Osiris Baldwin): the author publishes himself, only a middle name is missing or too much -> his name as the author stands here, else ''."""
    t = lambda x: [w.strip('.').lower() for w in str(x or '').split()]; a = t(p)
    r = [str(x) for x in authors or () if (b := t(x)) != a and len(a) > 1 and len(b) > 1 and (a[0], a[-1]) == (b[0], b[-1]) and (set(a) <= set(b) or set(b) <= set(a))]
    return r[0] if len(r) == 1 and str(p).strip() not in map(str, authors or ()) else ''


def own_series3379(p, authors, series):
    """F3379 ('Heart of Flesh': Audible's publisher is 'Matthew Wolf, The Ronin Saga'): the author publishes himself and wrote his own row behind his name -> his name, else ''. Only when both parts are this very book's: 'Little, Brown' and 'Riyria Enterprises, LLC' are houses."""
    f = lambda x: re.sub(r'^(?:the|a|an) ', '', ' '.join(re.findall(r'\w+', str(x or '').lower())))
    a, _, s = str(p or '').partition(','); return next((str(x) for x in authors or () if f(x) and f(x) == f(a)), '') if f(s) and f(s) in {f(x) for x in series or ()} else ''


def own_presses3175(A, E, books, dry, st, only=None):
    """F3175, F3379 over the listing."""
    Q = __import__('abs_series')
    for l_, it in books:
        m = (it.get('media') or {}).get('metadata') or {}; was = str(m.get('publisher') or '').strip(); k = f"{l_}_{it['id']}"
        if not was or only is not None and it['id'] not in only or not (p := own_press3175(was, au_ := E.author_list732(m.get('authorName'))) or ',' in was and own_series3379(was, au_, [n for n, _ in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_))])) or A.yours981(k, 'publisher', was) or held_(A, Q, k, it, 'publisher'): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != was or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p): continue
        if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, 'own_press3175'): m['publisher'] = p; st['own_press3175'] = st.get('own_press3175', 0) + 1; logging.info(f"   📚 '{em.get('title')}': publisher '{was}' -> '{p}' (the author himself)")


def audible_publisher1585(A, key, cur, pub, authors=(), lang=None, narrators=(), moved=False, tag=False):
    """F1585 (2026-12-25, 'Antimatter Blues' with 'Doss About Publishing', 'The Final Empire' with 'Gollancz' from the file's tags): the publisher Audible names for the book's own verified recording, in this library's
    spelling, or '' = what stands there stays. Only a value that is wrong for a recording goes: a print house or the author's own name for the audio house that made it (the author's name also for his company:
    'Tao Wong' -> 'Starlit Publishing'). It stays: the same house under another label (core1585, or one of two houses named together: 'Seven Seas Entertainment, Seven Seas Siren'), the author's name as Audible's value
    ('J.L.Mullins' for 'Mountaindale Press'), print house against print house ('Orion' / 'DAW', 'Gollancz' / 'Orbit'), a real audio house against a print or digital one ('Woken Furies': 'Tantor Audio', Audible 'Gollancz';
    'Hogfather': 'Penguin Audio' / 'Transworld Digital'). An audio house gives way to another one only when nothing here speaks for it: 'Audible Studios' is the shop's own name; the ASIN was another one before (moved,
    or the journal: the house of the other market's listing of this recording, 'Dogs of War'); Audible files another book with this narrator under it (reads_for1585).
    tag = F691: the value is known to come from the file's tags of a new import, there Audible's wins over any house but an audio house for a print one."""
    from abs_series import apply_spellings790, spell_key790 as sk
    say = lambda p: apply_spellings790({'publisher': p}, A.spell_map790(), audio=True)['publisher'] if p else ''
    tidy = lambda p: re.sub(r'\s+', ' ', A.html_lib.unescape(str(p or ''))).strip()
    ours, cur, pub = bool(RE_AUDIO1585.search(tidy(cur))), say(tidy(cur)), say(tidy(pub)); theirs = bool(RE_AUDIO1585.search(pub)); by = {sk(a) for a in authors or ()}
    if not cur or not pub or sk(cur) == sk(pub) or A.placeholder_publisher(pub) or A.PRINT_PLACEHOLDER_PUB_RE.search(pub) or A.PUB_FORMAT_TAG_RE.search(pub) or sk(pub) in by or own_press3175(pub, [cur]): return ''  # F3175: the author's own name in two lengths
    if (A.map_language(str(lang or '')) or '').lower() in ('english', '') and A.FOREIGN_EDITION_NEW_RE.search(pub): return ''  # F624: 'Editorial Planeta' on an English recording
    parts = lambda p: {core1585(x) for x in re.split(r'\s*[,;/]\s*|\s+and\s+', p) if x} - {''}
    if (ours or not theirs) and (core1585(cur) == core1585(pub) or core1585(cur) in parts(pub) or core1585(pub) in parts(cur)): return ''  # 'Simon & Schuster' -> 'Simon & Schuster Audio' says more
    if ours and (not theirs or core1585(pub) == 'audible'): return ''
    if tag: return pub
    if not theirs: return pub if sk(cur) in by else ''
    return '' if ours and (moved or (A.journal_last(key, 'asin') or {}).get('old') or reads_for1585(A, key, cur, narrators)) else pub


def series_house2461(A, key, it, m, sib, none=lambda p: False):
    """F2461 (stock of 4,998 audiobooks, 2026-12-26: 16 with another audio house than the product their ASIN names, nearly all because the ASIN was once the other market's): audible_publisher1585 keeps the house the file came with
    ('Little, Brown Audio' on 'The Wishsong of Shannara'). It goes when two or more other volumes of the series with the same narrator carry Audible's house, and more than carry this one. sib: {item id: publisher}. -> publisher or ''"""
    from abs_series import apply_spellings790
    a, r = (A.SOURCE_STATE.get(key) or {}).get('aud') or {}, A.RESULTS.get(key) or {}; cur = str(m.get('publisher') or '')
    if not RE_AUDIO1585.search(cur) or not m.get('asin') or not m['asin'] == a.get('asin') == r.get('asin') or r.get('status') != 'ok': return ''
    pub = str((((r.get('compare') or {}).get('Verlag') or ['', ''])[1:2] or [''])[0] or '').strip()
    if not RE_AUDIO1585.search(pub) or core1585(pub) in ('audible', core1585(cur)) or none(pub): return ''
    n = [core1585(p) for p in sib.values() if p]; c = n.count(core1585(pub))
    if c < 2 or c <= n.count(core1585(cur)) or not own_recording1585(A, (it.get('media') or {}).get('duration') or 0, str(m.get('narratorName') or '').split(', '), a): return ''
    return apply_spellings790({'publisher': pub}, A.spell_map790(), audio=True)['publisher']


def own_recording1585(A, dur, narrators, aud):
    """The length within 1 % and a common narrator. Beyond that it is the other market's edition of the recording, and the file's own house is right ('Steelheart' +3.7 %, 'Song of Susannah' +3.6 %: audible_house1010)."""
    s = (aud or {}).get('runtime_sec') or 0; n = lambda xs: {A.name_key(x) for x in xs or () if x} - {''}
    return bool(dur and s and abs(s - dur) <= 0.01 * dur and (n(narrators) & n(aud.get('narrators_raw')) or A.same_recording(dur, narrators, aud)))


def isbn_blocks1011(pairs, labels=()):
    """[(ISBN-13, publisher, book)] -> {start of the number, 9 to 12 digits: [(house, publisher, book, ISBN)]}; labels: names of series, which Hardcover sometimes has as publisher ('Good Guys')."""
    from abs_series import HOUSES980, spell_key790
    bare = lambda x: spell_key790(re.sub(r'(?i)^the\s+', '', str(x))); out, off = {}, {bare(x) for x in labels} - set(HOUSES980)
    for i, p, b in dict.fromkeys(pairs):
        if (k := house_key1011(p)) and bare(p) not in off:
            for n in range(9, 13): out.setdefault(i[:n], []).append((k, p, b, i))
    return out


def block_house1011(isbn, book, blocks, witness):
    """F1011: an ISBN belongs to a block of numbers one publisher has bought. The longest start of this number that two or more OTHER books share, all of one house, AND that house publishes most of the other
    volumes of this series here (without a series: of this author; witness = their publishers): it is this edition's publisher ('Dark Imperium' 978-1-80026-64...: Black Library). Hidden and guessed anew on
    the 818 e-books it can judge: the stock's own house on 766, the other 52 are nearly all an imprint and its parent or a wrong entry of the stock ('Unmapped' has 'Seven Seas'). Never from the numbers of a
    print shop's customers (979-8..., CreateSpace). -> publisher or ''"""
    from collections import Counter
    w = Counter(k for p in witness if (k := house_key1011(p)))
    if not w: return ''
    for n in range(12, 8, -1):
        b = [x for x in blocks.get(isbn[:n], ()) if x[2] != book and x[3] != isbn]
        if len({x[2] for x in b}) < 2: continue
        k = {x[0] for x in b}
        if len(k) != 1 or w[(h := k.pop())] < max(w.values()) or 2 * w[h] < sum(w.values()): return ''
        return Counter(x[1] for x in b).most_common(1)[0][0]
    return ''


def hc_audio_house1012(eds, asin, isbn, narrators, dur, lang, none=lambda p: False, sec=None):
    """F1012 (63 audiobooks Audible does not sell: Hornblower, Tamora Pierce, 'Dissolution'): the publisher of Hardcover's audio edition that IS this recording - the same ASIN or ISBN, else all our narrators,
    and the length within 1 % (F1010: beyond that it is the other country's edition; sec = Audible's length of our ASIN, for an edition without one). One house only: two houses for one recording (Hodder / Simon & Schuster) decide nothing. The narrator without a length proves nothing either (another cut, a new recording). -> publisher or ''"""
    from abs_series import house980, spell_key790
    from ebook_meta import isbn13_755, lang_of, RE_PUB_NONE921
    sure, near = {}, {}
    for e in eds or []:
        p = str(((e or {}).get('publisher') or {}).get('name') or '').strip(); l_ = str((e.get('language') or {}).get('language') or '') if e else ''
        if not p or RE_PUB_NONE921.match(p) or none(p) or RE_SELF1011.search(p) or l_ and lang and lang_of(l_) != lang_of(lang): continue
        p = house980(p, True); k = spell_key790(p); mine = bool(asin) and e.get('asin') == asin; len_ = e.get('audio_seconds') or (sec if mine else None)
        if dur and len_ and abs(len_ - dur) > 0.01 * dur: continue
        who = {spell_key790((c.get('author') or {}).get('name')) for c in e.get('contributions') or [] if isinstance(c, dict) and re.search(r'(?i)narrat|reader|read by|sprecher', str(c.get('contribution') or ''))}
        if mine or isbn and isbn13_755(e.get('isbn_13')) == isbn:
            if not (who and narrators) or who & narrators: sure[k] = p  # F1260: a number that stands at another reader's recording proves nothing
            continue
        if narrators and narrators <= who and dur and e.get('audio_seconds'): near[k] = p
    hit = sure or near
    return next(iter(hit.values())) if len(hit) == 1 else ''


def hc_isbn_house1013(eds, isbn, hid, title, none=lambda p: False):
    """F1013: the publisher Hardcover has for exactly this ISBN now - never an audio edition's, never of a number that stands at another book there. -> publisher or ''"""
    from ebook_meta import edition_audio755, foreign_pub824, isbn13_755, other_title761, publisher_clean755
    out = {}
    for e in eds or []:
        if not isinstance(e, dict) or isbn not in (isbn13_755(e.get('isbn_13')), isbn13_755(e.get('isbn_10'))) or edition_audio755(e): continue
        if e.get('book_id') != hid and other_title761((e.get('book') or {}).get('title'), title): return ''
        p, s = publisher_clean755((e.get('publisher') or {}).get('name'))
        if s == 'ok' and not none(p) and not foreign_pub824(p, isbn): out[house_key1011(p) or p] = p
    return next(iter(out.values())) if len(out) == 1 else ''


def strong_year1014(y, eys):
    """F1014 (e-books 'Secret Window, Secret Garden', 'The Case-Book of Sherlock Holmes'): Hardcover's first year carries most of its dated editions (five or more, half of them) and nothing is earlier but one stray
    date more than 50 years away. Against the 2,104 e-books with a year this can judge: 2,079 the same, 23 one year beside, 2 more. The rules for a year of the last 20 years stay stricter (F827). -> year or None"""
    e = [int(x) for x in eys or [] if str(x).isdigit() and int(x) > 1400]
    if not str(y or '').isdigit() or (y := int(y)) not in e: return None
    early = [x for x in e if x < y]
    return y if e.count(y) >= max(5, 0.5 * len(e)) and len(early) <= 1 and all(y - x > 50 for x in early) else None


def wd_other1080(wd, y):
    """F1080 ('The Case-Book of Sherlock Holmes', 1927 everywhere, stayed without a year): Wikidata's stored entries name a first year other than y. Their 'y' is a LIST of years - compared as one value,
    every entry was a contradiction, also the one that agrees."""
    for x in wd or []:
        ys = [int(v) for v in (x.get('y') if isinstance(x.get('y'), (list, tuple)) else [x.get('y')]) if str(v).isdigit()] if isinstance(x, dict) else []
        if ys and min(ys) != int(y): return True
    return False


_FAMILIES1164 = {
    'Penguin Random House': 'penguin|random house|viking|dutton|signet|putnam|berkley|\\bace\\b|\\broc\\b|razorbill|philomel|puffin|plume|riverhead|new american library|\\bnal\\b|del rey|ballantine|bantam|spectra|\\bdell\\b|delacorte|doubleday|crown|broadway books|'
                            'knopf|vintage|anchor|pantheon|modern library|\\bone world\\b|schocken|lucasbooks|michael joseph|transworld|corgi|hogarth|ebury|del rey uk|yearling|fawcett|\\bivy books|golden books|rhcp|tarcher|avery|\\bdaw\\b|\\bastra\\b',
    'Hachette': 'hachette|orbit|little,? brown|gollancz|orion|hodder|headline|grand central|virago|basic books|publicaffairs|coronet|sphere|\\bjimmy patterson|redhook|mulholland|gateway|quercus|jo fletcher|back bay|phoenix|new english library|mobius|john murray|piatkus|weidenfeld',
    'Macmillan': '\\btor\\b|tordotcom|tor\\.com|tom doherty|st\\. martin|henry holt|h\\. holt|farrar|macmillan|picador|bramble|roaring brook|square fish|feiwel|minotaur|flatiron|mantle|^pan$|pan books|forge|starscape|orb books|metropolitan books',
    'HarperCollins': 'harper|avon|william morrow|greenwillow|ecco|houghton mifflin|mariner|harlequin|voyager|clarion|walden pond|eos',
    'Simon & Schuster': 'simon|scribner|atria|pocket|saga press|gallery|aladdin|atheneum|margaret k|free press|touchstone|washington square|threshold',
    'Bloomsbury': 'bloomsbury|head of zeus', 'Wizards of the Coast': 'wizards of the coast|\\btsr\\b', 'Games Workshop': 'games workshop|black library|warhammer', 'Seven Seas': 'seven seas|airship',
    'Kadokawa': 'kadokawa|yen on|yen press', 'Disney': 'disney|hyperion', 'Blackstone': 'blackstone', 'Scholastic': 'scholastic|\\bpoint\\b', 'Baen': 'baen', 'Podium': 'podium', 'Norton': 'norton', 'Rebellion': 'rebellion|solaris|abaddon', 'Titan': 'titan',
    'Subterranean': 'subterranean', 'Oxford': 'oxford univ', 'Cambridge': 'cambridge univ', 'Amazon': '47north|skyscape|lake union|thomas & mercer|montlake|amazon', 'Allen & Unwin': 'allen & unwin'}
_RE_FAM1164 = {k: re.compile('(?i)' + v) for k, v in _FAMILIES1164.items()}
_KIN1164 = ({'Simon & Schuster', 'Baen'}, {'Simon & Schuster', 'Games Workshop'}, {'Hachette', 'Kadokawa'}, {'Penguin Random House', 'Disney'}, {'Disney', 'Hachette'}, {'HarperCollins', 'Allen & Unwin'})  # one sells the other's books or did once: its numbers stand there


def family1164(p):
    """F1164: the group a publishing house belongs to ('Orbit' -> 'Hachette', 'Tor' -> 'Macmillan'), '' when unknown or the name fits two."""
    return _family3580(str(p or ''))


@functools.lru_cache(maxsize=65536)
def _family3580(p):
    h = [k for k, r in _RE_FAM1164.items() if r.search(p)]
    return h[0] if len(h) == 1 else ''


def blocks1164(pairs):
    """[(ISBN-13, publisher, book)] -> {start of the number, 7 to 12 digits: {book: group}}"""
    out = {}
    for i, p, b in pairs:
        if f := family1164(p):
            for n in range(7, 13): out.setdefault(i[:n], {}).setdefault(b, f)
    return out


def block_family1164(isbn, book, blocks):
    """The group whose numbers these are: the longest start of the number that three or more OTHER books here share, four of five of them of one group. '' = not known."""
    from collections import Counter
    if not re.match(r'978[013]|9798', str(isbn or '')): return ''  # English and German numbers only
    for n in range(12, 6, -1):
        c = [f for b, f in blocks.get(isbn[:n], {}).items() if b != book]
        if len(c) >= 3: g, x = Counter(c).most_common(1)[0]; return g if x >= 0.8 * len(c) else ''
    return ''


def other_house1164(pub, isbn, book, blocks):
    """F1164 ('Arcanum Unbounded' with 'Orbit', its ISBN 9780765391162 is Tor's; 'Mushoku Tensei' 4 with 'Kadokawa Shoten', its number is Seven Seas'): the e-book's publisher belongs to another group than its own ISBN
    -> the group of the ISBN, else ''. That alone names no publisher (big houses sell the books of small ones): the caller takes one only from Hardcover's edition with exactly this ISBN, when it is of that group."""
    f = family1164(pub); g = block_family1164(isbn, book, blocks) if f else ''
    return g if g and g != f and {f, g} not in _KIN1164 else ''


def odd_houses1844(rows, voice, other=lambda k, isbn, house: False):
    """F1844 ('War of Honor' with 'Cambridge University Press', 'Unmapped' with 'Seven Seas', 'Sword Art Online 11' with a Chinese house): an e-book whose publisher no other volume of its series has. Three witnesses for the house of
    the series, as real other editions are the rule (Puffin / Hodder / Orbit beside the American house, 95 of 106): three quarters of the other volumes, three at least, have it; the start of the book's own ISBN (10, else 9
    digits) is that house's at two or more other books and never the present one's (nine of ten - in a series of ten or more, nine of ten of one house, one such book is enough); and the audiobook of the book is
    of the same house, or the series is that long. Never between two houses of one group ('Yen On' / 'Yen Press').
    Review: 59 of the 110 odd ones have their ISBN from the audiobook or from Hardcover (F1164: that says nothing about the publisher, which came from the file) - Hodder's file of 'How to Be a Pirate' with the American number
    would have got the American house. other(key, ISBN, publisher key) -> True: the number is not the file's own and the present house is a real one: it has other books here or another edition of this book.
    rows: [(key, ISBN-13 or '', publisher, book, {series})]; voice(key) -> publishers of its audiobooks. -> {key: (publisher, why)}"""
    from collections import Counter
    from abs_series import house980, spell_key790
    hk = lambda p: house_key1011(p) or spell_key790(house980(p)); first = lambda p: (re.findall(r'[^\W_]+', re.sub(r'(?i)^the\s+', '', house980(p or ''))) or [''])[0].lower(); ser, blk, out = {}, {}, {}
    for k, i, p, b, ss in rows:
        for s in ss: ser.setdefault(s, {})[k] = p
        for n in (9, 10) if i else (): blk.setdefault(i[:n], {})[b] = hk(p)
    for k, i, p, b, ss in rows:
        me = hk(p); best = None
        for s in ss if i and me else ():
            o = [q for x, q in ser[s].items() if x != k]; c = Counter(hk(q) for q in o); (h, x) = c.most_common(1)[0] if c else ('', 0)
            if x >= 3 and x >= 0.75 * len(o) and h and not c[me] and (not best or x > best[1]): best = (h, x, len(o), Counter(q for q in o if hk(q) == h).most_common(1)[0][0])
        if not best or (f_ := family1164(p)) and f_ == family1164(best[3]): continue
        h, x, n_, name = best; long_ = n_ >= 9 and x >= 0.9 * n_ - 1e-9; mates = [ser[s] for s in ss]
        odd = {y for k2, _, p2, y, _ in rows for o in mates if k2 in o and hk(p2) != h and sum(hk(q) == hk(p2) for q in o.values()) == 1}  # 'War of Honor' and 'Field of Dishonor' are no witnesses against each other
        for n in (10, 9):
            c = Counter(q for y, q in blk.get(i[:n], {}).items() if y != b and y not in odd)
            if c: break
        if c[me] or c[h] < (1 if long_ else 2) or c[h] < 0.9 * sum(c.values()) or other(k, i, me): continue
        if long_ or first(name) in {first(v) for v in voice(k) if v}: out[k] = (name, f"{x} of {n_} other volumes, and its ISBN {i} stands among the numbers of that house")
    return out


FILE_ISBN3271 = ('ebook_opf731', 'page_isbn2646')  # F3271: a number read off the file's own page is the file's, too ('Fool's Fate': Bantam's page and number beside 'HarperCollins UK')


def file_isbn1164(A, key):
    """F1164 review: the number is the e-book file's own - this tool never wrote it, or only from the file's record. 172 of 206 differing e-books carry a number from their audiobook or from another edition at Hardcover
    ('Sapiens': the file is Random House's, the number HarperCollins'): that proves nothing about the publisher, which came from the file.
    F1646 (bench frisch6, four of 175 new e-books, live 'Faithful' on 2026-12-25: 'Scribner' -> 'Hachette UK'): on the FIRST run ebook_isbn_pub755 gives the empty field Hardcover's number a minute before this question, and journal_last is read once per run: the number passed as the file's own."""
    if (s := getattr(A, 'RUN_ISBN1646', {}).get(key)): return s in FILE_ISBN3271
    j = A.journal_last(key, 'isbn') or {}
    return not j or j.get('source') in FILE_ISBN3271


def house_back1646(A, key, pub, isbn, norm=str):
    """F1646, the way back ('Faithful': 'Scribner' -> 'Hachette UK' on 2026-12-25, the only one of the 23 books F1164 has changed): the journal proves it for this book - our last word on the publisher is F1164's and still stands there, and the ISBN it
    went by, the one still there, was written by us before that and not from the file's record. -> the publisher it had, or ''. An ISBN never written by us or taken from the file ('Mickey7', 'The Scrivener's Bones') is the file's own: that change stands."""
    j, i = A.journal_last(key, 'publisher') or {}, A.journal_last(key, 'isbn') or {}
    if j.get('source') != SRC_WRONG or not j.get('old') or j.get('new') != pub or not i or i.get('source') in FILE_ISBN3271 or not i.get('new') or norm(i['new']) != norm(isbn): return ''
    return str(j['old']) if str(i.get('ts') or '~') <= str(j.get('ts') or '') else ''


def due1012(state, key, q, now):
    e = state.get(key) or {}; n = e.get('n') if isinstance(e.get('n'), int) else 0
    return e.get('q') != q or not n or now - (e.get('t') or 0) >= PUB_WAIT[min(n, len(PUB_WAIT)) - 1] * 86400


NOBODY1017 = frozenset(('libraryofcongressrecording', 'unknown', 'unknownnarrator', 'unknownreader', 'notspecified', 'notcredited', 'uncredited'))  # never the casts of NARR_PLACEHOLDERS ('Various', 'diverse Sprecher')


def nobody1017(A, E, audio, dry, st, only=None):
    """F1017 ('The Book of Lost Tales' I + II, 2026-12-23): 'Library of Congress recording' / 'Unknown' as narrator names nobody: it goes, F957 may then write who is named in the recording. A cast ('Full Cast',
    'the Full Cast Family', 'Words Take Wing Repertory Co') stays. All 1,437 narrators of the stock read: this one is no person and no cast."""
    Q = __import__('abs_series'); off = NOBODY1017
    for l_, it in audio:
        m, k = (it.get('media') or {}).get('metadata') or {}, f"{l_}_{it['id']}"; ns = str(m.get('narratorName') or '').split(', ')
        if only is not None and it['id'] not in only or not any(A.name_key(n) in off for n in ns if n) or held_(A, Q, k, it, 'narrators') or A.yours981(k, 'narrators', m.get('narratorName')): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']; cur = em.get('narrators') or []; new = [n for n in cur if A.name_key(n) not in off]
        if new == cur or held_(A, Q, k, it, 'narrators', f_['media'].get('tags')): continue
        if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'narrators': new}, em, 'narrator_nobody1017'):
            st['nobody1017'] = st.get('nobody1017', 0) + 1; m['narratorName'] = ', '.join(new); logging.info(f"   📚 '{em.get('title')}': narrators {cur} -> {new} (names nobody)")
    return st


def other_market1240(E, pub, isbn, lang, count):
    """F1240 ('His Dark Materials' in English with 'Carlsen', the record of the German edition; its number is Random House's): an English book with an English ISBN and a German house - three or more other books of it
    here, all German. count: {publisher key: Counter(language)}, this book included. Not the other way round: 'Penguin' has 43 English books here and is the right house of 'Qwert' (978-3-328, Penguin Verlag)."""
    c = count.get(E.pub_key761(pub)) or {}
    return E.lang_of(lang) == 'english' and bool(re.match(r'978[01]|9798', E.isbn13_755(isbn) or '')) and c.get('german', 0) >= 3 and sum(c.values()) == c['german'] + 1


def market_back1240(A, key, pub):
    """F1240: the publisher this rule took off this book does not come back from a source (Hardcover's edition with the right number can hold the same wrong house: off and on in every run)."""
    j = A.journal_last(key, 'publisher') or {}
    return bool(pub) and j.get('source') in (SRC_MARKET, SRC_SWAP1780, SRC_SELF1785) and A.listing_value('publisher', j.get('old')) == A.listing_value('publisher', pub)


def swap_left1780(A, E, ebooks):
    """F1780 ('Unmapped' with 'Seven Seas Entertainment', 'The Wandering Inn' 3 - 7 with 'Signet' / 'Roc', "Why Zebras Don't Get Ulcers" with 'PublicAffairs'): ABS had shown another book's record, the repair of 2026-12-20 / 21 (F731, F738)
    took title, authors, series, year, ISBN and text off and left the publisher. The journal knows whose record it was; no source has written the publisher since. The house is that book's when
    (a) another book of its authors has it and none of today's authors has (books repaired the same way prove nothing), or
    (b) it was the same author's book of another market ('Sword Art Online 11': 'Hunan Fine Arts Publishing House'): nobody else here has that house, and five or more others of this author have, four of five of them, one other.
    Neither ('Galaxy Outlaws', 'Engineer's Odyssey': the publisher is their own) = it stays. -> {key: why}"""
    from collections import Counter
    A.journal_last('', 'publisher'); sw = A._SWAPPED1780
    if not sw: return {}
    turn = lambda a: ' '.join(sorted(E.fold(a).split()))  # 'Kawahara Reki' = 'Reki Kawahara'
    rows = [(f"{l_}_{it['id']}", house_key1011(m.get('publisher')), {E.person_key871(a) for a in E.author_list732(m.get('authorName'))} | {turn(a) for a in E.author_list732(m.get('authorName'))}) for l_, it in ebooks for m in [(it.get('media') or {}).get('metadata') or {}]]; out = {}
    for k, h, mine in rows:
        if k not in sw or not h or not mine: continue
        old = {f(a) for a in sw[k] for f in (E.person_key871, turn)} - {''}; rest = [(p, au) for k2, p, au in rows if k2 != k and p and k2 not in sw]
        if not old & mine:
            if any(p == h and au & old for p, au in rest) and not any(p == h and au & mine for p, au in rest): out[k] = f"the house of {', '.join(sw[k])}, whose record stood here"
        elif not any(p == h for p, _ in rest) and len(o := [p for p, au in rest if au & mine]) >= 5 and Counter(o).most_common(1)[0][1] >= 0.8 * len(o): out[k] = 'the house of another market, left of the record that stood here'
    return out


SELF1785 = 2007  # before that nobody brought out an e-book of his own under his own name


def self_house1785(E, m, isbn, book, blocks):
    """F1785 ('Gods and Generals' 1996 with the publisher 'Jeff Shaara', its ISBN is Random House's; 'The Door into Summer' with 'Robert A. Heinlein'): the author's own name as publisher of a book first published before SELF1785, while its
    ISBN lies among the numbers of a big house (F1164). A self-published book of today keeps its author ('Paladin's Grace', 'Dungeon Crawler Carl'). Replaced like F1164: only by Hardcover's edition with exactly this ISBN, of that group; until then it stays. -> the group of the ISBN or ''"""
    y = str(m.get('publishedYear') or '')[:4]; pub = E.fold(m.get('publisher'))
    if not pub or not y.isdigit() or int(y) >= SELF1785 or pub not in {E.fold(a) for a in E.author_list732(m.get('authorName'))} or not isbn: return ''
    return block_family1164(isbn, book, blocks)


SRC_PAGE2530 = 'copyright_page2530'
RE_POD2530 = re.compile(r'(?i)independently published|self[- ]?publi|createspace|\bkdp\b|kindle|amazon|smashwords|draft2digital|lulu|ingram|lightning source|book ?baby|publishdrive|streetlib|books on demand|\bepubli\b|tredition|calibre|vellum|atticus|epub')
RE_MARK2531 = re.compile(r'(?i)independently published|self[- ]?publish|createspace|\bkdp\b|kindle direct|amazon digital services|smashwords|draft2digital|\blulu\b|books on demand|\bepubli\b|tredition')  # who printed it, not who published it. 'Amazon Original Stories', 'AmazonClassics' are houses
RE_CUT2873 = __import__('year_imprint').RE_CUT2873
PLAIN2530 = {'e': 0, 'p': 1, 'u': 2, 'l': 3, 'c': 4, 'f': 5, 'k': 6, 'a': 7}


def page_house2530(np, md, spell, none, known=bool):
    """F2530: the publisher an e-book's own copyright page names -> name or ''. The plainest statement counts ('this e-book edition published by' before 'published by' before the copyright holder before a line of its own);
    two different houses of the same rank say nothing, unless one is named a second time elsewhere on the page. Never a print shop, a distributor, a converter's program, an audiobook house, the original of a translation; a line of its own only when books
    here have that house ('Pixel Perfect Publishing' made the layout); the author himself only where the page says 'published by <author>'."""
    from abs_series import spell_key790 as sk
    au = {sk(a) for a in md['authors']}; rows = {}
    for k, h in np or ():
        if '/' in h and (z := [x.strip() for x in h.split('/') if x.strip() and sk(x) not in au]) and len(z) < len(h.split('/')): h = z[0]   # 'S.M. Gaither/ Yellow Door Publishing'
        h = spell(re.sub(r'(?i)^the\s+(?=\w+ group|wildside)', '', h))
        if k == 'o' or not h or RE_CUT2873.fullmatch(h) or h[0].islower() or k == 'a' and not known(h) or RE_POD2530.search(h) or none(h) or sk(h) in au and k not in 'epuf' or any(len(a) > 5 and a in sk(h) and a != sk(h) and ('&' in h or ' and ' in h) for a in au): continue
        rows.setdefault(PLAIN2530[k], []).append(h)
    if not rows or min(rows) >= PLAIN2530['f'] and len({sk(h) for q in (PLAIN2530['f'], PLAIN2530['k']) for h in rows.get(q, ())}) > 1: return ''   # review: 'first published by' one house and 'published in Britain by' another, nothing plainer: two editions ('The Royal Ranger')
    all_ = [h for v in rows.values() for h in v]; near = lambda h: next((g for g in all_ if sk(g) != sk(h) and len(sk(h)) > 7 and __import__('difflib').SequenceMatcher(None, sk(g), sk(h)).ratio() > 0.92), '')
    if any(near(h) for h in all_): return ''   # one house in two spellings: a scan's misreading ('The Eallantine Publishing Group')
    best = rows[min(rows)]; keys = list(dict.fromkeys(map(sk, best)))
    if len(keys) > 1:
        rest = {sk(h) for q, v in rows.items() if q != min(rows) for h in v}; keys = [k for k in keys if k in rest]
        if len(keys) != 1: return ''
    return next(h for h in best if sk(h) == keys[0])


def page_isbn2530(ni, clean, bad, own_block):
    """F2530: the ISBN of the file's own pages -> ISBN-13 or ''. The e-book's before one without a word before the print edition's; of several alike the first, but not when two say nothing about themselves. The number of the file's record
    ('r') is a loader's word: only when it lies in the block of numbers of the book's own publisher. Never a recording's."""
    got = {}
    for x, k in ni or ():
        if __import__('recording_isbns').key3270(x): continue
        i, s = clean(x)
        if s == 'ok' and k != 'a' and not bad(i): got.setdefault(k, []); i in got[k] or got[k].append(i)
    if got.get('e'): return got['e'][0]
    if len(q := got.get('', [])) == 1: return q[0]
    if got.get('p') and not q: return got['p'][0]
    r_ = [i for i in got.get('r', []) if own_block(i)]
    return r_[0] if len(r_) == 1 and not q else next((i for i in q if i in got.get('r', ())), '')


def page_names2530(A, E, ebooks, dry, st, only=None):
    """F2530 (2026-12-26: 503 e-books without a publisher, 628 without an ISBN): what the file's own copyright page says ('np' / 'ni' of ebook_content.json, read in the pass that reads the file anyway) goes into EMPTY fields.
    F2531: a print shop's mark ('Independently published', CreateSpace, KDP) counts as empty when the page names a house, else it stays ('Mark of the Fool 2': Aethon Books). F2532: a number another book's file prints (RI.printed_elsewhere) goes.
    No file; one question to Open Library for 50 new numbers (kept). Most of the rest has nothing to find: the author publishes himself and the page names nobody, a Kindle book has no ISBN."""
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; todo = [(l_, it) for l_, it in ebooks if (only is None or it['id'] in only) ]
    if not todo: return
    read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}; E.RI.pages(A, E, ebooks, read_)
    pub_ = lambda k, m: '' if (RE_MARK2531.search(p := str(m.get('publisher') or '').strip()) or RE_CUT2873.fullmatch(p)) and not A.yours981(k, 'publisher', p) else p
    stray = {it['id']: w for l_, it in todo if (i := E.isbn13_755(md(it).get('isbn'))) and i in E.RI._PAGES['own'] and (w := E.RI.printed_elsewhere(A, E, i, md(it))) and not A.yours981(f"{l_}_{it['id']}", 'isbn', md(it).get('isbn')) and not held_(A, Q, f"{l_}_{it['id']}", it, 'isbn')}
    todo = [(l_, it) for l_, it in todo if it['id'] in stray or not (pub_(f"{l_}_{it['id']}", md(it)) and str(md(it).get('isbn') or '').strip())]; todo = [(l_, it, e) for l_, it in todo if (e := read_.get(f"{l_}_{it['id']}") or {}).get('v') in ('right', 'unclear') and (e.get('np') or e.get('ni') or it['id'] in stray) and not e.get('many')]
    if not todo: return
    names_, taken = {}, {}
    for l_, it in ebooks:
        if p := str(md(it).get('publisher') or '').strip(): names_.setdefault(Q.spell_key790(Q.house980(p)), {}).setdefault(p, []).append(1)
        if (i := E.isbn13_755(md(it).get('isbn'))) and it['id'] not in stray: taken.setdefault(i, set()).add(it['id'])
    uses_ = {k: sum(map(len, v.values())) for k, v in names_.items()}; names_ = {k: max(v, key=lambda p: len(v[p])) for k, v in names_.items() if k}
    for l_, it, e in todo:   # a number two files claim is neither's
        for x in (x for x, q in e.get('ni') or () if q != 'x'): taken.setdefault(E.isbn13_755(x), set()).add(it['id'])
    blocks = owner = None; gone_ = {E.isbn13_755(md(it).get('isbn')) for _, it, _ in todo if it['id'] in stray}
    def others_(i, title):
        """Hardcover's kept lists have the number on a book of another title only ('The Chosen Ones' printed the number of 'Seven Heroes')."""
        nonlocal owner
        if owner is None:
            owner = {}
            for h, e_ in E.kept_editions1011():
                for v in (e_.get('isbn_13'), e_.get('isbn_10')):
                    if e_.get('title') and (j := E.isbn13_755(v)): owner.setdefault(j, set()).add(e_['title'])
        w = lambda t: {x for x in E.fold(t).replace('colour', 'color').split() if x not in ('the', 'a', 'an')}; me = w(title); o = [w(t) for t in owner.get(i, ())]
        return bool(o) and not any(x <= me or me <= x for x in o) and i not in gone_
    cut_ = lambda t: E.fold(re.split(r'\s*[(\[]|:\s', str(t or ''))[0]); ours_ = {}
    for _, it in ebooks: ours_.setdefault((cut_(md(it).get('title')), E.surname((E.author_list732(md(it).get('authorName')) or [''])[0])), set()).add(it['id'])
    ask_ = [i for l_, it, e in todo if not str(md(it).get('isbn') or '').strip() or it['id'] in stray for x, q in e.get('ni') or () if q not in ('a', 'x') and (i := E.isbn13_755(x))]
    if ask_: E.RI.ask_owners(A, E, ask_)
    wait_ = not dry and not A.DRY_RUN and not A.recorder.REPLAY_DIR
    def volume_(i, it):
        """Review ('Dark Abyss', vol. 5, prints the number of 'Rebel World', vol. 4, whose own file prints none): Open Library has the number on another book of this author that stands here. Not answered yet: the next run."""
        if not E.RI.owner_known(A, i): return wait_
        v = E.RI.owners(A).get(i) or ['', []]; m = md(it)
        return bool(v[0]) and E.other_title761(v[0], m.get('title')) and bool(ours_.get((cut_(v[0]), E.surname((E.author_list732(m.get('authorName')) or [''])[0])), set()) - {it['id']})
    more_ = {}
    for k_, n_ in names_.items(): more_.setdefault(house_key1011(n_) or k_, []).append((uses_[k_], n_))
    def known(c):
        c = re.sub(r'\s*[•·]\s*', '-', c); return names_.get(Q.spell_key790(Q.house980(c))) or max([(u_, n_) for u_, n_ in more_.get(house_key1011(c)) or () if (w_ := set(E.fold(n_).split())) <= (v_ := set(E.fold(c).split())) or v_ <= w_] or [(0, '')])[1] or (known(re.split(r'\s+(?:&|and)\s+', c)[-1]) if re.search(r'\s(?:&|and)\s', c) else '')
    def spell(h): c, s = E.publisher_clean755(h); return '' if s != 'ok' else known(c) or Q.house980(c.title() if c.isupper() and len(c) > 5 else c)
    for l_, it, e in todo:
        k, m = f"{l_}_{it['id']}", md(it); au = E.author_list732(m.get('authorName')); up = {}
        gone = lambda f, v: A.listing_value(f, v) in A._UNDONE_VAL.get((k, f), ()) or (j := A.journal_last(k, f) or {}).get('old') == v and not str(j.get('new') or '').strip()
        info = {'title': m.get('title'), 'series': [{'name': n} for n, _ in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_))], 'authors': au, 'publishedYear': m.get('publishedYear')}
        if not pub_(k, m) and not held_(A, Q, k, it, 'publisher'):
            p = page_house2530(e.get('np'), info, spell, lambda h: A.publisher_none981(h, {**info, 'authors': []}), known)
            if p and not E.foreign_pub824(p, m.get('isbn')) and not gone('publisher', p): up['publisher'] = p
        if it['id'] in stray and not held_(A, Q, k, it, 'isbn'): up['isbn'] = ''
        if (not str(m.get('isbn') or '').strip() or 'isbn' in up) and e.get('ni') and not held_(A, Q, k, it, 'isbn'):
            tw = E._AUDIO_BY750.get(('__folder__', E.folder_key739(it.get('path')))); twm = md(tw[1]) if tw else {}; pub = str(up.get('publisher') or m.get('publisher') or '')
            bad = lambda i: len(taken.get(i, set()) | {it['id']}) > 1 or volume_(i, it) or E.other_market830(i, m.get('language')) or gone('isbn', i) or others_(i, m.get('title')) or bool(E.RI.why(A, E, i, pub, twm, {'title': m.get('title'), 'authors': [{'name': a} for a in au]}))
            def own_block(i):
                nonlocal blocks
                if blocks is None: blocks = isbn_blocks1011([(j, md(x)['publisher'], x['id']) for _, x in ebooks if md(x).get('publisher') and (j := E.isbn13_755(md(x).get('isbn')))])
                b = next((y for n in range(12, 8, -1) for y in [blocks.get(i[:n], [])] if len({x[2] for x in y}) >= 2), []); return bool(b) and {x[0] for x in b} == {house_key1011(pub)}
            if i := page_isbn2530(e['ni'], E.isbn_clean755, bad, own_block): up['isbn'] = i
        if not up: continue
        f_ = E.full(it['id']); em = f_['media']['metadata']; up = {f: v for f, v in up.items() if str(em.get(f) or '').strip() == str(m.get(f) or '').strip() != v and not held_(A, Q, k, it, f, f_['media'].get('tags'))}
        if em.get('title') != m.get('title') or not up or not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), up, em, SRC_PAGE2530)): continue
        m_ = m.get('isbn'); m.update(up); st['page2530'] = st.get('page2530', 0) + 1; logging.info(f"   📕 '{em.get('title')}': {', '.join(f'{f} {v!r}' for f, v in up.items())} (its own copyright page" + (f"; {m_} is the number of '{stray[it['id']]}'" if 'isbn' in up and it['id'] in stray else '') + ")")


RE_GROUP3070 = re.compile(r"(?i)\bgroup\b|^tom doherty associates|^hachette (?:uk|digital|book)|^penguin random house")
WIDE3070 = re.compile(r'(?i)^(?:berkley|new american library|nal|bantam dell|penguin|hachette|macmillan|harpercollins|simon)\b')  # 'Published by Berkley' stands in the books of Ace, 'New American Library' in those of Roc and Signet: true, but no imprint of the book


def row_house3254(A, E, ebooks, dry, st, only=None):
    """F3254 ('See Also Deception': 'Prometheus Books', its page "Published by Seventh Street Books, an imprint of Prometheus Books"; volumes 1 and 3 'Seventh Street Books'): the field holds the parent. The own page names one house and not the one that stands there,
    and all other volumes of the author's row, two or more, have that house -> it.
    F3257 ('Strong at the Break', the only volume of Caitlin Strong without the line 'A Forge Book'): 'Tom Doherty Associates' is the company behind Forge, Tor and Orb: a page that names no house of its own, three other volumes or more, all of one of them -> it. A value or lock of yours stays. No request."""
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; pub = lambda it: str(md(it).get('publisher') or '').strip(); hk = lambda p: house_key1011(p); rows = {}
    for l_, it in ebooks:
        for n, _ in A.split_series_name(md(it).get('seriesName') or '', E.lib_series_names732(l_)):
            for a in E.author_list732(md(it).get('authorName'))[:1]: rows.setdefault((l_, E.series_key732(n), Q.author_key(a)), {})[it['id']] = (l_, it)
    read_ = None
    for r in rows.values():
        ps = {i: pub(it) for i, (_, it) in r.items()}
        if len(r) < 3 or len({hk(p) for p in ps.values() if p}) != 2: continue
        for i, (l_, it) in r.items():
            was, k, m = ps[i], f"{l_}_{i}", md(it); rest = [p for j, p in ps.items() if j != i]
            if only is not None and i not in only or not was or len({hk(p) for p in rest}) != 1 or hk(rest[0]) in ('', hk(was)): continue
            if A.yours981(k, 'publisher', was) or held_(A, Q, k, it, 'publisher'): continue
            if read_ is None: read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}
            e = read_.get(k) or {}; np_ = {hk(h) for q, h in e.get('np') or () if q != 'o'} - {''}; p = max(sorted(set(rest)), key=rest.count)
            if e.get('v') != 'right' or e.get('many') or RE_GROUP3070.search(p) or WIDE3070.match(p): continue   # never from the house to the company ('Strong Enough to Die')
            if re.match(r'(?i)tom doherty associates', was): ok = len(rest) >= 3 and 'nd' in e and np_ <= {hk(was)} and family1164(p) == 'Macmillan'
            else:
                # the edition here has to be the one the page speaks of: its number is printed there or belongs to that house, and is not one of the house that stands there ('The Eye of Zoltar': the Canadian HarperCollins, its page names the first, British publisher)
                n_ = E.isbn13_755(m.get('isbn')); of_ = {hk(h) for h in [*(str((x.get('publisher') or {}).get('name') or '') for _, x in E.RI.numbers(A, E).get(n_, ())), *map(str, (E.RI.owners(A).get(n_) or [])[3:4])]} - {''} if n_ else set()
                ok = np_ == {hk(p)} and any(q in 'eupl' for q, h in e.get('np') or () if hk(h) == hk(p)) and (hk(p) in of_ or (not n_ or n_ in {str(x[0]) for x in e.get('ni') or ()}) and (hk(was) not in of_ or bool(RE_GROUP3070.search(was))))
            if not ok: continue
            f_ = E.full(i); em = f_['media']['metadata']
            if str(em.get('publisher') or '').strip() != was or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
            if not (dry and not A.DRY_RUN or A.abs_update(i, k, em.get('title'), {'publisher': p}, em, 'imprint3070')): continue
            m['publisher'] = p; st['imprint3070'] = st.get('imprint3070', 0) + 1; logging.info(f"   📕 '{em.get('title')}': publisher '{was}' -> '{p}' (all other volumes of the row have it{', the other one is the company behind it' if re.match('(?i)tom doherty', was) else ' and its own copyright page names it'})")


NO_RIVAL3322 = {'disney electronic content': '', 'random house worlds': 'Del Rey'}  # F3322: names Hardcover and Open Library give an edition that are no house beside the imprint: a distribution of the group ('' = beside any), or the division the imprint belongs to (only beside that one)


RE_TAIL3369 = re.compile(r'(?i)[\s,]+(?:pub(?:lishing|lishers?)?\.?\s+group|group|books|press|pub\.?|publishing|publishers?)\.?$')


def full_name3369(A, E, ebooks, dry, st, only=None):
    """F3369 ('Lucifer's Hammer' with 'Ballantine Pub. Group', its page "Ballantine Books"; 'What Is Real?' with 'John Murray Press', its page "John Murray"): the group carries the name of its house, so F3070, which compares the names without 'Books', 'Group' and 'Press', saw no difference.
    What the book's own page says in full stands: only when the present name ends in 'Group' or 'Press', the page names this one house and no other, and three other e-books here have it in that form (one, when the page names it in two places)."""
    from collections import Counter
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; pub = lambda it: str(md(it).get('publisher') or '').strip()
    def base(p):
        p = str(p or '').strip()
        while (x := RE_TAIL3369.sub('', p)) != p: p = x
        return Q.spell_key790(p)
    todo = [(l_, it) for l_, it in ebooks if (only is None or it['id'] in only) and re.search(r'(?i)\b(?:group|press)\.?$', pub(it))]
    if not todo: return
    read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}; uses = Counter(pub(it) for _, it in ebooks if pub(it))
    for l_, it in todo:
        k, m, was = f"{l_}_{it['id']}", md(it), pub(it); e = read_.get(k) or {}
        if e.get('v') != 'right' or e.get('many') or A.yours981(k, 'publisher', was) or held_(A, Q, k, it, 'publisher'): continue
        said = {Q.house980(c) for q, h in e.get('np') or () if q in ('e', 'p', 'u', 'l', 'f') for c, s in [E.publisher_clean755(h)] if s == 'ok'}; twice = Counter(Q.house980(E.publisher_clean755(h)[0]) for _, h in e.get('np') or ())  # named in two places of its page, one other e-book is enough
        if len(said) != 1 or (p := said.pop()) == was or re.search(r'(?i)\bgroup\b', p) or base(p) != base(was) or not base(p) or uses[p] < (1 if twice[p] > 1 else 3): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != was or em.get('title') != m.get('title') or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
        if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, 'imprint3070')): continue
        m['publisher'] = p; st['imprint3070'] = st.get('imprint3070', 0) + 1; logging.info(f"   📕 '{em.get('title')}': publisher '{was}' -> '{p}' (the house's full name on its own copyright page)")


def imprint3070(A, E, ebooks, dry, st, only=None):
    """F3070 (M29 of the checklist; 'The Bear and the Nightingale' with 'Random House Publishing Group', its page says "Del Rey, an imprint of Random House"): an e-book shows the group, its own copyright page names the house -> the house.
    Only when the page names ONE house (page_house2530, the group's own names left out), it belongs to the group that stands there (family1164), three other e-books here have it, and the other volumes of the series name no other house of that group,
    nor does Hardcover's or Open Library's edition with this very ISBN ('Artemis': the page Crown, the number Ballantine). Against those two sources, 2026-12-28: 40 the same house, 13 only the group, 16 not known.
    Page, Hardcover and Open Library all name it: then also against the other volumes ('Illidan': Del Rey). The two sources without the page are NO proof: over all e-books with a house they agree with the page 107 : 26, some 5 % are really wrong; the ISBN's prefix does not settle it either.
    An owner's value and a lock stay. No request, no file: 'np' of ebook_content.json."""
    from collections import Counter
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; sk = lambda p: Q.spell_key790(Q.house980(p)); pub = lambda it: str(md(it).get('publisher') or '').strip()
    wide = lambda p: bool(RE_GROUP3070.search(p) or WIDE3070.match(p)); rows = lambda l_, it: {E.series_key732(n) for n, _ in A.split_series_name(md(it).get('seriesName') or '', E.lib_series_names732(l_)) if n}
    todo = [(l_, it) for l_, it in ebooks if (only is None or it['id'] in only) and RE_GROUP3070.search(pub(it)) and family1164(pub(it)) and not A.yours981(f"{l_}_{it['id']}", 'publisher', pub(it)) and not held_(A, Q, f"{l_}_{it['id']}", it, 'publisher')]
    try: row_house3254(A, E, ebooks, dry, st, only)
    except Exception as x: logging.warning(f"   📕 Publishers of one row: failed ({type(x).__name__}: {x})")
    try: full_name3369(A, E, ebooks, dry, st, only)
    except Exception as x: logging.warning(f"   📕 The house's full name: failed ({type(x).__name__}: {x})")
    if not todo: return
    read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}; uses, spelt, near = Counter(), {}, {}
    for l_, it in ebooks:
        if not (p := pub(it)) or wide(p): continue
        for h in {sk(p), house_key1011(p)} - {''}: uses[h] += 1; spelt.setdefault(h, Counter())[p] += 1
        for r in rows(l_, it): near.setdefault(r, {})[it['id']] = p
    def spell(h):
        c, s = E.publisher_clean755(h); c = c if s == 'ok' else ''; k_ = next((x for x in (sk(c), house_key1011(c)) if x and uses[x] >= 3), None) if c else None
        return spelt[k_].most_common(1)[0][0] if k_ else c
    for l_, it in todo:
        k, m, was = f"{l_}_{it['id']}", md(it), pub(it); e = read_.get(k) or {}; g = family1164(was)
        i13 = E.isbn13_755(m.get('isbn')); one = lambda h: bool(h) and not wide(h) and family1164(h) == g and house_key1011(h) not in ('', house_key1011(was)); own_ = e.get('v') == 'right' and not e.get('many')
        hc_ = [h for _, x in E.RI.numbers(A, E).get(i13, ()) if one(h := str((x.get('publisher') or {}).get('name') or ''))] if i13 else []; ol_ = [h for h in map(str, (E.RI.owners(A).get(i13) or [])[3:4]) if one(h)] if i13 else []
        said = {house_key1011(h) for q, h in e.get('np') or () if q in ('e', 'p', 'u', 'l', 'f') and one(h)} if own_ else set()
        two = hc_ and ol_ and len(ks := {house_key1011(h) for h in hc_ + ol_}) == 1 and ks & said and spell(ol_[0]) or ''
        p = two or not own_ and '' or page_house2530([(q, h) for q, h in e.get('np') or () if q in ('e', 'p', 'u', 'l', 'f') and not RE_GROUP3070.search(h)], {'authors': E.author_list732(m.get('authorName'))}, spell, lambda h: False)
        if not p or wide(p) or p == 'Random House' and not any(q == 'u' and sk(h) == sk(p) for q, h in e.get('np') or ()) or family1164(p) != g or max(uses[sk(p)], uses[house_key1011(p)]) < 3: continue
        plain_ = own_ and any(q in 'epul' and sk(spell(h)) == sk(p) for q, h in e.get('np') or ())  # F3293 ('The Last Druid': its page "Del Rey" like 20 other volumes, one has 'Ballantine Books'): what the page says plainly needs no agreement of the row
        if not two and not plain_ and any(family1164(h) == g and house_key1011(h) != house_key1011(p) for r in rows(l_, it) for i, h in near.get(r, {}).items() if i != it['id']): continue
        if any(house_key1011(h) != house_key1011(p) and not ((x_ := NO_RIVAL3322.get(re.sub(r"\s+", " ", h).strip().lower())) is not None and x_ in ("", p)) for h in hc_ + ol_): continue  # F3322 ('Queen's Hope': Hardcover's 'Disney Electronic Content', its page "Disney Lucasfilm Press"; 'Brotherhood': Open Library's 'Random House Worlds', its page "Del Rey"')
        if not two and any(q == 'k' and one(h) and house_key1011(h) != house_key1011(p) for q, h in e.get('np') or ()): continue  # 'Troubled Blood': "published in Great Britain by Sphere" (and Sphere's number) beside a line 'Mulholland Books': two editions on one page
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != was or em.get('title') != m.get('title') or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
        if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, 'imprint3070')): continue
        m['publisher'] = p; st['imprint3070'] = st.get('imprint3070', 0) + 1; logging.info(f"   📕 '{em.get('title')}': publisher '{was}' -> '{p}' (the group; {'its copyright page, Hardcover and Open Library name the house' if two else 'its own copyright page names the house'})")


def page_house3271(A, E, ebooks, dry, st, only=None):
    """F3271 ('Words of Radiance' with 'Gollancz' from the file's record, its page says "Tom Doherty Associates" and prints Tor's e-book number 9781429949620): publisher and number belong to two houses, and the file proves the NUMBER's. The page names one house
    of another group than the publisher, nothing of the publisher's own group, and the number the page prints as its own is that house's: by Hardcover's edition with it, else by its block. Only a file that was read as the right book; an owner's value and a lock stay."""
    from collections import Counter
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; sk = lambda p: Q.spell_key790(Q.house980(p)); pub = lambda it: str(md(it).get('publisher') or '').strip()
    read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}; blocks = E.RI.blocks3270(A, E, __import__(__name__), ebooks); uses, spelt = Counter(), {}
    for _, it in ebooks:
        if p := pub(it):
            uses[sk(p)] += 1; spelt.setdefault(sk(p), Counter())[p] += 1
    def spell(h):
        c, s = E.publisher_clean755(h); c = c if s == 'ok' else ''; return spelt[sk(c)].most_common(1)[0][0] if c and sk(c) in spelt else c  # by the name alone: 'Bantam Press' of London is not 'Bantam Books'
    for l_, it in ebooks:
        k, m, was = f"{l_}_{it['id']}", md(it), pub(it); e = read_.get(k) or {}; f = family1164(was)
        if not f or only is not None and it['id'] not in only or e.get('v') != 'right' or e.get('many') or not e.get('np') or not e.get('ni'): continue
        if any(family1164(h) == f or house_key1011(h) == house_key1011(was) for _, h in e['np']): continue
        np_ = [(q, h) for q, h in e['np'] if q in ('e', 'p', 'u', 'l', 'f')]; name = lambda x: page_house2530(x, {'authors': E.author_list732(m.get('authorName'))}, spell, lambda h: False); p = name(np_)
        if p and uses[sk(p)] < 3: p = name([(q, h) for q, h in np_ if uses[sk(spell(h))] >= 3])  # 'Proven Guilty': 'New American Library', first published by 'Roc'
        g = family1164(p)
        if not g or g == f or {f, g} in _KIN1164 or uses[sk(p)] < 3: continue
        n = {i for x, q in e['ni'] if q == 'e' and not E.RI.key3270(x) and (i := E.isbn13_755(x))} or {i for x, q in e['ni'] if q == '' and not E.RI.key3270(x) and (i := E.isbn13_755(x))}
        fam = [{x for _, d in E.RI.numbers(A, E).get(i, ()) if (x := family1164(str((d.get('publisher') or {}).get('name') or '')))} or {block_family1164(i, it['id'], blocks)} for i in n]
        if not fam or any(x != {g} for x in fam) or A.yours981(k, 'publisher', was) or held_(A, Q, k, it, 'publisher'): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != was or em.get('title') != m.get('title') or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
        if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, 'page_house3271')): continue
        m['publisher'] = p; st['page_house3271'] = st.get('page_house3271', 0) + 1; logging.info(f"   📕 '{em.get('title')}': publisher '{was}' -> '{p}' (its own copyright page names that house and prints its number)")


def page_author3279(A, E, ebooks, dry, st, only=None):
    """F3279 ('The Detective' with the publisher 'Scott Sigler', its page says 'Dark Øverlord Media' like the other volumes; 'The Atlantis Complex' with 'Eoin Colfer', page 'Disney Hyperion'): the shop's record gives the author as the publisher, the book's own copyright
    page names a house (kinds e, p, u, l) -> the house. A page that names nobody ('The Starter'): the numbers of the file stand in the block (ten digits) of two or more other volumes of the row, all of one house. The author's name in the house's stays, an owner's value and a lock, too."""
    from collections import Counter
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; sk = lambda p: Q.spell_key790(Q.house980(p)); pub = lambda it: str(md(it).get('publisher') or '').strip(); aus = lambda it: E.author_list732(md(it).get('authorName'))
    todo = [(l_, it) for l_, it in ebooks if pub(it) and sk(pub(it)) in {sk(a) for a in aus(it)} and (only is None or it['id'] in only)]
    if not todo: return
    read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}; spelt = {}
    for _, it in ebooks:
        if p := pub(it): spelt.setdefault(sk(p), Counter())[p] += 1
    def spell(h):
        c, s = E.publisher_clean755(h); c = Q.house980(c) if s == 'ok' else ''; return spelt[sk(c)].most_common(1)[0][0] if c and sk(c) in spelt else c
    rows = lambda l_, it: {E.series_key732(n) for n, _ in A.split_series_name(md(it).get('seriesName') or '', E.lib_series_names732(l_)) if n}
    blk = lambda k: {i[:10] for x, _ in (read_.get(k) or {}).get('ni') or () if not E.RI.key3270(x) and (i := E.isbn13_755(x))}
    for l_, it in todo:
        k, m, was = f"{l_}_{it['id']}", md(it), pub(it); e = read_.get(k) or {}; au = aus(it); names = {w for a in au for w in [sk(a), sk(a.split()[-1])] if len(w) > 3}
        if e.get('v') != 'right' or e.get('many') or A.yours981(k, 'publisher', was) or held_(A, Q, k, it, 'publisher'): continue
        if any(sk(h) in {sk(a) for a in au} for _, h in e.get('np') or ()): continue  # the page names him, too
        p = page_house2530([(q, h) for q, h in e.get('np') or () if q in ('e', 'p', 'u', 'l')], {'authors': au}, spell, lambda h: False); why = 'its own copyright page names the house'
        if not p and not e.get('np') and m.get('isbn') and (b := blk(k)) and (r := rows(l_, it)):
            near = [sk(pub(x)) for q, x in ebooks if x['id'] != it['id'] and set(aus(x)) & set(au) and rows(q, x) & r and blk(f"{q}_{x['id']}") & b and pub(x) and sk(pub(x)) not in {sk(a) for a in aus(x)}]
            if len(near) > 1 and len(set(near)) == 1: p, why = spelt[near[0]].most_common(1)[0][0], 'its number stands in the block of the other volumes'
        if not p or any(n in sk(p) for n in names): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != was or em.get('title') != m.get('title') or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
        if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, 'page_author3279')): continue
        m['publisher'] = p; st['page_author3279'] = st.get('page_author3279', 0) + 1; logging.info(f"   📕 '{em.get('title')}': publisher '{was}' -> '{p}' (the author; {why})")


def page_proof3294(A, E, ebooks, dry, st, only=None):
    """F3294, what F3271 leaves although the page settles it. All of them only in a file read as the right book, with a publisher the page does not name (nor another house of its group; 'originally published by' does not count).
    a) as F3271, for a house few books here have ('City of Miracles': 'Quercus', page 'Broadway Books', number of Penguin Random House; 'Bilbo's Last Song': Knopf; 'Breach Zone': Headline on a line of its own): page and number agree, so it only has to be a house Hardcover's kept lists know.
    b) a house of no known group ('The Eagle Has Landed': Open Road; 'The Queen of Nothing': Hot Key Books): the page says it plainly (e, p, u, l) and the number of the book is not the publisher's, either.
    c) the page names the present publisher, too ('The Fellowship of the Ring': 'Houghton Mifflin' beside "published by HarperCollins"): Hardcover's edition with exactly the number the page calls the e-book's is of a house the page names plainly, the present one it does not name plainly.
    Never the author's own name; an owner's value and a lock stay. No request."""
    from collections import Counter
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; sk = lambda p: Q.spell_key790(Q.house980(p)); hk = lambda p: house_key1011(p) or sk(p); pub = lambda it: str(md(it).get('publisher') or '').strip()
    read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}; blocks = E.RI.blocks3270(A, E, __import__(__name__), ebooks); num = E.RI.numbers(A, E); uses, spelt, there = Counter(), {}, Counter()
    for _, it in ebooks:
        if p := pub(it): uses[sk(p)] += 1; spelt.setdefault(sk(p), Counter())[p] += 1
    for v in num.values():
        for h in {sk(str((x.get('publisher') or {}).get('name') or '')) for _, x in v} - {''}: there[h] += 1
    def spell(h):
        c, s = E.publisher_clean755(h); c = c if s == 'ok' else ''; return spelt[sk(c)].most_common(1)[0][0] if c and sk(c) in spelt else Q.house980(c.title() if c.isupper() and len(c) > 5 else c) if c else ''
    fam = lambda i, k: {x for _, d in num.get(i, ()) if (x := family1164(str((d.get('publisher') or {}).get('name') or '')))} or {block_family1164(i, k, blocks)} - {''}
    for l_, it in ebooks:
        k, m, was = f"{l_}_{it['id']}", md(it), pub(it); e = read_.get(k) or {}; i13 = E.isbn13_755(m.get('isbn')); f = family1164(was)
        if not was or not i13 or only is not None and it['id'] not in only or e.get('v') != 'right' or e.get('many') or not e.get('np') or not e.get('ni'): continue
        au = E.author_list732(m.get('authorName')); np_ = [(q, h) for q, h in e['np'] if q != 'o' and not re.search(r'(?i)permission|arrangement', h)]; name = lambda x: page_house2530(x, {'authors': au}, spell, lambda h: False, lambda h: True)
        own = {q for x, q in e['ni'] if E.isbn13_755(x) == i13 and not E.RI.key3270(x)}; core = lambda p: re.sub(r'\b(?:the|publishing|publishers?|books?|press|usa|uk|us|group|company|inc|ltd|limited)\b|\W', '', E.fold(p)); bad = lambda p: not p or RE_GROUP3070.search(p) and not re.match('(?i)headline', p) or re.match('(?i)(?:the )?(?:berkley|bantam dell)', p) or hk(p) == hk(was) or core(p) == core(was) or any(len(a) > 5 and sk(a) in sk(p) for a in au) or max(uses[sk(p)], there[sk(p)]) < 3; p = why = ''
        if not any(hk(h) == hk(was) or f and family1164(h) == f for _, h in np_):
            p = name([(q, h) for q, h in np_ if q in 'epulf']) or name([(q, h) for q, h in np_ if q in 'epulf' and not WIDE3070.match(spell(h))]) or name([(q, h) for q, h in np_ if q == 'a']) if f else ''; g = family1164(p); n_ = {i for x, q in e['ni'] if q == 'e' and not E.RI.key3270(x) and (i := E.isbn13_755(x))} or {i for x, q in e['ni'] if q == '' and not E.RI.key3270(x) and (i := E.isbn13_755(x))}
            if g and g != f and {f, g} not in _KIN1164 and own & {'e', ''} and i13 in n_ and (fam(i13, it['id']) == {g} or 'e' in own and block_family1164(i13, it['id'], blocks) == g): why = 'its own copyright page names that house and prints its number'
            else:
                p = name([(q, h) for q, h in np_ if q in 'epul']); why = 'its own copyright page names that house, the number is not the other one\'s' if f and p and not family1164(p) and (x := fam(i13, it['id'])) and f not in x and not any({f, y} in _KIN1164 for y in x) else ''
        elif 'e' in own and not any(q in 'epul' and sk(spell(h)) == sk(was) for q, h in np_):
            hs = {hk(h): h for _, d in num.get(i13, ()) if (h := str((d.get('publisher') or {}).get('name') or ''))}
            if len(hs) == 1 and hk(was) not in hs and (o := [spell(h) for q, h in np_ if q in 'epul' and hk(h) in hs]): p, why = o[0], "its own copyright page and Hardcover's edition with the number it prints name that house"
        if not why or bad(p) or RE_GROUP3070.search(was) and family1164(p) == f and WIDE3070.match(p) or A.yours981(k, 'publisher', was) or held_(A, Q, k, it, 'publisher') or E.foreign_pub824(p, i13): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != was or em.get('title') != m.get('title') or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
        if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, 'page_proof3294')): continue
        m['publisher'] = p; st['page_proof3294'] = st.get('page_proof3294', 0) + 1; logging.info(f"   📕 '{em.get('title')}': publisher '{was}' -> '{p}' ({why})")


RE_US3300 = re.compile(r'^978(?:0312|0765|08125|14299|14668|1250)')  # number blocks of the American Macmillan houses (St. Martin's, Tor, their e-books)


def american_tor3300(A, E, ebooks, dry, st, only=None):
    """F3300 ('Ender in Exile', 'Lord of Chaos'): 'Tor' alone is the British house here (HOUSES980), the American one is 'Tor Books'. An e-book with 'Tor' and a number from an American block, or whose own page names Tom Doherty Associates beside a number
    that is not British (978-0-230 / 0-330 / 1-4472 / 1-5098 / 1-5290 / 1-0350: Pan Macmillan) -> 'Tor Books'. Never when the page names Pan Macmillan. An owner's value and a lock stay. No request."""
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; todo = [(l_, it) for l_, it in ebooks if (only is None or it['id'] in only) and str(md(it).get('publisher') or '').strip() == 'Tor']
    if not todo: return
    read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}
    for l_, it in todo:
        k, m, p = f"{l_}_{it['id']}", md(it), 'Tor Books'; e = read_.get(k) or {}; i13 = str(E.isbn13_755(m.get('isbn')) or ''); np_ = [str(h) for q, h in e.get('np') or () if q != 'o'] if e.get('v') in (None, 'right') and not e.get('many') else []
        if any(re.search(r'(?i)pan ?macmillan|\btor uk\b', h) for h in np_): continue
        why = 'its number is one of the American house' if RE_US3300.match(i13) else 'its own copyright page names Tom Doherty Associates' if i13 and not re.match(r'978(?:0230|0330|14472|15098|15290|10350)', i13) and any(re.search('(?i)tom doherty', h) for h in np_) else ''
        if not why or E.foreign_pub824(p, i13) or A.yours981(k, 'publisher', 'Tor') or held_(A, Q, k, it, 'publisher'): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != 'Tor' or em.get('title') != m.get('title') or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
        if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, 'american_tor3300')): continue
        m['publisher'] = p; st['american_tor3300'] = st.get('american_tor3300', 0) + 1; logging.info(f"   📕 '{em.get('title')}': publisher 'Tor' -> '{p}' ({why})")


def self_published3292(A, E, m, e, eds):
    """Published by the author himself, by proof: an own number 979-8, KDP / CreateSpace / 'Independently published' on the page or at Hardcover, the author's name as publisher there or on the page; or a serial from the web. Its field stays empty."""
    Q = __import__('abs_series'); sk = lambda p: Q.spell_key790(Q.house980(p)); au = {sk(a) for a in E.author_list732(m.get('authorName'))} - {''}
    ps = [str((x.get('publisher') or {}).get('name') or '') for x in eds] + [h for _, h in e.get('np') or ()]; ns = [m.get('isbn'), *(x for x, q in e.get('ni') or () if q in ('e', ''))]
    return '(Web)' in str(m.get('seriesName') or '') or any(str(E.isbn13_755(x) or '').startswith('9798') for x in ns) or any(h and (RE_SELF1011.search(h) or RE_MARK2531.search(h) or RE_POD2530.search(h) or any(a in sk(h) for a in au if len(a) > 5 or a == sk(h))) for h in ps)


def ebook_lists3295(A, E, ebooks, dry, only=None):
    """F3295: Hardcover's edition lists for the e-books without a publisher or with the group's name, of which none is stored: first of all in the normal run, ten books a request, each book once (the book's number in 'publisher_lists3295.json'; asked again when Hardcover's book changes).
    Not above LISTS3295 requests of the day, not beyond the share for known books (hc_backlog_used). -> books asked"""
    if dry or A.DRY_RUN or not ebooks or not A.HARDCOVER_ENABLED or A.HC_STATE.get('disabled') or A.hc_backlog_used(): return 0
    md = lambda it: (it.get('media') or {}).get('metadata') or {}; path = os.path.join(A.SCRIPT_DIR, 'publisher_lists3295.json'); done = A.rw_json(path, track=False) if os.path.exists(path) else {}; done = done if isinstance(done, dict) else {}; have = {str(h) for h, _ in E.kept_editions1011()}; todo = []
    read_ = None
    for l_, it in ebooks:
        k, m = f"{l_}_{it['id']}", md(it); p = str(m.get('publisher') or '').strip(); hid = str((A.HC_CACHE.get(k) or {}).get('id') or '')
        if only is not None and it['id'] not in only or p and not RE_GROUP3070.search(p) or not hid.isdigit() or str(done.get(k) or '') == hid or hid in have: continue
        if read_ is None: read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}
        e = read_.get(k) or {}
        if not any(q != 'o' and not RE_GROUP3070.search(h) for q, h in e.get('np') or ()) and not self_published3292(A, E, m, e, ()): todo.append((k, hid))  # where the page names a house it decides, no list is needed
    n = 0
    for x in range(0, len(todo), 10):
        if A.HC_STATE.get('disabled') or A.hc_backlog_used() or A.hc_usage_today() >= LISTS3295: break
        part = todo[x:x + 10]; E.prefetch819([k for k, _ in part], books=False)
        if not (got := [(k, h) for k, h in part if int(h) in E._EDS766]): break  # no answer: the next run
        done.update(got); n += len(got)
    if n: A.rw_json(path, done); logging.info(f"   📕 Hardcover's edition lists for {n} e-books without a publisher's house ({len(todo) - n} left)")
    return n


LISTS3295 = 42000  # requests of the day after which this one question waits (user's coordinator 2026-12-28: the day's 50,000 are for the new books, too)
SRC_ROW3292 = 'row_house3292'


def row_house3292(A, E, ebooks, dry, st, only=None):
    """F3292: the publisher of an e-book whose own page names no house: empty, or the group instead of the house ('Random House Publishing Group' -> a house of that group). Two proofs, each measured against the pages that name a house (2026-12-28):
    four or more other volumes of the author's row, all of one house (606 of 613); or Hardcover's e-book editions of this language name exactly one house and it is the one all other volumes have (257 of 259). Hardcover alone (82 %) and the number's record alone (76 %) are none.
    Never for a self-published book or a web serial, never the author's name, never against the group of the book's own number. 'Tor' alone is the British house here (HOUSES980): where the American company stood it is 'Tor Books'. THE PAGE DECIDES LAST: names it a house, this rule does not write, and its own earlier value gives way to the page's. No request."""
    from collections import Counter
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; sk = lambda p: Q.spell_key790(Q.house980(p)); hk = lambda p: house_key1011(p) or sk(p); pub = lambda it: str(md(it).get('publisher') or '').strip()
    house = lambda p: bool(p) and not RE_GROUP3070.search(p) and not RE_POD2530.search(p) and not RE_SELF1011.search(p) and not WIDE3070.match(p) and sk(p) != 'random house'; rows, spelt = {}, {}
    for l_, it in ebooks:
        for n, _ in A.split_series_name(md(it).get('seriesName') or '', E.lib_series_names732(l_)):
            for a in E.author_list732(md(it).get('authorName'))[:1]: rows.setdefault((l_, E.series_key732(n), Q.author_key(a)), {})[it['id']] = it
        if p := pub(it): spelt.setdefault(sk(p), Counter())[p] += 1; spelt.setdefault(hk(p), Counter())[p] += 1
    mine = {}
    for r in rows.values():
        for i in r: mine.setdefault(i, []).append(r)
    todo = [(l_, it) for l_, it in ebooks if it['id'] in mine and (only is None or it['id'] in only) and (not pub(it) or RE_GROUP3070.search(pub(it)) or A.publisher_by3304(f"{l_}_{it['id']}", pub(it)) == SRC_ROW3292)]
    if not todo: return
    read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}; blocks = E.RI.blocks3270(A, E, __import__(__name__), ebooks); num = E.RI.numbers(A, E); by = {}
    for h, x in E.kept_editions1011():
        if not E.edition_audio755(x): by.setdefault(str(h), []).append(x)
    lang = lambda x: E.lang_of(x) or 'english'; spell = lambda h: (spelt.get(sk(h)) or spelt.get(hk(h)) or Counter({Q.house980(h): 1})).most_common(1)[0][0]
    for l_, it in todo:
        k, m, was = f"{l_}_{it['id']}", md(it), pub(it); e = read_.get(k) or {}; ours = bool(was) and A.publisher_by3304(k, was) == SRC_ROW3292
        if e.get('v') != 'right' or e.get('many') or 'nd' not in e and 'np' not in e and 'nv' not in e or was and not ours and not family1164(was): continue
        said = [h for q, h in e.get('np') or () if q != 'o' and not RE_GROUP3070.search(h) and not re.search(r'(?i)permission|arrangement', h)]; au = E.author_list732(m.get('authorName')); p = ''
        if ours:
            if not said: continue
            p = page_house2530(e['np'], {'authors': au}, lambda h: spell(c[0]) if (c := E.publisher_clean755(h))[1] == 'ok' else '', lambda h: RE_GROUP3070.search(h)); why = 'its own copyright page names it'
            if hk(p) == hk(was): continue
        elif not said:
            eds = [x for x in by.get(str((A.HC_CACHE.get(k) or {}).get('id') or ''), ()) if lang((x.get('language') or {}).get('language')) == lang(m.get('language'))]
            if self_published3292(A, E, m, e, eds): continue
            near = {i: h for r in mine[it['id']] for i, x in r.items() if i != it['id'] and lang(md(x).get('language')) == lang(m.get('language')) and house(h := pub(x))}; c = Counter(map(hk, near.values())); hc = {hk(h) for x in eds if x.get('reading_format_id') == 4 and house(h := Q.house980(str((x.get('publisher') or {}).get('name') or '')))}
            other = {i: pub(x) for r in mine[it['id']] for i, x in r.items() if i != it['id'] and pub(x)}; alone = any(RE_SELF1011.search(h) or RE_MARK2531.search(h) for h in other.values())  # 'Spellmonger': 19 volumes 'Podium', three 'CreateSpace': he publishes himself, the row proves nothing, whatever Hardcover says of one edition
            if len(c) == 1 and not alone and (len(near) >= 4 or hc == set(c)) and not any(family1164(h) and family1164(h) != family1164(next(iter(near.values()))) for h in other.values()): p = Counter(near.values()).most_common(1)[0][0]; p = 'Tor Books' if sk(p) == 'tor' and re.match('(?i)tom doherty|tor publishing', was) else p; why = f"all {len(near)} other volumes of the row have it" + (", Hardcover's e-book edition, too" if hc == set(c) else '')
            i13 = E.isbn13_755(m.get('isbn')); f = family1164(p); has = {str((d.get('publisher') or {}).get('name') or '') for _, d in num.get(i13, ())} - {''} if i13 else set()
            if p and (was and f != family1164(was) or any(house(h) and hk(h) != hk(p) for h in has) or i13 and (g := {family1164(h) for h in has} - {''} or {block_family1164(i13, it['id'], blocks)} - {''}) and f not in g or i13 and E.foreign_pub824(p, i13) or any(len(sk(a)) > 5 and sk(a) in sk(p) for a in au) or A.publisher_none981(p, {'title': m.get('title'), 'series': [], 'authors': au, 'publishedYear': m.get('publishedYear')})): p = ''
        if not p or A.yours981(k, 'publisher', was) or held_(A, Q, k, it, 'publisher'): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != was or em.get('title') != m.get('title') or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or A.undone_before(k, 'publisher', p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
        if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, SRC_ROW3292)): continue
        m['publisher'] = p; st[SRC_ROW3292] = st.get(SRC_ROW3292, 0) + 1; logging.info(f"   📕 '{em.get('title')}': publisher '{was}' -> '{p}' ({why})")


def two_houses2891(A, E, books, dry, st, only=None):
    """F2891 ('Mango Media LLC / Podium Publishing', volume 2 'Mango Media LLC'): two houses in one field, the file's record -> one of them: the one the other volumes here have, else the one on the file's copyright page, else the one more books here have, else the first.
    Only with blanks around the stroke: 'Crown/Archetype' is one house. Only e-books: Audible itself has pairs ('tacheles! / Roof Music'), and a pair two books here have is a house, too (review)."""
    from collections import Counter
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; sk = lambda p: Q.spell_key790(Q.house980(p)); pub = lambda it: str(md(it).get('publisher') or '').strip()
    todo = [(l_, it) for l_, it in books if re.search(r'\S\s+/\s+\S', pub(it)) and (only is None or it['id'] in only) and not A.yours981(f"{l_}_{it['id']}", 'publisher', pub(it)) and not held_(A, Q, f"{l_}_{it['id']}", it, 'publisher')]
    pairs = Counter(sk(pub(it)) for _, it in books); todo = [(l_, it) for l_, it in todo if l_ in A.EBOOK_LIBRARY_IDS and pairs[sk(pub(it))] < 2]
    if not todo: return
    rows = lambda l_, it: {E.series_key732(n) for n, _ in A.split_series_name(md(it).get('seriesName') or '', E.lib_series_names732(l_)) if n}; read_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}; all_ = Counter(sk(pub(it)) for _, it in books if pub(it))
    for l_, it in todo:
        k, was, m = f"{l_}_{it['id']}", pub(it), md(it); ps = [p for p in re.split(r'\s+/\s+', was) if sk(p)]; mine = rows(l_, it); au = set(E.author_list732(m.get('authorName')))
        if not ps: continue
        near = Counter(sk(pub(i)) for x, i in books if i['id'] != it['id'] and pub(i) and rows(x, i) & mine and set(E.author_list732(md(i).get('authorName'))) & au); page = {sk(h) for q, h in (read_.get(k) or {}).get('np') or () if q != 'f'}
        p = max(ps, key=lambda p: (near[sk(p)], sk(p) in page, all_[sk(p)])); f_ = E.full(it['id']); em = f_['media']['metadata']
        if str(em.get('publisher') or '').strip() != was or em.get('title') != m.get('title') or held_(A, Q, k, it, 'publisher', f_['media'].get('tags')) or not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'publisher': p}, em, 'publisher2891')): continue
        m['publisher'] = p; st['publisher2891'] = st.get('publisher2891', 0) + 1; logging.info(f"   📚 '{em.get('title')}': publisher '{was}' -> '{p}' (two houses in one field)")


def page_stands3304(A, k, was, read_=None):
    """F3304 ('Inversions', 'Vicious': page_house3271 wrote the house of the page, publisher_house1164 the house of the number over it, and back, twice in every run): the publisher is the word of the book's own page (PUB_PAGE3304) and that page still
    speaks: read as the right book, with a house on it (page_author3279 may go by the block of numbers). No other rule writes over it; another reading of the page is the page rules' own matter, they are not asked here."""
    src = A.publisher_by3304(k, was)
    if src not in A.PUB_PAGE3304: return False
    e = ((read_ if read_ is not None else (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}).get(k)) or {}
    return e.get('v') == 'right' and not e.get('many') and (bool(e.get('np')) or src == 'page_author3279')


def publishers(A, E, ebooks, audio, dry, st, only=None):
    """F1010 - F1014 over the listing, only for books whose publisher (e-book: year) is empty; replaced is only an e-book's publisher of another group than its ISBN (F1164). First what is stored: Audible's record of the recording, the blocks of numbers.
    What is left asks Hardcover: 25 audiobooks or 100 ISBNs per request, 300 books per run, again after 30 / 90 / 180 days. only: the new books of a quick run (item ids)."""
    import time
    from collections import Counter
    try: two_houses2891(A, E, [*ebooks, *audio], dry, st, only)
    except Exception as e: logging.warning(f"   📚 Two houses in one field: failed ({type(e).__name__}: {e})")
    try: own_presses3175(A, E, [*ebooks, *audio], dry, st, only)
    except Exception as e: logging.warning(f"   📚 The author's own name as publisher: failed ({type(e).__name__}: {e})")
    try: page_names2530(A, E, ebooks, dry, st, only)
    except Exception as e: logging.warning(f"   📕 Publishers and ISBNs from the copyright pages: failed ({type(e).__name__}: {e})")
    Q = __import__('abs_series'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; sk = Q.spell_key790; now = time.time()
    names = lambda m: {sk(n) for n in str(m.get('narratorName') or '').split(', ') if n} - {''}; ser = lambda l_, m: [E.series_key732(n) for n, _ in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_)) if n]
    empty = lambda m, f='publisher': not str(m.get(f) or '').strip(); none = lambda m: lambda p: A.publisher_none981(p, {**m, 'series': [{'name': n} for n, _ in A.split_series_name(m.get('seriesName') or '')], 'authors': E.author_list732(m.get('authorName')), 'narrators': str(m.get('narratorName') or '').split(', ')})

    page_ = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {} if ebooks else {}
    def write(l_, it, up, src, why, was=''):  # was: the publisher it replaces (F1164)
        k, m = f"{l_}_{it['id']}", md(it); f = next(iter(up))
        if f == 'publisher' and was and page_stands3304(A, k, was, page_): return False
        em = (f_ := E.full(it['id']))['media']['metadata']
        if held_(A, Q, k, it, f, f_['media'].get('tags')) or held_(A, Q, k, it, 'year', f_['media'].get('tags')) and f == 'publishedYear' or (em.get(f) != was if was else not empty(em, f)) or em.get('title') != m.get('title'): return False
        if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), up, em, src)): return False
        m.update(up); st['publisher1010' if f == 'publisher' else 'year1014'] = st.get('publisher1010' if f == 'publisher' else 'year1014', 0) + 1
        logging.info(f"   📚 '{em.get('title')}': {f} {repr(was) + ' -> ' if was else ''}'{up[f]}' ({why})"); return True

    path = os.path.join(A.SCRIPT_DIR, PUB_FILE); state = A.rw_json(path, track=False) if os.path.exists(path) else {}; state = {k: v for k, v in state.items() if isinstance(v, dict)} if isinstance(state, dict) else {}; old = dict(state)
    by = {}
    for l_, it in audio:
        m = md(it)
        for s in ser(l_, m) if not empty(m) else (): by.setdefault((s, frozenset(names(m))), {})[it['id']] = m['publisher']
    ask_a, ask_e = [], []
    for l_, it in audio:
        k, m = f"{l_}_{it['id']}", md(it)
        if (only is None or it['id'] in only) and not empty(m) and (p := series_house2461(A, k, it, m, {i: p_ for s in ser(l_, m) for i, p_ in by.get((s, frozenset(names(m))), {}).items() if i != it['id']}, none(m))) and not A.yours981(k, 'publisher', m['publisher']) and not held_(A, Q, k, it, 'publisher'):
            write(l_, it, {'publisher': p}, SRC_PUB, "Audible's for this very recording, as on the other volumes with this narrator", m['publisher']); continue  # F2461
        if only is not None and it['id'] not in only or not empty(m) or held_(A, Q, k, it, 'publisher'): continue
        r = A.RESULTS.get(k) or {}; a = (A.SOURCE_STATE.get(k) or {}).get('aud') or {}; v = ((r.get('compare') or {}).get('Verlag') or ['', ''])[1:2]; pub = str((v or [''])[0] or '').strip(); dur = (it.get('media') or {}).get('duration') or 0
        own = bool(m.get('asin')) and m.get('asin') == a.get('asin') == r.get('asin') and r.get('status') == 'ok'
        was = str((A.journal_last(k, 'asin') or {}).get('old') or '').strip(); moved = bool(was) and was != m.get('asin')  # the edition the file came with
        if pub and (own or r.get('status') == 'other_edition' and not m.get('asin')) and not A.placeholder_publisher(pub) and not none(m)(pub):
            sib = {i: p for s in ser(l_, m) for i, p in by.get((s, frozenset(names(m))), {}).items()}
            if (p := audible_house1010(own, pub, names(m), {sk(n) for n in a.get('narrators_raw') or []}, dur, a.get('runtime_sec') or 0, list(sib.values()), moved)) and write(l_, it, {'publisher': p}, SRC_PUB, f"Audible {a.get('asin')}, the same narrators, {(a['runtime_sec'] - dur) / dur * 100:+.1f} % length"): continue
        hid = A.hc_facts(k).get('id')
        if hid and due1012(state, k, f"{hid}|{m.get('asin') or ''}", now): ask_a.append((k, l_, it, int(hid), None if moved else m.get('asin'), a.get('runtime_sec') if m.get('asin') and m.get('asin') == a.get('asin') else None))
    count = {}
    for l_, it in [*ebooks, *audio]:
        if not empty(m := md(it)): count.setdefault(E.pub_key761(m['publisher']), Counter())[E.lang_of(m.get('language'))] += 1
    for l_, it in ebooks:  # F1240: emptied here, the next lines fill it from the ISBN
        k, m = f"{l_}_{it['id']}", md(it); was = m.get('publisher') or ''
        if (only is None or it['id'] in only) and not empty(m) and ((o_ := other_market1240(E, was, m.get('isbn'), m.get('language'), count)) or E.abroad1413(was, m.get('isbn'))) and not A.yours981(k, 'publisher', was) and not held_(A, Q, k, it, 'publisher'):
            write(l_, it, {'publisher': ''}, SRC_MARKET, f"{'all other books of this publisher here are German' if o_ else 'a house of another country (F1413)'}, the ISBN {m.get('isbn')} is not its", was)
    swap = swap_left1780(A, E, ebooks)
    for l_, it in ebooks if swap else ():  # F1780: emptied, the next lines fill it from the ISBN
        k, m = f"{l_}_{it['id']}", md(it); was = m.get('publisher') or ''
        if k in swap and (only is None or it['id'] in only) and not A.yours981(k, 'publisher', was) and not held_(A, Q, k, it, 'publisher'): write(l_, it, {'publisher': ''}, SRC_SWAP1780, swap[k], was)
    left = [(l_, it, i) for l_, it in ebooks if (only is None or it['id'] in only) and empty(md(it)) and (i := E.isbn13_755(md(it).get('isbn'))) and not held_(A, Q, f"{l_}_{it['id']}", it, 'publisher')]
    if left:
        hid = lambda l_, it: (A.HC_CACHE.get(f"{l_}_{it['id']}") or {}).get('id') or it['id']; seen, wit = {}, {}
        for h, e in E.kept_editions1011():
            if (i := E.isbn13_755(e.get('isbn_13') or e.get('isbn_10'))) and not E.edition_audio755(e): seen.setdefault(i, ((e.get('publisher') or {}).get('name'), h))
        for l_, it in ebooks:
            m = md(it)
            if empty(m): continue
            if i := E.isbn13_755(m.get('isbn')): seen.setdefault(i, (m['publisher'], hid(l_, it)))
            for w in [*(('s', s) for s in ser(l_, m)), *(('a', E.person_key871(a)) for a in E.author_list732(m.get('authorName')))]: wit.setdefault(w, {})[it['id']] = m['publisher']
        houses = A.spell_map790().get('houses') or (); blocks = isbn_blocks1011([(i, p, b) for i, (p, b) in seen.items() if p], {n for l_, it in ebooks for n, _ in A.split_series_name(md(it).get('seriesName') or '', E.lib_series_names732(l_)) if sk(n) not in houses})
        for l_, it, i in left:
            k, m = f"{l_}_{it['id']}", md(it); w = {x: p for s in ser(l_, m) for x, p in wit.get(('s', s), {}).items()} or {x: p for a in E.author_list732(m.get('authorName')) for x, p in wit.get(('a', E.person_key871(a)), {}).items()}
            if (p := block_house1011(i, hid(l_, it), blocks, list(w.values()))) and not none(m)(p) and write(l_, it, {'publisher': Q.house980(p)}, SRC_BLOCK, f"the block of numbers of ISBN {i}, like the other books of the series / author"): continue
            if due1012(state, k, i, now): ask_e.append((k, l_, it, i))
    wrong, own = {}, set()  # own: F1785
    # F1164: e-book key -> (the group its ISBN belongs to, the publisher that stands there)
    if ebooks:
        hid = lambda l_, it: (A.HC_CACHE.get(f"{l_}_{it['id']}") or {}).get('id') or it['id']; obs, eds = {}, {}
        for h, e in E.kept_editions1011():
            if (i := E.isbn13_755(e.get('isbn_13') or e.get('isbn_10'))) and not E.edition_audio755(e) and (e.get('publisher') or {}).get('name'): obs.setdefault((i, h), e['publisher']['name']); eds.setdefault((i, h), []).append({**e, 'book_id': h})
        mine = [(l_, it, i, h) for l_, it in ebooks if not empty(md(it)) and (i := E.isbn13_755(md(it).get('isbn'))) and (h := hid(l_, it))]
        for l_, it, i, h in mine: obs.setdefault((i, h), md(it)['publisher'])
        blocks = blocks1164((i, p, h) for (i, h), p in obs.items())
        for l_, it, i, h in mine:
            k, m = f"{l_}_{it['id']}", md(it); was = m['publisher']
            if (b_ := house_back1646(A, k, was, md(it).get('isbn'), E.isbn13_755)) and (only is None or it['id'] in only) and not held_(A, Q, k, it, 'publisher'):
                write(l_, it, {'publisher': b_}, SRC_BACK1646, 'the ISBN that spoke against it was not the file\'s own', was); continue
            if page_stands3304(A, k, was, page_): continue  # F3304: before `wrong`, no question to Hardcover either. After house_back1646: that one only takes back F1164's own word, never the page's
            g = other_house1164(was, i, h, blocks)
            if s_ := '' if g else self_house1785(E, m, i, h, blocks): g = s_; own.add(k)  # F1785: whoever wrote the ISBN, this publisher is none
            if not g or k not in own and not file_isbn1164(A, k) or only is not None and it['id'] not in only or held_(A, Q, k, it, 'publisher') or A.yours981(k, 'publisher', was): continue
            p = hc_isbn_house1013(eds.get((i, h)), i, h, m.get('title'), none(m))
            if p and family1164(p) == g:
                own_ = {house_key1011(h): h for q, h in (E.RI._PAGES.get('npk') or {}).get(E.RI.book2532(E, m)) or () if q in ('e', 'p', 'u', 'l') and family1164(h) == g and house_key1011(h) and not RE_GROUP3070.search(h) and not WIDE3070.match(h)}  # F3271, review ('Under Heaven': Hardcover says 'Ace' for the number, the page 'Roc'): the page's own imprint, when it is one here
                o_ = [Counter(v).most_common(1)[0][0] for h in own_ if len(v := [md(i_)['publisher'] for _, i_ in ebooks if house_key1011(md(i_).get('publisher')) == h]) >= 3] if own_ and house_key1011(p) not in own_ else []
                if len(o_) == 1 and not RE_GROUP3070.search(o_[0]): p = o_[0]
                if not write(l_, it, {'publisher': Q.house980(p)}, SRC_SELF1785 if k in own else SRC_WRONG, f"Hardcover's edition with its ISBN {i}, a number of {g}", was): wrong[k] = (g, was)
                continue
            wrong[k] = (g, was)
            if due1012(state, k, i, now): ask_e.append((k, l_, it, i))
    try:  # F1844
        at_ = {f"{l_}_{it['id']}": (l_, it) for l_, it in ebooks if not empty(md(it))}
        rows_ = [(k, E.isbn13_755(md(it).get('isbn')) or '', md(it)['publisher'], (A.HC_CACHE.get(k) or {}).get('id') or it['id'], {(s, E.lang_of(md(it).get('language')) or 'english') for s in ser(l_, md(it))}) for k, (l_, it) in at_.items()]
        def voice_(k): t_ = E._AUDIO_BY750.get(('__folder__', E.folder_key739(at_[k][1].get('path')))); return [md(t_[1]).get('publisher')] if t_ else []
        hk_ = lambda p: house_key1011(p) or sk(Q.house980(p)); here_, more_ = Counter((hk_(r[2]), E.lang_of(md(at_[r[0]][1]).get('language')) or 'english') for r in rows_), {}
        for h, e in E.kept_editions1011():
            if (p := (e.get('publisher') or {}).get('name')) and not E.edition_audio755(e): more_.setdefault((h, hk_(p)), []).append((E.isbn13_755(e.get('isbn_13') or e.get('isbn_10')), E.lang_of((e.get('language') or {}).get('language')) or 'english'))
        def other_(k, i, me):
            g_ = E.lang_of(md(at_[k][1]).get('language')) or 'english'
            return not file_isbn1164(A, k) and (here_[me, g_] > 1 or any(j_ and j_ != i and l2_ == g_ for j_, l2_ in more_.get(((A.HC_CACHE.get(k) or {}).get('id'), me), ())))
        for k, (p, why_) in odd_houses1844(rows_, voice_, other_).items():
            l_, it = at_[k]; was = md(it)['publisher']
            if only is not None and it['id'] not in only or page_stands3304(A, k, was, page_) or A.publisher_by3304(k, was) in ('american_tor3300', SRC_ROW3292) or held_(A, Q, k, it, 'publisher') or A.yours981(k, 'publisher', was) or none(md(it))(p) or A.listing_value('publisher', p) in A._UNDONE_VAL.get((k, 'publisher'), ()): continue
            if write(l_, it, {'publisher': p}, SRC_ODD1844, why_, was): wrong.pop(k, None)
    except Exception as e: logging.warning(f"   📚 Publishers against their series: failed ({type(e).__name__}: {e})")
    for l_, it in ebooks:  # F1014
        k, m = f"{l_}_{it['id']}", md(it); h = A.HC_CACHE.get(k) or {}
        if only is not None and it['id'] not in only or not empty(m, 'publishedYear') or not h.get('id') or E.lang_of(m.get('language')) != 'english' or A.is_light_novel(m.get('genres') or []) or held_(A, Q, k, it, 'publishedYear') or held_(A, Q, k, it, 'year'): continue
        tw = (E._AUDIO_BY750.get(('__folder__', E.folder_key739(it.get('path')))) or (0, {}))[1]; ty = str(md(tw).get('publishedYear') or '')
        if (y := strong_year1014(h.get('y'), h.get('ey'))) and ty in ('', str(y)) and not wd_other1080(A.YS.cached(k).get('wd'), y):
            write(l_, it, {'publishedYear': str(y)}, 'year_hc767', f"Hardcover's first year, {[str(x) for x in h['ey']].count(str(y))} editions of it")
    st['publisher_open'] = len(ask_a) + len(ask_e); n = 0
    if (ask_a or ask_e) and A.HARDCOVER_ENABLED and not dry and not A.DRY_RUN and not A.HC_STATE.get('disabled') and not A.hc_backlog_used():
        def note(k, q, p=''):  # p: there was a publisher, it was not written (the brake, ABS): tomorrow again
            e = state.get(k) or {}; state[k] = {'q': q, 'n': 1, 't': int(now) - (PUB_WAIT[0] - 1) * 86400} if p and A.listing_value('publisher', p) not in A._UNDONE_VAL.get((k, 'publisher'), ()) else {'q': q, 'n': (e.get('n') or 0) + 1 if e.get('q') == q else 1, 't': int(now)}
        for x in range(0, len(ask_a := ask_a[:PUB_MAX]), 25):
            part = ask_a[x:x + 25]; d = E.hc_ask760(HC_AUDIO1012, {'ids': sorted({x[3] for x in part})}); n += 1
            if not isinstance(d, dict) or not isinstance(d.get('books'), list): ask_e = []; break  # no answer: nothing is noted, the next run asks
            got = {b.get('id'): b.get('editions') or [] for b in d['books'] if isinstance(b, dict)}
            for k, l_, it, h, asin, sec in part:
                m = md(it); p = hc_audio_house1012(got.get(h), asin, E.isbn13_755(m.get('isbn')), names(m), (it.get('media') or {}).get('duration') or 0, m.get('language'), none(m), sec)
                if not (p and write(l_, it, {'publisher': p}, SRC_HC, "Hardcover's audio edition of this recording")): note(k, f"{h}|{m.get('asin') or ''}", p)
        ask_e = ask_e[:max(0, PUB_MAX - len(ask_a))]; parts = [ask_e[x:x + 100] for x in range(0, len(ask_e), 100)]
        while parts:
            part = parts.pop(0); d = E.hc_ask760(HC_ISBN1013, {'a': sorted({i for *_, i in part}), 'b': sorted({z for *_, i in part if (z := E.isbn10_755(i))})}); n += 1
            if not isinstance(d, dict) or not isinstance(d.get('editions'), list): break
            if len(d['editions']) >= 400 and len(part) > 1: parts[:0] = [part[:len(part) // 2], part[len(part) // 2:]]; continue  # the list was cut off: a missing edition is no answer
            for k, l_, it, i in part:
                m = md(it); p = hc_isbn_house1013(d['editions'], i, (A.HC_CACHE.get(k) or {}).get('id'), m.get('title'), none(m)); p = '' if market_back1240(A, k, p) or E.abroad1413(p, i) else p; g, was = wrong.get(k) or ('', '')
                if g:  # F1164
                    if not (p and family1164(p) == g): note(k, i)
                    elif write(l_, it, {'publisher': Q.house980(p)}, SRC_SELF1785 if k in own else SRC_WRONG, f"Hardcover's edition with its ISBN {i}, a number of {g}", was): wrong.pop(k)
                    else: note(k, i, p)
                    continue
                if not (p and write(l_, it, {'publisher': p}, SRC_HC, f"Hardcover's edition with the ISBN {i}")): note(k, i, p)
        st['publisher_asked'] = n
    here = {f"{l_}_{it['id']}" for l_, it in [*audio, *ebooks] if empty(md(it))} | set(wrong); libs = {l_ for l_, _ in [*audio, *ebooks]}
    state = {k: v for k, v in state.items() if k in here or k.partition('_')[0] not in libs}
    if state != old and not dry and not A.DRY_RUN: A.rw_json(path, state)
    try: page_author3279(A, E, ebooks, dry, st, only)
    except Exception as e: logging.warning(f"   📕 Author as publisher: failed ({type(e).__name__}: {e})")
    try: page_house3271(A, E, ebooks, dry, st, only)
    except Exception as e: logging.warning(f"   📕 Publisher against the file's own page: failed ({type(e).__name__}: {e})")
    try: page_proof3294(A, E, ebooks, dry, st, only)
    except Exception as e: logging.warning(f"   📕 Publisher against page and number: failed ({type(e).__name__}: {e})")
    try: imprint3070(A, E, ebooks, dry, st, only)  # F3070: after them, F1164 writes groups, too ('Ravencry' was written twice in one run)
    except Exception as e: logging.warning(f"   📕 Imprints instead of groups: failed ({type(e).__name__}: {e})")
    try: row_house3292(A, E, ebooks, dry, st, only)  # F3292: where the page names nobody; after all rules that read the page
    except Exception as e: logging.warning(f"   📕 Publisher from the other volumes: failed ({type(e).__name__}: {e})")
    try: american_tor3300(A, E, ebooks, dry, st, only)
    except Exception as e: logging.warning(f"   📕 The American 'Tor Books': failed ({type(e).__name__}: {e})")
    return st
