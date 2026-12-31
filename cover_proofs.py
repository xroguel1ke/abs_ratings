"""F3567 - F3570 (2026-12-31, the 52 wrong books of the learning set of 1,200): the lettering of an e-book's own cover, read anyway (cover_text.json), as the second witness for its series, authors and name. E-books without an audiobook: with one the audiobook decides.
Nothing is asked and no picture is read here."""
import json, logging, re

RE_ROLE3569 = re.compile(r"(?i)illust|translat|\bedit(?:ed|or)|foreword|introduc|afterword|preface|concept|planning|narrat|\bread by|perform|cover (?:by|art)|\bauthor of|praise|creat(?:ed|or)|based on|\bmaps?\b|adapt|photograph|übersetz|vorwort|herausgegeben|best-?sell")
RE_BARE3569 = re.compile(r"(?i)\W*(?:the\s+)?(?:illustrat(?:or|ions?)|translat(?:or|ion)|editors?|narrat(?:or|ion)|photograph(?:er|s)|artists?|art|foreword|introduction|afterword|preface|übersetz(?:er|erin|ung)|herausgeber(?:in)?|sprecher(?:in)?|vorwort)\W*")
RE_AKA3569 = re.compile(r"(?i)\bwriting\s*as\b|\ba\.?\s?k\.?\s?a\b|\balso known as\b")
RE_NOVEL3567 = re.compile(r"(?i)^an?\s*(.{3,40}?)\s*(?:novel|novella|story|curiosity)$")


def key(t, E): return re.sub(r'[\W_]+', '', __import__('abs_series').fold_accents(str(t or '')).lower())  # not E.fold: it leaves the 'A' of 'Peter A. Flannery' out


def lines(CT, iid):
    """[(lettering, height, place from the top)] of the kept cover of a book, from the top; [] when none is kept."""
    try:
        d = CT.store(); h = (d['i'].get(iid) or [None, None])[1]; x = (d['x'].get(h) or {}).get('x') or []; x = json.loads(x) if isinstance(x, str) else x
        return sorted(((str(r[0]), r[4], r[3]) for r in x if len(r) > 4 and r[1] >= 60), key=lambda r: r[2])
    except Exception: return []


def kept(A, E, iid):
    import cover_text as CT
    if CT.A is None: CT.A, CT.E = A, E
    return lines(CT, iid)


def shows(rows, name, E, only=None):
    """The height of the name on the cover, or 0. A name may stand on several lines ('STEWART' / 'O'NAN'); a line that names a role counts for nobody ('Illustrations by ...', 'Author of ...'), nor what stands under a bare 'FOREWORD BY'.
    A line that ends in 'by' names a role, too, however it was read ('TLLUSTRATIONSBY:', 'WITH ART BY'), except 'by', 'written by', 'novel by' and a part of the name ('RIGBY'); a line that is nothing but a role ('ILLUSTRATOR') belongs to the name over or under it: neither counts.
    only: [names] - nothing but these may stand in the lines ('RIK HOSKIN DYNAMITE FRITZ CASAS')."""
    n = key(name, E); L = []; under = 0; best = 0; own = [n, *(key(y, E) for y in only or ())]
    for t, h, _ in rows:
        k = key(t, E); role = RE_ROLE3569.search(t) or k.endswith('by') and k != 'by' and not k.endswith(('writtenby', 'novelby')) and not any(k in y for y in own)
        if bare := RE_BARE3569.fullmatch(t):
            if L: L[-1] = ('', L[-1][1])
        if role: under = 2 if k.endswith('by') else int(bool(bare))
        L.append(('' if role or under and not role else k, h)); under -= bool(under and not role)
    if len(n) < 5: return 0
    for i in range(len(L)):
        s = ''
        for j in range(i, min(i + 3, len(L))):
            s += L[j][0]
            if n not in s: continue
            rest = s
            for x in sorted((key(y, E) for y in only or ()), key=len, reverse=True): rest = rest.replace(x, '')
            if only is None or len(re.sub(r'^(?:and|with|by|und|mit)|(?:and|with|und|mit|phd)$', '', rest)) <= 3: best = max(best, 1, min(h for _, h in L[i:j + 1]))
            break
    return best


def words_(n, E): return {x for x in E.fold(str(n)).replace('.', ' ').split() if x not in ('phd', 'md', 'dr', 'sir', 'jr', 'sr', 'prof')}


def second(rows, ours, name, E):
    """F3569: the cover shows one of our authors and this one, in letters not much smaller ('STEPHEN KING / STEWART O'NAN', 'BRANDON SANDERSON and JANCI PATTERSON'). Not our author once more ('Herman Pontzer PhD', 'Elio M. García'), nobody of his family (Christopher Tolkien
    edited), no pen name ('writing as Richard Bachman', 'AKA ...'), nor whoever made the series up ('TOM CLANCY' over 'BY M.P. WOODWARD', "ROBERT LUDLUM'S")."""
    w = words_(name, E); last = E.fold(str(name)).split()[-1:]
    if not w or any(w <= (o := words_(a, E)) or o <= w or E.fold(str(a)).split()[-1:] == last for a in ours) or any(RE_AKA3569.search(t) or key(t, E) == 'aka' + key(name, E) for t, *_ in rows): return False
    if any(re.search(rf"\b{re.escape(last[0])}\W?s\b", E.fold(re.sub(r"['’‘`´]", '', t))) or key(t, E).endswith(key(last[0], E) + 's') for t, *_ in rows): return False
    h = shows(rows, name, E, [name, *ours]); mine = [x for a in ours if (x := shows(rows, a, E))]
    if any(re.fullmatch(rf'by{re.escape(key(a, E))}.{{0,4}}', key(t, E)) for a in ours for t, *_ in rows): return False
    return bool(h and mine and h * 2 >= min(mine))


def franchise(rows, heads, E):
    """F3567: 'Star Wars' / 'Star Wars Legends' when the cover carries the franchise's logo as a line of its own, or the strip 'LEGENDS' at its top over the logo (read as 'WTAR', 'WTAA'). 'THE ESSENTIAL LEGENDS COLLECTION' says Legends wherever it stands, on one line or several. -> name or None"""
    k = [(key(t, E), y) for t, _, y in rows]; strip = any(t == 'legends' and y < 130 for t, y in k) or bool(re.search(r'essentiallegend|legendscollection', ''.join(t for t, _ in k)))
    for h in heads:
        if any(t == key(h, E) for t, _ in k) or strip and h == 'Star Wars' and any(re.fullmatch(r'[wsv]ta[a-z]', t) for t, _ in k): return f'{h} Legends' if strip and h == 'Star Wars' else h
    return None


def world(rows, open_rows, E):
    """F3567: 'A COSMERE NOVEL' - a row of this library that stands without numbers on its books. open_rows: {key without the article: name}"""
    for t, *_ in rows:
        if (m := RE_NOVEL3567.match(re.sub(r'\s+', ' ', t).strip())) and (n := open_rows.get(re.sub(r'^the', '', key(m[1], E)))): return n
    return None


def person(ours, folder, hc, rows, E):
    """F3569: the authors in the form the cover has ('Paul Sutter' of the file, 'PAUL M. SUTTER' on the cover, the folder 'Paul M. Sutter'), or None.
    The folder's author is the same person as our first one (last name and first letter, or a slip of the pen in the last name), and the cover shows this form and not ours; or Hardcover has it exactly and the cover shows at least the last name.
    Others of the file go only when neither the cover nor Hardcover knows them ('Nevil Shute Norway, Eric Lomax'). Several people in one name ('Tom Clancy,Mark Greaney', with ';') or a role behind one ('Bev Vincent (ed)') are not judged here: a co-author would be lost."""
    if any(re.search(r'(?i)[,;()\[\]&/]|\s(?:and|und|with|mit)\s', str(a)) for a in ours): return None
    if not ours or not folder or key(folder, E) in {key(a, E) for a in ours} or not rows: return None
    w = lambda n: E.fold(str(n)).replace('.', ' ').split(); a, f = w(ours[0]), w(folder)
    if len(a) < 2 or len(f) < 2 or a[0][0] != f[0][0]: return None
    if a[-1] == f[-1] and len(a) > len(f) and a[0] == f[0]: return None  # an initial more is no slip ('Robert R. McCammon')
    near = __import__('difflib').SequenceMatcher(None, a[-1], f[-1]).ratio(); full = lambda x, y: x == y or len(x) == 1 or len(y) == 1 or len(x) <= 2 or len(y) <= 2 or x.startswith(y) or y.startswith(x)
    if not (a[-1] == f[-1] and full(a[0], f[0]) or a[0] == f[0] and near >= 0.75 and len(f[-1]) >= 6 or len(a) > len(f) and a[:len(f)] == f): return None
    at_hc = any(key(x, E) == key(folder, E) for x in hc)
    if shows(rows, ours[0], E) or not (shows(rows, folder, E) or at_hc and any(f[-1] == key(t, E) for t, *_ in rows)): return None
    return [folder, *(x for x in ours[1:] if shows(rows, x, E) or any(key(x, E) == key(y, E) for y in hc))]


RE_ISBN3570 = re.compile(r'\s*[(\[]?\b(97[89]\d{10}|\d{9}[\dXx])\b[)\]]?\s*$')


def isbn_ok(n):
    n = n.upper()
    if len(n) == 10: return sum((10 if c == 'X' else int(c)) * (10 - i) for i, c in enumerate(n)) % 11 == 0
    return sum(int(c) * (3 if i % 2 else 1) for i, c in enumerate(n)) % 10 == 0


SAME3570 = str.maketrans({'’': "'", '‘': "'", '`': "'"})


def title(t, series, folder, hc, A, E, bare_row=lambda n: False, rows=(), subtitle=''):
    """F3570: a title of the file: an ISBN behind it goes; the row's place behind the volume's name and the row in front of it go ('The Beginning After the End: Amongst the Fallen, Book 8.5', 'The Book of Dust: La Belle Sauvage (Book of Dust, Volume 1)');
    the row in front of a lower-case rest when its other volumes stand without it (bare_row; 'A Thousand Li: the Fourth Fall'); umlauts and apostrophes that Hardcover and the folder share ('The Serpents Tale');
    the words the folder has behind our title, when the cover shows them, too, and Hardcover calls the book so ('Battlefront II' - 'Inferno Squad') or they stand in brackets. -> title or None"""
    new = str(t); bare = lambda x: re.sub(r'^the', '', key(x, E)); hc, folder = str(hc or '').translate(SAME3570).strip(), str(folder or '').translate(SAME3570).strip(); isbn = False
    if (m := RE_ISBN3570.search(new)) and isbn_ok(m[1]) and len(new[:m.start()].strip()) > 2: new = new[:m.start()].strip(' ,-:'); isbn = True
    if m := re.fullmatch(r'(.+?):\s+(.+?)\s*[,(\[]\s*(?:(.+?),?\s+)?(?:book|vol(?:ume|\.)?|band)\s+(\d+(?:\.\d+)?)\s*[)\]]?', new, re.I):
        own = next((q for n, q in series if bare(n) == bare(m[1])), None)
        if (bare(m[3]) == bare(m[1]) if m[3] else own is not None and E.num(own) == E.num(m[4]) and bare_row(m[1])) and len(key(m[2], E)) >= 4 and not re.search(r'\d', m[2]): new = m[2].strip(' ,:;-')
    if (m := re.fullmatch(r'(.+?):\s+((?:the|a|an)\s.+)', new)) and not re.search(r'\d', m[2]) and any(bare(n) == bare(m[1]) for n, _ in series) and bare_row(m[1]): new = m[2][0].upper() + m[2][1:]
    if hc and hc == folder:
        strip = lambda x: ''.join(c for c in __import__('unicodedata').normalize('NFKD', x) if not __import__('unicodedata').combining(c)).replace("'", '').lower(); marks = lambda x: sum(ord(c) > 127 and c.isalpha() or c == "'" for c in x)
        if strip(hc) == strip(new.translate(SAME3570)) and marks(hc) > marks(new.translate(SAME3570)) or isbn and bare(hc) == bare(new) and len(hc) > len(new): new = hc
    if folder and rows and not subtitle and (m := re.fullmatch(re.escape(new) + r'(?:\s+-\s+(.{4,})|\s+(\(.{4,}\)))', folder, re.I)) and shows(rows, m[1] or m[2], E) and (m[2] or key(hc, E) == key(m[1], E)): new = f'{new}: {m[1]}' if m[1] else f'{new} {m[2]}'
    return new if new != t else None


def alone3568(rows):
    """F3568: rows [(key, author, [(series, number)])] -> {series key: [name]}: the row without numbers that stands beside a numbered row on ALL its other volumes, three or more ('Solar Cycle' beside 'The Book of the Long Sun')."""
    by = {}
    for k, au, ser in rows:
        num = {n for n, q in ser if q}; open_ = {n for n, q in ser if not q}
        for n in num: by.setdefault((au, n), []).append((k, open_))
    return by


def run(A, E, books, twin, dry, st, only=None, faulty=()):
    """books: the e-books [(library, item)]; twin(library, item) -> has it an audiobook here? Before the final check; every field you hold stays."""
    import abs_series as Q
    MF = __import__('main_fields'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; heads = Q.umbrella_cfg692()[1]; info, count = {}, {}
    for l_, it in books:
        m = md(it); ser = [(n, str(q or '')) for n, q in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_)) if n]; info[f"{l_}_{it['id']}"] = ser
        for n, q in ser: c = count.setdefault((l_, n), [0, 0]); c[0] += 1; c[1] += bool(q)
    lead = lambda it: key((E.author_list732(md(it).get('authorName')) or [''])[0], E)
    beside = {l: alone3568([(f"{l}_{i['id']}", lead(i), info[f"{l}_{i['id']}"]) for l_, i in books if l_ == l and not i.get('isMissing')]) for l in {l_ for l_, _ in books}}
    def alone_row(l, n):  # three volumes or more of the row stand without its name, none with it
        k_ = re.sub(r'^the', '', key(n, E)); T = [key(md(i).get('title'), E) for z, i in books if z == l and any(re.sub(r'^the', '', key(s, E)) == k_ for s, _ in info[f"{z}_{i['id']}"])]; return sum(k_ not in t for t in T) >= 3 and sum(k_ in t for t in T) <= 1
    ids_ = {f"{z}_{i['id']}": i['id'] for z, i in books}
    def printed(x, n, l, a, k):
        """The covers of the other volumes name the unnumbered row, this one does not: 'The Frugal Wizard's Handbook' is the one 'Secret Project' that is no Cosmere novel."""
        w = re.sub(r'^the', '', key(x, E)); on = lambda z: any(w in key(t, E) for t, *_ in kept(A, E, ids_[z])); return any(on(z) for z, _ in beside[l].get((a, n), ()) if z != k) and not on(k)
    done = 0
    for l_, it in books:
        k = f"{l_}_{it['id']}"
        if only is not None and it['id'] not in only or it.get('isMissing') or k in faulty or (A.OVERRIDES.get(k) or {}).get('ignore'): continue
        try:
            m = md(it); ser = info[k]; au = E.author_list732(m.get('authorName')); rows = kept(A, E, it['id']); up, why = {}, []; free = lambda f: not MF.held_(A, Q, k, it, f)
            if twin(l_, it): continue
            hc = A.HC_CACHE.get(k) or {}; ref = E.folder_ref733(it) or ('', ''); fic = not A.library_nonfiction1103(l_)
            if fic and free('series'):
                new = [x for x in ser if x[0].strip().lower() != 'canon']; says = franchise(rows, heads, E) or None; mine = [x for x in new if Q.franchise_series692(x[0])]
                if says or mine:  # only the umbrella comes, no row of the book goes
                    top = says if not mine else next((f'{h} Legends' if n.lower().startswith(f'{h} legends'.lower()) else h for n, _ in mine for h in heads if n.lower().startswith(h.lower() + (' legends:' if ' legends:' in n.lower() else ':'))), None)
                    if says and mine and says.endswith(' Legends') and top != says: top = None  # the cover says Legends, the row here does not: one of them is wrong, no umbrella is built on it
                    if top and not any(n.lower() in {f'{h} {x}'.strip().lower() for h in heads for x in ('', 'legends')} for n, _ in new): new = [*new, (top, '')]
                elif len(new) != len(ser): new = ser  # 'Canon' goes only where the franchise is known
                open_rows = {re.sub(r'^the', '', key(n, E)): n for (l, n), (z, q) in count.items() if l == l_ and z >= 5 and q * 5 <= z}
                if (w := world(rows, open_rows, E)) and w.lower() not in {n.lower() for n, _ in new}: new = [*new, (w, '')]
                for n, q in ser:
                    oth = [o for z, o in beside[l_].get((lead(it), n), ()) if z != k] if q else []
                    if (len(oth) >= 3 or len(oth) == 2 and all(count[(l_, x)][0] >= 5 for x in set.intersection(*oth))) and (c := set.intersection(*oth)): new = [*new, *((x, '') for x in sorted(c) if x.lower() not in {y.lower() for y, _ in new} and not printed(x, n, l_, lead(it), k))]
                have = {n.lower() for n, _ in ser}; add = [x for x in new if x[0].lower() not in have]
                if [x for x in new if x not in ser] or len(new) != len(ser):
                    obj = [{'name': n, 'sequence': q or None} for n, q in new]
                    if not add or A.series_free1323(k, [{'name': n, 'sequence': q or None} for n, q in add] + [{'name': n, 'sequence': q or None} for n, q in ser], [{'name': n, 'sequence': q or None} for n, q in ser]): up['series'] = obj; why.append('cover / other volumes')
            hc_au = list((E.kept_roles1351(hc.get('id')) or ((), ()))[0] or ()) if hc.get('id') else []
            if au and free('authors') and (p := person(au, ref[0], hc_au, rows, E)) and not any(E.removed889(k, x) for x in p): up['authors'] = [{'name': x} for x in p]; why.append(f'cover: {p[0]}')
            if free('title') and (t := title(str(m.get('title') or ''), ser, ref[1], str(hc.get('t') or ''), A, E, lambda n: fic and alone_row(l_, n), rows, str(m.get('subtitle') or ''))) and A.listing_value('title', t) not in A._UNDONE_VAL.get((k, 'title'), ()): up['title'] = t; why.append('the file\'s title')
            if not up: continue
            em = E.full(it['id'])['media']['metadata']
            if 'title' in up and em.get('title') != m.get('title') or 'authors' in up and [a.get('name') for a in em.get('authors') or []] != au or 'series' in up and [(x['name'], str(x.get('sequence') or '')) for x in em.get('series') or []] != ser and sorted((x['name'], str(x.get('sequence') or '')) for x in em.get('series') or []) != sorted(ser): continue  # the listing is older than the book
            if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), up, em, 'cover_proof3567'): done += 1; logging.info(f"   🖼️ '{em.get('title')}': " + '; '.join(f"{f} -> {v if isinstance(v, str) else ', '.join(x['name'] + (' #' + x['sequence'] if x.get('sequence') else '') for x in v)}" for f, v in up.items()) + f" ({', '.join(why)})")
        except Exception as e: logging.warning(f"   🖼️ '{k}': cover as witness failed ({type(e).__name__}: {e})")
    if done: st['cover_proofs'] = done
    return done
