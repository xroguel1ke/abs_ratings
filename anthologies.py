"""F1351 (user 2026-12-24): an anthology whose only author is one of its many contributors. The folder / file named the best known one: 'Tails of Wonder and Imagination' under
Stephen King (editor Ellen Datlow), 'From a Certain Point of View: The Empire Strikes Back' under Seth Dickinson alone (forty contributors), 'Dark Screams' under
Kelley Armstrong (five contributors). The authors become what Hardcover's record of this very book names: the editors alone (as Audible's editors on the audiobooks, F645 / F924), without an
editor the contributors, at most MAX_NAMES; the other volumes of the series decide the form (follow()). Only e-books without an audiobook here (else the twin step decides), only with proof: Hardcover's roles AND an anthology by the text or by the
number of contributors. Only an editor at Hardcover proves nothing: Christopher Tolkien edits his father's books. The records (roles, description) are asked in bulk, 100 per request,
one request per run, kept 20-34 days."""
import hashlib, html, logging, re

QUERY = "query($i:[Int!]){ books(where:{id:{_in:$i}}, limit:100){ id title subtitle description contributions{ contribution author{ name } } } }"
PER_RUN = 100          # books asked per run = one request
MAX_NAMES = 5          # without an editor: as many as the audiobooks of 'From a Certain Point of View' carry; more is a list nobody reads
MANY = 4               # so many OTHER contributors make a book an anthology by themselves
SOURCE = 'anthology1351'
HELPER = {'contributor', 'contributing author'}
WRITER = {'author', 'writer', 'co-author', 'contributor', 'contributing author'}
RE_EDITOR = re.compile(r'(?i)^(?:co-?\s?|general |volume |anthology )?(?:editor|edited by|herausgeber(?:in)?)$')
# the book itself is an anthology. 'collection' / 'short stories' alone is not enough (one author's collected stories)
RE_ANTHOLOGY = re.compile(r'(?i)\bantholog(?:y|ie)\b|\bcontributors\b|\bcontributions? (?:by|from)\b|\bshort[- ]story collections?\b|\b(?:\d+|dozens?|twenty|thirty|forty|fifty|[a-z]+teen|ten|twelve)\b(?: [\w-]+){0,2} (?:authors|writers|storytellers)\b')
# strong enough when Hardcover does not name our author at all: not 'one of the ten best writers', not 'in this short story collection'
RE_STRONG = re.compile(r'(?i)\bantholog(?:y|ie)\b|\bcontributors\b|\bcontributions? (?:by|from)\b')
# worth asking for: also the weaker words
RE_LOOKS = re.compile(r"(?i)antholog|\bstories\b|\btales\b|edited by|herausgegeben|erzählungen|geschichten|contributors|contributions? (?:by|from)|short[- ]stor|authors of|writers of")


def no_end3252(t): return t and re.sub(r'(?s)<!--copyright page at the end-->.*?(?=<!--dc:description-->|$)', '', t)  # F3252: these questions were measured on the first pages
def plain(s): return re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', html.unescape(str(s or '')))).strip()


def roles(contributions):
    """Hardcover's contributions -> [[name, role]] in its order; no role given = 'author'."""
    out = []
    for c in contributions or []:
        n = re.sub(r'\s+', ' ', str(((c or {}).get('author') or {}).get('name') or '')).strip() if isinstance(c, dict) else ''
        if n: out.append([n, str(c.get('contribution') or 'author').strip().lower()])
    return out


def looks_like(title, sub, genres, desc, kept):
    """Worth a question: words of an anthology, or the kept answer (hc_books871: [title, authors], its roles) has an editor, nobody, or three names and more."""
    if RE_LOOKS.search(' '.join([str(title or ''), str(sub or ''), *map(str, genres or []), plain(desc)])): return True
    if not kept: return False
    return not kept[0] or len(kept[0]) > 2 or any(RE_EDITOR.match(r) for _, r in kept[1] or [])


def collected(o, title, text):
    """One author's own collection: his name in the title, 'stories by Edgar Allan Poe', 'Poe's collected tales' - but not in a list ('stories by Stephen King, Joe Hill')."""
    s = re.escape(o.split()[-1]); full = r'\s+'.join(map(re.escape, o.split()))
    if re.search(rf'(?i)(?<!\w){s}(?!\w)', title): return True
    kind = r'(?:stories|tales|works?|writings|poems|poetry|essays|letters|speeches|articles|columns|novellas|collection|anthology|fiction)'
    return bool(re.search(rf"(?i)\b{kind}(?:\s+\w+)?\s+(?:by|of|from|von)\s+(?:the\s+)?(?:[\w-]+\s+){{0,3}}?(?:{full}|{s})(?!\w)(?!\s*(?:,|&|and\b|und\b))", text)
                or re.search(rf"(?i)(?<!\w){s}[’'](?:s)?\s+(?:[\w-]+\s+){{0,3}}{kind}\b", text))


def alone(o, text):
    """The text names him, but never in a list of names ('Stephen King, Joe Hill', 'Joe Hill and Stephen King'): the book is about or by him ('gathers the best of Lovecraft')."""
    s = re.escape(o.split()[-1]); name = r"[A-Z][\w.’'-]*(?<![’']s)(?:\s+[A-Z][\w.’'-]*(?<![’']s))+"; full = rf"(?:[A-Z][\w.-]*\s+){{0,3}}{s}(?![\w’'])"
    return bool(re.search(rf'(?<!\w){s}(?!\w)', text)) and not re.search(rf'(?<!\w){full}\s*(?:,|&|and\b|und\b)\s*(?:(?:and|und|&)\s+)?{name}|{name}\s*(?:,|&|,?\s+and\b|\s+und\b)\s*(?:(?:and|und|&)\s+)?{full}', text)


def edits(o, text):
    """The text calls him an editor, whom Hardcover does not name as one ('he and co-editor ...', 'edited by Jim Butcher and Kerrie Hughes')."""
    s = re.escape(o.split()[-1]); w = r"(?:(?!stories\b|tales\b|by\b|with\b|from\b|featuring\b|includ\w+)[\w.'’-]+[\s,&]+)"
    return bool(re.search(rf"(?i)\b(?:edited|compiled|curated|selected|assembled|herausgegeben)\s+(?:by|von)\s+{w}{{0,6}}?{s}(?!\w)|\b(?:co-)?editors?,?\s+{w}{{0,4}}?{s}(?!\w)|(?<!\w){s},?\s+(?:[\w-]+\s+){{0,3}}(?:(?:co-)?editors?|(?:co-)?edits|edited|compiled|curated)\b(?!\s+by)", text))


def named_editors(names, text):
    """Those the text names in full behind 'edited by', whom Hardcover lists as plain authors ('edited by John Joseph Adams')."""
    return [n for n in names if re.search(rf"(?i)\b(?:edited|herausgegeben)\s+(?:by|von)\s+(?:(?!\b(?:with|featuring|includ\w+|stories|tales|by)\b)[\w.'’-]+[\s,&]+){{0,6}}?{re.escape(n)}(?!\w)", text)]


def follow(new, o, eds, others, sisters, same):
    """The other volumes of the same numbered series show one form already: all of them several contributors ('From a Certain Point of View' 1 and 3: five each, no editor) -> this one, too,
    at most as many as they show, our author in front as without an editor; an editor whom they all name stays first ('Unfettered': Shawn Speakman and his authors). A volume with a single
    author shows no form (it may have the same fault). sisters = [[names]]."""
    many = [s for s in sisters if len(s) > 2]
    if not many or len(many) < len(sisters): return new
    lead = [e for e in eds if all(any(same(e, x) for x in s) for s in many)]; out = [*lead, o, *others][:min(map(len, many))]
    return out if len(out) > 2 else None


def decide(ours, title, sub, genres, desc, rec, same, main=False, page=None, sisters=()):
    """-> the new authors or None. ours: the book's authors; rec: {'t', 's', 'd', 'c': [[name, role]]} = Hardcover's record of the book; same(a, b): the same person; main: our author
    leads other volumes of the same series (its world is his: 'The Dresden Files'); page(editors): the book's own first pages say 'edited by' him and call it an anthology - asked only
    when Hardcover names nobody but editors and no text says what the book is ('Tails of Wonder and Imagination' has no description); sisters: see follow()."""
    if len(ours) != 1 or not rec or main: return None
    o, cred = ours[0], rec.get('c') or []; hit = lambda n, L: any(same(n, x) for x in L)
    uniq = lambda L: [n for i, n in enumerate(L) if not hit(n, L[:i])]
    eds = uniq([n for n, r in cred if RE_EDITOR.match(r)]); wr = uniq([n for n, r in cred if r in WRITER]); mine = {r for n, r in cred if same(n, o)}
    if hit(o, eds) or mine - WRITER - {'narrator', 'reader'}: return None  # he edits it; an introduction, a translator: another question
    others = [n for n in wr if not same(n, o) and not hit(n, eds)]; text = plain(f"{desc or ''} . {rec.get('d') or ''}")
    if any(re.search(r'(?i)edit|herausgeb', r) and not RE_EDITOR.match(r) and not same(n, o) for n, r in cred) and not eds: return None  # 'editor/translator': an editor there is, but of what?
    lead = [n for n in others if any(same(n, x) and r in WRITER - HELPER for x, r in cred)]
    if mine & (WRITER - HELPER) and len(lead) < MANY: return None  # its author ('Unfinished Tales': J.R.R. Tolkien, editor Christopher; one author, his artists and the editor), or a book of two or three
    if not mine & (WRITER - HELPER) and lead and len(others) < MANY: return None  # he only helped with the book of somebody else, whom the editor must not replace
    if not eds and (told := named_editors(others, text)): eds, others = told, [n for n in others if n not in told]  # by the text, Hardcover calls him an author
    if collected(o, f'{title} {sub or ""} {rec.get("t") or ""} {rec.get("s") or ""}', text): return None
    said = bool(RE_ANTHOLOGY.search(' . '.join([str(title or ''), str(sub or ''), str(rec.get('t') or ''), str(rec.get('s') or ''), *map(str, genres or []), text])))
    named = [n for n in others if re.search(rf'(?i)(?<!\w){re.escape(n.split()[-1])}(?!\w)', text)]
    if edits(o, text) or eds and any(e.split()[-1].lower() == o.split()[-1].lower() for e in eds): return None  # the son who edits his father
    if not others and (alone(o, text) or not mine and said and not RE_STRONG.search(f'{title} . {sub or ""} . {rec.get("t") or ""} . {rec.get("s") or ""} . {text}')): return None  # nobody but the editor beside him: 'the best of Lovecraft', edited by S. T. Joshi
    if not (said or eds and mine and len(others) >= MANY or eds and not wr and len(eds) <= 3 and page and page(eds)): return None
    if not eds and (not mine or len(named) < 2): return None  # he is not named at all: the editor Hardcover forgot ('Unfettered III' without Shawn Speakman); too few of the others in the text: 'Gleanings' by Neal Shusterman
    if eds: return follow(eds, o, eds, others, sisters, same) if len(eds) <= 3 else None  # more: the staff of a publisher
    return follow([o, *others[:MAX_NAMES - 1]], o, (), others, sisters, same) if len(others) >= MANY else None  # he stays in front, the others in Hardcover's order


def pages(A, E, it, k, eds):
    """The e-book's first pages: 'edited by' one of these editors, and an anthology by their own words. Read once in 20-34 days, a book of the stock only at night (the owner's disks)."""
    key = f"ant1351p:{k}:{it.get('size')}:{'|'.join(eds)}"; d = E.answer_get855(key)
    if d is None:
        if str(it['media'].get('ebookFormat') or 'epub').lower() != 'epub' or not (E.fresh1190(it) or E.night1190()): return False
        t = no_end3252(E.epub_text889(it['id'])); d = {'v': '' if t is None else 'no'}; t = plain(t)
        if RE_ANTHOLOGY.search(t) and not collected(E.author_list732(it['media']['metadata'].get('authorName'))[0], '', t) and any(re.search(rf"(?i)\b(?:edited|herausgegeben)\s+(?:by|von)\s+(?:[\w.'’-]+[\s,&]+){{0,4}}?{re.escape(e.split()[-1])}(?!\w)", t) for e in eds): d = {'v': 'yes'}
        E.answer_put855(key, d)
    return d.get('v') == 'yes'


RE_INLINE1652 = re.compile(r'(?i)</?(?:\w+:)?(?:span|b|i|em|strong|font|small|big|a|sup|sub|u)\b[^>]*>')  # small capitals: '<span>E</span>llen'
RE_HOLDER1652 = re.compile(r"(?i:©|\(c\)|copyright)[\s©,]*(?:\([cC]\)\s*)?(?:(?:19|20)\d\d(?:\s*(?:,|and|&)\s*)?)+\s*,?\s*(?:by\s+)?((?:[^\W\d_a-z](?:\. ?|[\w'’-]* )){1,3}[^\W\d_a-z][\w'’-]+)")
RE_MAKER1652 = re.compile(r"(?i)\b(?:cover|jacket|illustrat\w*|art(?:work)?|design\w*|maps?|photo\w*|introduction|foreword|afterword|preface|translat\w*|edition|compilation|selection|editorial)\b[^.\n\"”]{0,40}$")  # © of the book's makers, no story
RE_HOUSE1652 = re.compile(r"(?i)\b(?:books?|press|publish\w*|inc|llc|ltd|group|house|estate|trust|company|productions?|media|entertainment)\b")
RE_NAME1652 = re.compile(r"(?:[^\W\d_a-z][\w.'’-]*\s+){1,3}[^\W\d_a-z][\w'’-]+")
STORIES1652 = 6  # so many other writers with a story of their own


def titled1652(title, ours, raw, same):
    """F1652 ('Tails of Wonder and Imagination', Stephen King; Hardcover knows the book and names nobody, Ellen Datlow is the editor): the book itself as the only witness, so everything has to be there:
    - its title page is the title and right below it 'edited by <names>', our author neither above nor below them ('J.R.R. Tolkien / The Silmarillion / edited by Christopher Tolkien');
    - its copyright page gives every story to its own writer: ours is one of them, and STORIES1652 others beside him; the editors, the publisher and who made cover, maps or foreword do not count. One author's collected stories belong to him or his heirs.
    raw = the first pages with their tags. -> the editors or []"""
    t = html.unescape(re.sub(r'<[^>]+>', '\n', RE_INLINE1652.sub('', re.sub(r'\s+', ' ', str(raw or ''))))); t = re.sub(r'\s*\n\s*', '\n', t); w = re.findall(r'\w+', str(title or ''))  # one line end between two lines: nested <div>s pushed our author out of the 300 characters
    if len(w) < 2: return []  # 'Legends' is a line of anything
    m = re.search(r'(?i)(?:^|\n)\W*' + r'\W+'.join(map(re.escape, w)) + r"\W*\n(?:\s*an anthology\W*\n)?\s*(?:an anthology\s+)?edited\s+by:?\s+([^\n]+(?:(?:(?<=,)|(?<=\band)|(?<=&))\n[^\n]+|\n(?:and|&)\s+[^\n]+)*)", t[:6000]) \
        or re.search(r'(?i)(?:^|\n)\W*' + r'\W+'.join(map(re.escape, w)) + r"[\s:,–—-]+edited\s+by:?\s+([^\n]+)", t[:6000])
    if not m: return []
    eds = [re.sub(r'\s+', ' ', x).strip(' .,;') for x in re.split(r'(?i)\s*(?:,\s*(?:and\b|&)?|\band\b|&)\s*', m[1].strip()) if x.strip()]; last = lambda n: n.split()[-1].lower()
    # one more name on the next line without an 'and': an editor or something else? ('edited by / George R. R. Martin / Gardner Dozois')
    if (n_ := re.match(r'\n([^\n]+)', t[m.end():])) and RE_NAME1652.fullmatch(n_[1].strip(' .,;')) and not RE_HOUSE1652.search(n_[1]): return []
    # a name in capitals ('Ellen DATLOW', too) is written as the book writes it elsewhere, never guessed ('McGuire')
    loud = lambda n: n.isupper() or bool(re.search(r'(?<!\w)[^\W\d_a-z]{4,}(?!\w)', n)); eds = [e if not loud(e) else next((x for x in re.findall(r'(?i)(?<!\w)' + r' '.join(map(re.escape, e.split())) + r'(?!\w)', t) if not loud(x)), '') for e in eds]
    if not all(eds) or not 0 < len(eds) <= 3 or not all(RE_NAME1652.fullmatch(e) for e in eds) or any(last(e) == last(ours) for e in eds): return []
    near = t[max(0, m.start() - 300):m.start()] + '\n' + '\n'.join(t[m.end():m.end() + 200].split('©')[0].splitlines())
    if re.search(rf'(?i)(?<!\w){re.escape(ours.split()[-1])}(?!\w)', near + ' ' + m[0]): return []
    holders = []
    for h in RE_HOLDER1652.finditer(t):
        if not RE_MAKER1652.search(t[max(0, h.start() - 60):h.start()]) and not RE_HOUSE1652.search(h[1]) and not any(same(h[1], x) for x in holders): holders.append(h[1])
    return eds if any(same(x, ours) for x in holders) and sum(not same(x, ours) and not any(same(x, e) for e in eds) for x in holders) >= STORIES1652 else []


def editors1652(A, E, it, k, ours, title):
    """The editors its own pages name, for a book of which Hardcover names nobody. Read like pages(): one file, at night or fresh, the answer kept."""
    key = f"ant1652:{k}:{it.get('size')}:{hashlib.sha1(f'{title}|{ours}'.encode()).hexdigest()[:8]}"; d = E.answer_get855(key)
    if d is None:
        if str(it['media'].get('ebookFormat') or 'epub').lower() != 'epub' or not (E.fresh1190(it) or E.night1190()): return []
        t = no_end3252(E.epub_text889(it['id']))
        if t is None: return []  # ABS gave no file: no answer, asked again
        d = {'v': 'yes', 'e': e} if (e := titled1652(title, ours, t.partition(E.DESC889)[0], E.same_person889)) else {'v': 'no'}; E.answer_put855(key, d)
    return d.get('e') or []


def ask(A, E, ids):
    """{Hardcover id: record} from the kept answers; what is missing is asked, PER_RUN books at most."""
    key = lambda i: 'ant1351:' + hashlib.sha1(QUERY.encode()).hexdigest()[:8] + f':{i}'; out, open_ = {}, []
    for i in dict.fromkeys(ids):
        d = E.answer_get855(key(i))
        if d is None: open_.append(i)
        elif d.get('b'): out[i] = d['b']
    if open_ and A.HARDCOVER_ENABLED and not A.HC_STATE.get('disabled'):
        part = open_[:PER_RUN]; d = E._hc_live855(QUERY, {'i': part})
        if isinstance(d, dict) and isinstance(d.get('books'), list):
            got = {b['id']: {'t': b.get('title') or '', 's': b.get('subtitle') or '', 'd': plain(b.get('description'))[:6000], 'c': roles(b.get('contributions'))} for b in d['books'] if isinstance(b, dict) and b.get('id')}
            for i in part:
                E.answer_put855(key(i), {'b': got.get(i) or {}}, spread=f'ant1351:{i % 24}')
                if i in got: out[i] = got[i]
            open_ = open_[PER_RUN:]
    return out, len(open_)


def candidates(A, E, ebooks):
    """[(library, item, Hardcover id)]: one author, a matched Hardcover book, no audiobook of the same book, not locked, not yours - and it looks like an anthology."""
    Q = __import__('abs_series'); rows = []
    for l_, it in ebooks:
        m = (it.get('media') or {}).get('metadata') or {}; k = f"{l_}_{it['id']}"; h = str((A.HC_CACHE.get(k) or {}).get('id') or '')
        if not h.isdigit() or it.get('isMissing') or len(E.author_list732(m.get('authorName'))) != 1: continue
        if 'authors' in (A.MANUAL_FIELDS.get(k) or {}) or (A.OVERRIDES.get(k) or {}).get('ignore') or {'lock_all', 'lock_authors', 'lock_metadata'} & Q.expand_locks({x.strip() for x in it['media'].get('tags') or [] if isinstance(x, str)}): continue
        if not looks_like(m.get('title'), m.get('subtitle'), [*(m.get('genres') or []), *(g[0] for g in (A.HC_CACHE.get(k) or {}).get('gva') or [] if g)], A.strip_rating_block(m.get('description') or ''), E.kept_roles1351(int(h))): continue
        if E._same_twin(m, E._CTX759.get('audio') or {}, E._AUDIO_BY750, E._CTX759.get('links') or {}, it.get('path'))[0] or E.hc_twin834(k, m): continue
        rows.append((l_, it, int(h)))
    return rows


def run(A, E, ebooks, dry, st, audio=()):
    """F1351 on the stock, from the listing; only a book that is written is read in full. audio: only looked at (the other volumes of a series may be here as audiobooks alone)."""
    rows = candidates(A, E, ebooks)
    if not rows: return []
    A.journal_last('', 'authors'); recs, left = ask(A, E, [h for *_, h in rows]); lead, vols, done = {}, {}, []
    ser = lambda l_, m: {E.series_key732(n) for n, _ in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_)) if n}
    nums = lambda l_, m: {E.series_key732(n): str(q) for n, q in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_)) if n and q}
    for l_, it in [*ebooks, *audio]:  # who leads how many books of a series; the authors of every numbered volume (both editions of one book count once)
        m = (it.get('media') or {}).get('metadata') or {}; au = E.author_list732(m.get('authorName'))
        for s in ser(l_, m) if m.get('seriesName') and au and not it.get('isMissing') else (): lead.setdefault((s, E.person_key871(au[0])), set()).add(E.fold(m.get('title')))
        for s, q in nums(l_, m).items() if m.get('seriesName') and au and not it.get('isMissing') else (): vols.setdefault(s, []).append((q, au))
    for l_, it, h in rows:
        m = it['media']['metadata']; k = f"{l_}_{it['id']}"; rec = recs.get(h); ours = E.author_list732(m.get('authorName')); t = str(m.get('title') or '')
        if not rec: continue
        try:
            own = nums(l_, m); sis = [au for s, q in own.items() for q2, au in vols.get(s, ()) if q2 != q]
            new = decide(ours, t, m.get('subtitle'), m.get('genres'), A.strip_rating_block(m.get('description') or ''), rec, E.same_person889,
                         main := any(len(lead.get((s, E.person_key871(ours[0])), set()) - {E.fold(t)}) >= 2 for s in ser(l_, m)), lambda eds: pages(A, E, it, k, eds), sis)
            if not new and rec.get('t') and not rec.get('c') and not main and len(ours) == 1 and not collected(ours[0], f"{t} {m.get('subtitle') or ''}", plain(A.strip_rating_block(m.get('description') or ''))): new = editors1652(A, E, it, k, ours[0], t)  # F1652
            if not new or not all(E.RE_PERSON871.fullmatch(n) for n in new) or any(E.removed889(k, n) for n in new): continue
            if re.findall(r'\d+', t) and re.findall(r'\d+', rec['t']) and set(re.findall(r'\d+', t)) != set(re.findall(r'\d+', rec['t'])): continue  # another year's volume ('... Best SF 12' / '13')
            if E.core_title(rec['t']) != E.core_title(t) and A.title_similarity(t, rec['t']) < 0.8 and not re.fullmatch(re.escape(E.fold(t)) + r' (?:volume|vol|book|part|band|teil) \w+', E.fold(rec['t'])): continue  # another book is matched
            if E.RE_YOURS990.match(str((A.journal_last(k, 'authors') or {}).get('source') or '')): continue
            f_ = E.full(it['id']); em = f_['media']['metadata']; tags = __import__('abs_series').expand_locks({x.strip() for x in f_['media'].get('tags') or [] if isinstance(x, str)})
            if {'lock_all', 'lock_authors', 'lock_metadata'} & tags or [a.get('name') for a in em.get('authors') or []] != ours: continue
            if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'authors': [{'name': n} for n in new]}, em, SOURCE):
                st['anthology'] = st.get('anthology', 0) + 1; done.append((k, ours, new)); m['authorName'] = ', '.join(new)
                logging.info(f"   📚 '{em.get('title')}': author {ours[0]} -> {', '.join(new)} (an anthology, he is one of its contributors; Hardcover names {'them' if ours[0] in new else 'its editor'})")
        except Exception as e: logging.warning(f"   📚 '{t}': anthology check failed ({type(e).__name__}: {e})")
    if left: logging.info(f"   📚 Anthologies: {left} books still to be asked at Hardcover ({PER_RUN} per run)")
    return done
