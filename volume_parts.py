"""F3430 (owner 2026-12-30): one volume sold in several parts ('Shōgun, Part One' / 'Part Two', both 'The Asian Saga' #1): each part is <volume>.<part>, so they stand in order and before the next volume, as the dramas have it since F2810.
Pure functions; series_proofs.run() writes, keeps and guards what plan3430() says, for the audiobook and the e-book alike. The title alone proves nothing: 'The Sixth Realm, Part 1 / Part 2' are the volumes 6 and 7 of their series."""
import collections, re

_WORD = {w: i for i, w in enumerate('one two three four five six seven eight nine ten eleven twelve'.split(), 1)} | {w: i for i, w in enumerate('eins zwei drei vier fünf sechs sieben acht neun zehn elf zwölf'.split(), 1)} | {w: i for i, w in enumerate('i ii iii iv v vi vii viii ix x xi xii'.split(), 1)}
_N = r'(?:\d{1,2}|' + '|'.join(sorted(_WORD, key=len, reverse=True)) + ')'
RE_PART3430 = re.compile(rf'(?i)^(?P<b>.*\w[!?.\'"’”)]*?)\s*[,:;–—-]?\s*[(\[]?(?<!\w)(?:part|teil)\s+(?P<k>{_N})(?:\s+(?:of|von)\s+(?P<o>{_N}))?\s*[)\]]?$')
RE_WHOLE = re.compile(r'\d+')


def part_of(title):
    """'Shōgun, Part One' -> ('Shōgun', 1, None); 'X (Part 2 of 3)' -> ('X', 2, 3); no part: None. The part has to end the title: 'Ascendance of a Bookworm: Part 1, Volume 3' is volume 3 of something, no part."""
    m = RE_PART3430.match(re.sub(r'\s+', ' ', str(title or '')).strip()); n = lambda x: None if x is None else int(x) if x.isdigit() else _WORD[x.lower()]
    if not m or not (k := n(m['k'])): return None
    o = n(m['o']); return None if o is not None and o < k else (m['b'].strip(), k, o)


def reading(q, k):
    """The volume a number means on part k: '1' and '1.1' (or '1.01') on part 1 -> '1'; another number with a point -> None."""
    m = re.fullmatch(r'(\d+)(?:\.0*(\d+))?', str(q or '')); return m[1] if m and (m[2] is None or int(m[2]) == k) else None


def number(no, k, of, got):
    """F2810 / F2811: '1.2'; from ten parts on two digits for all ('1.02', '1.10'); one digit more when a part would take the number of a volume of its own (the novella 1.5 beside a fifth part). got: the numbers with a point that are taken, as float"""
    n = len(str(of))
    while n < 5 and any(float(f'{no}.{i:0{n}d}') in got for i in range(1, of + 1)): n += 1
    return f'{no}.{k:0{n}d}'


def volume_held(title, num):
    """For the report of the missing volumes: 'Shōgun, Part One' #1.1 holds a piece of volume 1, so volume 1 is not missing. -> 1.0 or None"""
    p = part_of(title); v = reading(num, p[1]) if p else None; return float(v) if v and '.' in str(num) else None


def keep(title, old, up):
    """Whatever step it is (the folder '01 - ', Audible's empty number, the twin): the plain number of the volume, or none, does not replace the number of the part on a title that says 'Part n'. old, up: {name: number}, of the book and of the write -> {name: the number that stays}"""
    p = part_of(title); low = {str(n).lower(): q for n, q in old.items()}
    return {n: q0 for n, q in up.items() if p and '.' in (q0 := str(low.get(str(n).lower()) or '')) and (v := reading(q0, p[1])) and str(q or '') in ('', v)}


def whole_numbers(nums):
    """{part: the whole numbers a source gives it} when they are not all one: the publisher counts the parts as volumes; else {}."""
    w = {k: z for k, qs in nums.items() if (z := {q for q in qs if RE_WHOLE.fullmatch(q)})}; return w if len(set().union(*w.values())) > 1 else {}


def plan3430(rows, members, same, key, labels=lambda r: (), own=None):
    """rows: series_proofs.rows_of(), the numbers without what this rule wrote before; 'cur': the series as listed now; 'asked': Audible was asked for this title. members: Audible's kept lists [(the names of the series, () = not known, [(title, number, author key, language)])];
    same(a, b): one series; key(text); labels(r): what the title and subtitle of Audible's product say [(series, number)]. own: a dict that gets {k: {key(series): number}} of the parts with volume numbers of their own.
    A set = the parts of one title by one author in one language. Two parts have to be known (here or in one of Audible's lists), and one of these has to show that they SHARE a number:
      - two of them stand with the same volume number. A number that only the folder gave counts once Audible was asked for that part or has a list of the series: 'The Sixth Realm, Part 1' and 'Part 2' both came as #6;
      - a source writes the number with the part ('The Asian Saga, Book 1.1');
      - counted on as volumes of their own every part that stands here would push another one to a place that another book has ('Tai-Pan' is #2, so 'Part Two' beside 'Part One' #1 is not), or below 1.
    A source gives the parts different whole numbers: the publisher counts them. A part that stands as <volume>.<part> then gets its own number back ('back'), all others stay. Audible decides; Hardcover speaks for the parts Audible has no number for, and not at all when Audible writes one with the part.
    Not proven: nothing changes ('Part 1' #6 as the last volume, Audible has 'Part 2' without a number: 6 and 7 or 6.1 and 6.2).
    -> {k: {'ser', 'why', 'with': [the books of the set], 'back'}}"""
    out, sets, near = {}, collections.defaultdict(list), collections.defaultdict(list)
    for r in rows:
        if (p := part_of(r['t'])) and r['w'][1] and key(p[0]): sets[(key(p[0]), r['w'][1], r['w'][2])].append((p[1], p[2], r))
    if not sets: return out
    for names, ms in members:
        hit = collections.defaultdict(dict)
        for i, (t, q, au, lang) in enumerate(ms):
            if (p := part_of(t)) and (s := (key(p[0]), au, lang)) in sets: hit[s][i] = p
        for s, h in hit.items(): near[s].append((names, ms, h))
    def other(t, base): return bool(x := key(t)) and x != base and not x.startswith(base + ' ')  # a book of another name, not one more edition of this set
    def add(d, k, qs): d.setdefault(k, set()).update(q for q in qs if q)
    for s, v in sets.items():
        base, _, lang = s; mine = {r['k'] for *_, r in v}; known = {k for k, *_ in v} | {p[1] for *_, h in near[s] for p in h.values()}; of = max([*known, *(o for _, o, _ in v if o)])
        for name in dict.fromkeys(n for *_, r in v for n, _ in r['ser']):
            nk = key(name); ours = [(k, q, r) for k, _, r in v for n, q in r['ser'] if key(n) == nk]; aud, hc, foreign = {}, {}, False
            for names, ms, h in near[s]:
                d = {}; [add(d, p[1], [ms[i][1]]) for i, p in h.items()]
                if names and not any(same(n, name) for n in names): foreign |= bool(whole_numbers(d))  # they are counted in another series: no reason to write anything here
                else: [add(aud, k, qs) for k, qs in d.items()]
            for k, _, r in ours: add(aud, k, [q for n, q in [*(r['a'] or {}).get('ser', ()), *labels(r)] if same(n, name)]); add(hc, k, [q for n, q in r['hc'] if same(n, name)])
            src = aud if any('.' in q for qs in aud.values() for q in qs) else {k: aud.get(k) or hc.get(k) or set() for k in {*aud, *hc}}
            if c := whole_numbers(src):
                for k, _, r in ours:
                    q = next((q for n, q in r.get('cur', r['ser']) if key(n) == nk), ''); no = next(iter(c[k])) if len(c.get(k, ())) == 1 else ''
                    if no and own is not None: own.setdefault(r['k'], {})[nk] = no
                    if no and '.' in q and reading(q, k) in set().union(*c.values()): o = out.setdefault(r['k'], {'ser': list(r['ser']), 'why': [], 'with': sorted(mine)}); o['back'] = True; o['ser'] = [(n, no if key(n) == nk else p) for n, p in o['ser']]; o['why'].append(f"part {k} is volume {no} of '{name}' by itself: the source counts the parts as volumes")
                continue
            vols = {reading(q, k) for k, q, _ in ours if q}
            if foreign or len(vols) != 1 or None in vols: continue
            no = next(iter(vols)); there = {(q, r['w'], r['t']) for r in rows if r['k'] not in mine and r['w'][2] == lang for n, q in r['ser'] if key(n) == nk and q}
            if any(reading(q, k) != no for k, qs in src.items() for q in qs): continue
            lists = [ms for names, ms in members if any(same(n, name) for n in names) or any(names is x and ms is y for x, y, _ in near[s]) and any(m[1] == q and m[3] == lang and key(m[0]) == key(t) for m in ms for q, _, t in there)]  # the lists of this series: by name, or another volume stands in it as it stands here
            held = {q for q, _, t in there if other(t, base)} | {m[1] for ms in lists for m in ms if m[1] and m[3] == lang and other(m[0], base)}
            said = {k for k, qs in src.items() if qs}; at = said | {k for k, q, _ in ours if q}
            asked = said | {p[1] for *_, h in near[s] for p in h.values()} | {k for k, _, r in ours if r.get('asked')} | (at if any(any(m[3] == lang for m in ms) for ms in lists) else set())
            place = len(known) > 1 and all(any(j != k and (int(no) + j - k < 1 or str(int(no) + j - k) in held) for j in known) for k in at)
            point = any('.' in q for qs in src.values() for q in qs) or any('.' in q and k in asked for k, q, _ in ours)
            if not (place or point and (len(known) > 1 or of > 1) or len(at & asked) > 1): continue
            got = {float(q) for q in [*(q for q, *_ in there), *(m[1] for ms in lists for m in ms if m[3] == lang and not (part_of(m[0]) and not other(m[0], base)))] if re.fullmatch(r'\d+\.\d+', q or '')}
            why = 'the next volume number belongs to another book' if place else 'the number with the part is a source\'s own' if point else 'the parts stand with one volume number'
            for k, q, r in ours:
                new = re.sub(r'(\.\d*?[1-9])0+$', r'\1', number(no, k, max(of, 1), got))  # the tenth of ten and more parts: '1.1' behind '1.09', as every comparison here writes '1.10'
                if new != q: o = out.setdefault(r['k'], {'ser': list(r['ser']), 'why': [], 'with': sorted(mine)}); o['ser'] = [(n, new if key(n) == nk else p) for n, p in o['ser']]; o['why'].append(f"part {k} of volume {no} of '{name}': {why}")
    return out


def not_the_twin(a, b):
    """Two titles that are no editions of one book: 'Shōgun' and 'Shōgun, Part One', or two different parts of it."""
    from ebook_meta import fold
    p, q = part_of(a), part_of(b); x, y = fold(p[0] if p else a), fold(q[0] if q else b); return bool(p or q) and bool(x) and x == y and (p or q)[1] != ((q or p)[1] if p and q else None)


def parts_missing(books, members, norm, language=None):
    """For the report: a part of a volume that is here in parts ('Shōgun, Part One'; Audible has 'Part Two' without a number, or with the volume's). books / members: as missing_series.compare. Not when the whole book is here. -> [(number, member)]"""
    here = {}; whole = {norm(b.get('title')) for b in books if b.get('title') and not part_of(b['title'])}; ids = {b['asin'] for b in books if b.get('asin')}; out = {}
    for b in books:
        if (p := part_of(b.get('title'))) and (v := reading(b.get('num'), p[1])): here.setdefault(norm(p[0]), []).append((p[1], v, str(b['num'])))
    for m in members or ():
        p = part_of(m.get('title')); h = here.get(norm(p[0])) if p else None; q = str(m.get('num') or '')
        if not h or norm(p[0]) in whole or p[1] in {k for k, *_ in h} or m.get('asin') in ids or len({v for _, v, _ in h}) != 1 or language and m.get('language') and str(m['language']).lower() != str(language).lower(): continue
        no = h[0][1]
        if q and reading(q, p[1]) != no: continue  # a volume of its own: compare() names it
        w = max([len(n.partition('.')[2]) for *_, n in h if '.' in n] or [1]); out.setdefault((norm(p[0]), p[1]), []).append((f'{no}.{p[1]:0{w}d}', m))
    return [min(x, key=lambda y: str(y[1].get('release') or '9999')) for x in out.values()]
