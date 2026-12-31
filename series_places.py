"""F2410 - F2414, F3500 (user 2026-12-26, after reading all 9,390 series entries): the place of a book in its series. Pure functions over the rows of series_proofs.rows_of(); series_proofs.run() writes, keeps ('was' -> 'now') and guards what they say, for the
audiobook and the e-book of a work alike, in a full run and in the first run of a new book.
F2410 a sub-series beside its main series ('Legend of Drizzt' #17 + "Hunter's Blades" #1, as Discworld has it): both sources name it. F2411 the publisher counts on, the number here is an old one ('Bookshops & Bonedust' #0 is Book 2). F2412 'X, Volume 2' in the
title and a source that knows the series X. F2413 the volume number of an omnibus is no place of a novel: it proves nothing against it and blocks nothing. F2414 a wider series that only some volumes of a series carry: a line in the log, nothing is written."""
import collections, re
from franchise_place import label2381, number

_W = lambda x: re.findall(r"[^\W_]+", re.sub(r"['’`]", '', str(x or '')).lower())
_CORE = {'the', 'trilogy', 'series', 'saga', 'novels', 'books', 'cycle', 'duology', 'quartet'}
_VOLT = re.compile(r'(?i)^(\S.{2,60}?)\s*[,:]?\s+(?:volume|vol\.?|band)\s*0*(\d{1,2})$')
_OMNI = re.compile(r'(?i)\bomnibus\b|\b(?:second|third|fourth|fifth) volume of (?:the|his|her) (?:author.s )?(?:definitive|collected|complete)')
RE_INT = re.compile(r'[1-9]\d*')
OWN_SERIES2410 = True  # True (owner, 2026-12-26): a sub-series also goes behind a series you set by hand (29 Drizzt audiobooks, 2026-11-30); that series and its number stay. False: such a book, its other edition and the whole sub-series it belongs to stay as they are
DAY2410, LATER2410 = 40, 8  # books of the stock in 24 hours, all rules of series_proofs1610 together (the brake stops at 40); the last 8 are kept for the pairs a new book moves (F2411)


def core(n): return ' '.join(w for w in _W(n) if w not in _CORE)


def alike(a, b):
    """'Neverwinter Saga' = 'Neverwinter', "Hunter's Blade Trilogy" = "Hunter's Blades"."""
    f = lambda n: [w.rstrip('s') for w in core(n).split()]
    return bool(f(a)) and f(a) == f(b)


def words(n): return {w for w in core(n).split() if len(w) > 2 and w not in ('and', 'universe', 'book', 'der', 'die', 'das', 'world', 'age', 'last', 'first', 'chronicles', 'tales', 'war', 'king', 'original')}


def labelled2577(name, x):
    """F2577: 'Over the Garden Wall (Collection)' is the series 'Over the Garden Wall' with Hardcover's label behind it."""
    return bool(m := re.fullmatch(r'(.+?)\s*\([^()]+\)\s*', str(name or ''))) and _W(m[1]) == _W(x)


def caps(n): return n == n.lower()  # Hardcover's record says 'the dark elf trilogy', its list 'The Dark Elf Trilogy'


def best(names): return min(names, key=lambda n: (caps(n), n))


def span(q):
    """'1-3, 8' -> {'1', '2', '3', '8'}; one number -> an empty set."""
    out, many = set(), False
    for x in re.split(r'\s*,\s*', str(q or '').strip()):
        if m := re.fullmatch(r'(\d+)\s*[-–]\s*(\d+)', x):
            if not 0 < int(m[2]) - int(m[1]) < 30: return set()
            out |= {str(i) for i in range(int(m[1]), int(m[2]) + 1)}; many = True
        elif re.fullmatch(r'\d+', x): out.add(str(int(x)))
        elif x: return set()
    return out if many or len(out) > 1 else set()


def labels(r):
    """What Audible's title and subtitle of this product say about its place -> [(series, number)]: 'Sea of Swords: Legend of Drizzt: Paths of Darkness, Book 3' -> ('Legend of Drizzt: Paths of Darkness', '3')"""
    out = []
    for t in str((r['a'] or {}).get('said') or '').split(' / '):
        if l := label2381(re.sub(r'\bBook (I{1,3})$', lambda m: f'Book {len(m[1])}', t.strip().partition(': ')[2] if fits(t, r['t']) else t.strip())): out.append((l[0], number(l[1])))
    return out


def label_of(sub, added, main=''):
    """main: the book's number in the main series ('Light of Terra, Book 4' beside 'Light of Terra' #1 and The Duchy of Terra #4). The subtitle is only the label of the sub-series that stands in the series field now ('Forgotten Realms: The Sellswords, Book 1' beside 'The Sellswords' #1). added: (name, number)"""
    l = part2643(re.sub(r'\bBook (I{1,3})$', lambda m: f'Book {len(m[1])}', str(sub or '').strip())); return bool(l) and number(l[1]) in (added[1], main or added[1]) and (alike(last(l[0])[1], added[0]) or alike(l[0], added[0]))


def fits(t, own):
    """The part of a raw title before the first colon is the book's own title."""
    return ': ' in t and _W(own) in (_W(t.partition(': ')[0]), _W(t))  # a new book still carries Audible's whole title: 'Brigands & Breadknives: Legends & Lattes Book 3'


def pieces(text, key):
    """'Volume 1: Elric of Melnibone, The Fortress of the Pearl, and The Weird of the White Wolf' -> the titles listed in it"""
    return {key(x) for sep in (r',\s*(?:and\s+)?|:\s+|\s/\s', r',\s*|\s+and\s+|:\s+|\s/\s') for x in re.split(sep, str(text or '')) if key(x)}


def last(n):
    """The sub-series in 'Legend of Drizzt: Paths of Darkness', 'Forgotten Realms - Sellswords' -> (head, name)"""
    m = re.match(r'^(.{3,50}?)\s*(?::|\s[-–—])\s+(\S.*)$', str(n or '')); return (m[1], m[2]) if m else ('', str(n or ''))


def units2410(more, rows):
    """What is written on one day or not at all: both editions of a work, the books that swap numbers -> [[k]], volume by volume of the main series"""
    one = collections.defaultdict(set); out = []
    for k in more: one[rows[k]['w']].add(k)
    for k, x in more.items():
        u = {j for i in (k, *x.get('with', ())) if i in rows for j in one[rows[i]['w']]}; near = [y for y in out if y & u]; out = [y for y in out if not y & u] + [u.union(*near)]
    at = lambda k: next(((n.lower(), float(q)) for n, q in more[k]['ser'] if n not in more[k]['sub'] and re.fullmatch(r'\d+(?:\.\d+)?', q)), ('~', 0.0)); return [sorted(u) for u in sorted(out, key=lambda u: (min(map(at, u)), min(u)))]


def stands2649(meta):
    """F2649: the sub-series the subtitle names stands in the series field (written in an earlier run that kept the subtitle, or by hand)."""
    ser = [(str(x.get('name') or ''), number(x.get('sequence'))) for x in (meta or {}).get('series') or [] if isinstance(x, dict)]
    return any(label_of((meta or {}).get('subtitle'), y, z[1]) for y in ser for z in ser if z is not y)


def part2643(t):
    """label2381, and 'Part n' behind a name that says it is a series ('Chainfire Trilogy, Part 1', not 'The Half-Elf Demigod Part II')."""
    m = re.match(r'(?i)^(\S[^:;()]{2,80}\b(?:trilogy|duology|quartet|saga|cycle|series)),? part (\d{1,2})$', str(t or '').strip()); return (m[1], m[2]) if m else label2381(str(t or '').strip())


def labelled2643(works, both, got, who, same, key, fixed):
    """F2643 (owner, 2026-12-26): a sub-series only the subtitles name goes into the series field, the subtitle becomes empty: 'Chainfire Trilogy, Part 1' at Sword of Truth #9, 'The Last Chronicles of Thomas Covenant, Book 3' at #9, 'Shadow of Terra, Book 1' at
    The Duchy of Terra #7. Two volumes of one author at least say it ('The Sundering' of six authors and 'Book of Dust' have one here: they stay as they are). Audible's own number in that series counts ('Light of Terra, Book 4' is #1 of it, the 4 is the main
    series'); without one the subtitle's. 'A Jack Ryan Novel, Book 18' is no series. The volumes whose subtitle is silent ('The Runes of the Earth') come along by Audible's list of their series. -> {work: (main, its number, sub-series, number)}"""
    groups = collections.defaultdict(dict)
    for w, s in both.items():
        main = [(n, q) for n, q in s if RE_INT.fullmatch(q) and not fixed(n)]
        if w in got or len(s) != 1 or not main: continue
        n, q = main[0]
        for r in works[w]:
            for x, p in [*labels(r), *([l] if (l := part2643(r['sub'])) else [])]:
                if last(x)[0]: continue  # 'Legend of Drizzt: Homecoming, Book 1': F2410 has that, with Hardcover's name of the sub-series
                p = number(p); a = {number(b) for y, b in (r['a'] or {}).get('ser', ()) if alike(y, x)} - {''}
                if len(a) == 1: p = next(iter(a))
                if RE_INT.fullmatch(p or '') and core(x) and not alike(x, n) and not {'novel', 'roman', 'thriller', 'mystery'} & set(_W(x)) and not (same(x, n) and set(_W(core(x))) <= set(_W(core(n)))): groups[(key(n), core(x).rstrip('s'))].setdefault(w, (n, q, x, p))
    out = {}
    for (k, c), v in groups.items():
        kin = set.intersection(*(who(w) for w in v)); nums = [x[3] for x in v.values()]; name = next(iter(sorted(x[2] for x in v.values())))
        if len(v) < 2 or not kin or len(set(nums)) != len(nums): continue
        for w, s in both.items():
            if w in v or w in got or len(s) != 1 or key(s[0][0]) != k or not who(w) & kin: continue
            a = {number(b) for r in works[w] for y, b in (r['a'] or {}).get('ser', ()) if alike(y, name)} - {''}
            if len(a) == 1 and RE_INT.fullmatch(p := next(iter(a))) and p not in nums: v[w] = (*s[0], name, p); nums.append(p)
        if any(q != p for _, q, _, p in v.values()): out.update(v)
    return out


RE_SET3521 = re.compile(r"(?i)\b(?:omnibus|sammelband|sammelbände|gesamtausgabe|box(?:ed)?[\s-]?set|komplettausgabe|all\s+(?:the\s+)?(?:two|three|four|five|six|seven|\d+)\s+(?:\w+\s+)?(?:novels|books|volumes|parts|stories)|(?:complete|entire|full|whole|komplette|gesamte|ganze)[nrs]?\s+(?:[\w'’]+\s+){0,4}(?:series|saga|trilogy|duology|quartet|cycle|collection|novels|books|reihe|serie|trilogie)|"
                        r"(?:books?|volumes?|vols?\.?|parts?|bände|band|bücher|teile?)\s+(?:\d+|one|i|eins)\s*(?:[-–—&+]|to|and|bis|und|through)\s*(?:\d+|[ivx]+|two|three|four|five|six|zwei|drei|vier)|\d+\s*[- ]books?)\b|\b(?:the|die)\s+(?:trilogy|duology|quartet|trilogie|saga|collection)\s*(?:$|[/:()])")


RE_SET3543 = re.compile(r"(?i)\b(?:trilog(?:y|ie)|duolog(?:y|ie)|quartet|collection|collected|sammlung|box\s*set|bundle|komplett|alle\s+(?:zwei|drei|vier|fünf|sechs|sieben|\d+)|(?:volumes?|vols?\.?|books?|parts?|bände|teile)\s+[ivx]+\s*(?:[-–—&+]|to|and|bis|und)\s*[ivx]+|\d+\s*[-–]?\s*in\s*[-–]?\s*(?:1|one|einem)|(?:novels|books|volumes|romane|bücher|bände)\s+in\s+(?:one|1|einem)|(?:two|three|four|five|six|zwei|drei|vier|fünf|sechs)\s+(?:novels|books|romane|bücher)|die\s+romane)\b|\b\w*box(?:ed)?[\s-]?set\b")  # F3543: words that may also stand in a single volume's title


def maybe_set3543(v): return any(RE_SET3543.search(str(t or '')) for r in v for t in (r['t'], r['sub'], (r['a'] or {}).get('said'), r.get('ht')))


def set3521(v):
    """Several volumes in one, by any text of the sources or a range as its number ('Shadow of Terra: The Complete Trilogy'): it has no place of its own among them."""
    return any(RE_SET3521.search(str(t or '')) for r in v for t in (r['t'], r['sub'], (r['a'] or {}).get('said'), r.get('ht'))) or any(_OMNI.search(re.sub(r'<[^>]+>', ' ', str(r.get('d') or ''))) for r in v) or any(span(q) for r in v for _, q in [*(r['a'] or {}).get('ser', ()), *r['hc'], *(r.get('l') or ()), *r['ser']])


_PIECE3500 = re.compile(r'\s*:\s+|[()\[\]]|\s+[-–—]\s+|\s/\s')


def said3500(r):
    """What the sources say about the rows of this product -> {(name, number or '')}: Audible's series and texts, Hardcover's series, list and title. Never the folder or the file's own series field."""
    out = [(n, number(q)) for n, q in [*(r['a'] or {}).get('ser', ()), *r['hc'], *(r.get('l') or ()), *labels(r)]]
    for t in ((r['a'] or {}).get('said'), r.get('ht')):
        for p in _PIECE3500.split(str(t or '')):
            l = part2643(re.sub(r'\bBook (I{1,3})$', lambda m: f'Book {len(m[1])}', p.strip())); out.append((l[0], number(l[1])) if l else (p.strip(), ''))
    own = {tuple(_W(x)) for x in (r['t'], _PIECE3500.split(str(r['t'] or ''))[0])}; out = [(n, q) for n, q in out if q or tuple(_W(n)) not in own]  # F3521: a book called like a row says nothing about its place in it
    return {(x, q) for n, q in out if n for x in (n, last(n)[1])}


def shelf3500(works, both, who, key, fixed, doubt):
    """F3500 ('Shadows of the Fall', The Duchy of Terra #8 = 'Shadow of Terra' #2; 'Timeless' = 'Generations' #1): F2410 wants Audible AND Hardcover, and Hardcover's number of the main series; a volume that has the sub-series already was no witness for the next one.
    One source is enough when the shelf says the same: other volumes of this author in this language stand in that very row, and its number is whole and free there. The number: the volumes that stand in both rows (2+) keep one distance, or the source's own number. A source that contradicts
    the distance, or two such rows at once, prove nothing. The distance without a source is no proof either: a wrong main number would be carried over ('The Skaar Invasion' #28 for #31). 'now' of a row: its series as listed, with what was added before.
    Only an inner row: its number is never above the main one ('The Maze Cutter' #3 is not made #8 of 'The Maze Runner' by one source, F1610).
    -> {work: (main, its number, sub-series, number)}"""
    ser = {w: {(n, number(q)) for r in v for n, q in (r.get('now') or r['ser'])} for w, v in works.items()}; out = {}; of = collections.defaultdict(set)
    for w in works:
        for a in who(w): of[a].add(w)
    for w, s in both.items():
        if len(s) != 1 or not RE_INT.fullmatch(s[0][1]) or fixed(s[0][0]): continue
        n, q = s[0]
        if set3521(works[w]): continue
        if not any(key(a) == key(n) for a, _ in ser[w]): continue  # the row goes by another name now ('Muirwood and Mirrowen' = 'Whispers from Mirrowen'): that is no second one
        rows_ = collections.defaultdict(dict); names = collections.defaultdict(collections.Counter)
        near = [x for x in {x for a in who(w) for x in of[a]} if x[-1] == w[-1] and x[0] != w[0] and not any(key(a) == key(n) and b == q for a, b in ser[x])]
        for x in near:
            for a, b in ser[x]: rows_[key(a)].setdefault(x, set()).add(b); names[key(a)][a] += 1
        if len(rows_) < 2: continue
        says = set().union(*(said3500(r) for r in works[w])); hit = []
        for k, v in rows_.items():
            name = min(names[k], key=lambda z: (-names[k][z], caps(z), z))
            if not k or k == key(n) or alike(name, n) or fixed(name) or sum(1 for b in v.values() if any(b)) * 2 <= len(v): continue
            told = {b for a, b in says if key(a) == k or alike(a, name)}
            if not told: continue
            pairs = {(int(b), int(d)) for x in v for a, b in ser[x] if key(a) == key(n) and RE_INT.fullmatch(b) for d in v[x] if RE_INT.fullmatch(d)}; far = {b - d for b, d in pairs}; nums = told - {''}
            p = str(int(q) - next(iter(far))) if len(pairs) > 1 and len(far) == 1 else next(iter(nums)) if len(nums) == 1 else ''
            here = [int(b) for x in v.values() for b in x if RE_INT.fullmatch(b)]
            if not nums and p and (maybe_set3543(works[w]) or not (here and min(here) < int(p) < max(here))): continue  # F3543: nor does a set fill a real gap. F3521: no source counts it - only a real gap between two volumes that stand here, never the next place (it may be a set, a novella or another row's book)
            if p in nums and p != q and RE_INT.fullmatch(p) and int(p) < int(q) and (z := sorted(x for x, b in v.items() if p in b)): doubt.append(f"'{works[w][0]['t']}' and '{works[z[0]][0]['t']}' both want or have '{name}' #{p}: '{works[w][0]['t']}' does not get it")  # F3522: only one source says so
            if not RE_INT.fullmatch(p) or int(p) > int(q) or nums and p not in nums or any(p in b for b in v.values()) or p == q and (len(pairs) < 2 or set(_W(core(n))) <= set(_W(name))): continue  # the same number is mostly another name of the same row: only when volumes stand in both ('The Dark Elf Trilogy' 1 - 3), and 'Harry Potter - Gesprochen von Rufus Beck' #4 is 'Harry Potter' #4
            hit.append((n, q, name, p))
        if len(hit) == 1: out[w] = hit[0]
    return out


def plan2410(rows, same, key, fixed, dropped=lambda k, n: False):
    """rows: series_proofs.rows_of() with 'l': Hardcover's whole list of the book's series [(name, number)] and 'mem': {title key: number} of Audible's kept list of its series. fixed(name): a franchise with a list of its own. dropped(k, name): you took this series off the book. 'lock' the series is locked or edited by you, 'own' you decided it last by hand, 'named' the sub-series given before: a name once given stays.
    -> {k: {'ser', 'why', 'by', 'sub': [added names]}}, [lines of F2414]"""
    works, out = collections.defaultdict(list), {}
    for r in rows: works[r['w']].append(r)
    hc = {w: {(n, number(q)) for r in v for n, q in [*r['hc'], *(r.get('l') or ())] if n} for w, v in works.items()}; ours = {w: list(dict.fromkeys((n, number(q)) for r in v for n, q in r['ser'])) for w, v in works.items()}
    by_ = lambda w: sorted({t + r['k'] for r in works[w] for t, f in (('a:', 'a'), ('h:', 'hc'), ('l:', 'l')) if r.get(f)}); who = lambda w: {a for r in works[w] for a in r['au']}
    held = collections.defaultdict(set)
    for w, s in ours.items():
        for n, q in s:
            if q: held[(key(n), q)].add(w)

    def put(w, f, why, names=()):
        if any(r.get('lock') or r.get('own') and not (names and OWN_SERIES2410) or any(dropped(r['k'], z) for z in names) for r in works[w]): return  # both editions or none; a series you set by hand keeps every entry, a sub-series may stand behind it
        for r in works[w]:
            ser = out.get(r['k'], r)['ser']; new = f(list(ser))
            if new == list(ser): continue
            o = out.setdefault(r['k'], {'why': [], 'by': [], 'sub': []}); o['ser'] = new; o['why'] = [*o['why'], why]; o['by'] = sorted({*o['by'], *by_(w)}); o['sub'] = [*o['sub'], *names]

    # F2410
    got, open_ = {}, {}  # work -> (main, its number, sub-series at Hardcover, number); open_: Audible alone
    both = {w: [(n, q) for n, q in s if all(any(key(a) == key(n) for a, _ in r['ser']) for r in works[w] if r['ser'])] for w, s in ours.items()}  # what one edition alone has is no reason to leave the other without it
    for w, s in both.items():
        main = [(n, q) for n, q in s if RE_INT.fullmatch(q) and not fixed(n) and any(q == p and same(h, n) for h, p in hc[w])] or [(n, q) for n, q in s if RE_INT.fullmatch(q) and not fixed(n)]
        for n, q in main:
            says = {(last(x)[1], number(p), bool(last(x)[0]) and (same(last(x)[0], n) or any(alike(last(x)[0], h) for h, _ in hc[w]))) for r in works[w] if r['a'] for x, p in [*r['a']['ser'], *labels(r)] if not any(alike(x, a) or same(x, a) for a, _ in s)}
            for x, p, headed in says:
                if not RE_INT.fullmatch(p) or not core(x) or alike(x, n) or same(x, n) or any(alike(x, a) or same(x, a) for a, _ in s): continue
                h = [(a, b) for a, b in hc[w] if alike(a, x) or headed and alike(last(a)[1], x)]
                if any(b == p for _, b in h) and any(b == q and same(a, n) for a, b in hc[w]): got.setdefault(w, []).append((n, q, best(a for a, b in h if b == p), p))
                elif headed: open_.setdefault(w, []).append((n, q, x, p))
    doubt = []  # F3522: two books for one number, for the log
    lines = collections.defaultdict(set)  # (main, sub) -> {(number there, number here)}
    for w, v in got.items():
        for n, q, x, p in v: lines[(key(n), core(x).rstrip('s'))].add((int(q), int(p)))
    for w, v in open_.items():  # 'Archmage': Audible alone says Homecoming 1, 'Maestro' and 'Hero' - proven 2 and 3 - stand right behind it in the main series: the same distance
        for n, q, x, p in v:
            l = lines.get((key(n), core(x).rstrip('s')), set()); d = {a - b for a, b in l}
            if w in got or len(l) < 2 or d != {int(q) - int(p)} or any(b == int(p) for _, b in l): continue
            got[w] = [(n, q, best(z for y in got.values() for m, _, z, _ in y if key(m) == key(n) and alike(z, x)), p)]
    for w, s in both.items():  # an e-book without an audiobook: Hardcover alone, but two proven volumes of this very sub-series stand here at the same distance
        if w in got or any(r['a'] for r in works[w]) or len(s) > 2: continue
        for n, q in s:
            for a, p in sorted(hc[w], key=lambda y: (caps(y[0]), y)) if RE_INT.fullmatch(q) and any(b == q and same(h, n) for h, b in hc[w]) else ():
                l = lines.get((key(n), core(a).rstrip('s')), set())
                if RE_INT.fullmatch(p) and len(l) > 1 and {x - y for x, y in l} == {int(q) - int(p)} and not any(alike(a, x) for x, _ in s): got[w] = [(n, q, a, p)]
    said_ = labelled2643(works, both, got, who, same, key, fixed)
    for w, x in said_.items(): got[w] = [x]; lines[(key(x[0]), core(x[2]).rstrip('s'))].add((int(x[1]), int(x[3])))
    # every sub-series of 'New Era Online' has the main series' own numbers: 'Life Reset' is only its other name ('Eisenhorn: Warhammer 40,000, Book 2'); 'The Dark Elf Trilogy' 1-3 counts beside 'Neverwinter' 1-4 = 23-26
    apart = {m for (m, _), l in lines.items() if any(a != b for a, b in l)}; got = {w: x for w, v in got.items() if (x := [y for y in v if key(y[0]) in apart])}
    names = collections.defaultdict(collections.Counter); have = lambda c, w, mine: next((n for n, x in sorted((n, x) for x, s in ours.items() for n, _ in s) if core(n).rstrip('s') == c and bool(who(x) & who(w)) == mine), None); kept = {core(n).rstrip('s'): n for n in sorted((n for r in rows for n in r.get('named') or ()), key=caps, reverse=True)}
    for v in got.values():
        for n, _, x, _ in v: names[core(x).rstrip('s')][x] += 1
    mine = set() if OWN_SERIES2410 else {w for w, v in works.items() if any(r.get('own') for r in v)}; shut = {(key(n), core(x).rstrip('s')) for w in mine for n, _, x, _ in got.get(w, ())}  # half a sub-series would look like missing volumes
    def clash(asked):  # F3522 ('A New One' #8 and 'B New One' #9, both 'Shadow of Terra, Book 2'): a number that two different books want in one run, or that another book has, goes to nobody. The same main number: parts or two titles of one book.
        # Audible AND Hardcover agree on the number of one of them, and not on the other's: that one gets it, also beside an entry nobody proves
        no = set(); is_ = lambda a, name: key(a) == key(name) or alike(a, name) or alike(last(a)[1], name)
        sure = lambda x, name, p: any(is_(a, name) and number(b) == p for r in works[x] if r['a'] for a, b in [*r['a']['ser'], *labels(r)]) and any(is_(a, name) and b == p for a, b in hc[x])
        for w, (n, q, name, p) in asked.items():
            if any(number(b) == p and (key(a) == key(name) or alike(a, name)) for r in works[w] for a, b in r.get('now') or ()): continue  # it stands there already: the newcomer gets nothing
            other = [(x, z[1]) for x, z in asked.items() if x != w and z[3] == p and key(z[0]) == key(n) and (key(z[2]) == key(name) or alike(z[2], name)) and z[1] != q]
            other += [(x, '') for x in works if x != w and x not in asked and any(b == p and (key(a) == key(name) or alike(a, name)) for a, b in {(a, number(b)) for r in works[x] for a, b in [*r['ser'], *(r.get('now') or ()), *out.get(r['k'], r)['ser']]}) and not any(key(a) == key(n) and b == q for a, b in ours[x])]
            if not (other := sorted({x for x, _ in other if x[-1] == w[-1] and who(x) & who(w)})): continue
            won = sure(w, name, p) and not any(sure(x, name, p) for x in other); doubt.append(f"'{works[w][0]['t']}' and '{works[other[0]][0]['t']}' both want or have '{name}' #{p}: " + (f"'{works[w][0]['t']}' gets it, Audible and Hardcover agree" if won else f"'{works[w][0]['t']}' does not get it"))
            if not won: no.add(w)
        return no

    pick = {}
    for w, v in got.items():
        n, q, x, p = min(v, key=lambda y: (-len(names[core(y[2]).rstrip('s')]), y)); c = core(x).rstrip('s'); name = kept.get(c) or have(c, w, True) or min(names[c], key=lambda z: (caps(z), -names[c][z], z))
        if w in mine or (key(n), c) in shut and c not in kept: continue
        if len({y for y, u in got.items() for a, _, z_, _ in u if core(z_).rstrip('s') == c and key(a) == key(n)}) < 2 and not have(c, w, True) and c not in kept or len(ours[w]) > 2: continue  # a sub-series of one book is none
        if key(name) == key(have(c, w, False) or ''): name = f'{n}: {last(name)[1]}'  # another author's series has this very name ('Homecoming'): Audiobookshelf would make one of them
        pick[w] = (n, q, name, p)
    no_ = clash(pick)
    for w, (n, q, name, p) in pick.items():
        if w in no_: continue
        put(w, lambda s, n=n, name=name, p=p: [*[y for y in s if same(y[0], n) or key(y[0]) == key(n)], (name, p), *[y for y in s if not (same(y[0], n) or key(y[0]) == key(n))]] if any(key(y[0]) == key(n) for y in s) and not any(alike(y[0], name) for y in s) else s, f"'{name}' #{p} beside '{n}' #{q}: {'the subtitle names it' if w in said_ else 'Audible and Hardcover have both'}", [name])

    # F3500
    pick = shelf3500(works, {w: s for w, s in both.items() if w not in got and len(ours[w]) == 1}, who, key, fixed, doubt); no_ = clash(pick)
    for w, (n, q, name, p) in pick.items():
        if w in no_: continue
        put(w, lambda s, name=name, p=p: s if any(alike(y[0], name) for y in s) else [*s, (name, p)], f"'{name}' #{p} beside '{n}' #{q}: a source names it, other volumes of it stand here", [name])

    # F2411
    want = {}
    for w, s in ours.items():
        for n, q in s:
            if not q or not re.fullmatch(r'\d+(?:\.\d+)?', q) or fixed(n): continue
            lab = {p for r in works[w] if r['a'] for x, p in labels(r) if same(x, n)}
            if len(lab) != 1 or not RE_INT.fullmatch(p := next(iter(lab))) or p == q: continue
            part = {number(b) for r in works[w] if r['a'] for a, b in r['a']['ser'] if same(a, n)}; h = {b for a, b in hc[w] if same(a, n) and b}
            if part == {p} and h <= {p} or h == {p}: want[w] = (n, q, p)  # Audible's count of the series lags behind its own subtitle ('Brigands & Breadknives' part 0, Book 3): Hardcover then
    left = {}  # both books or neither: one that stays (its number is taken, it is yours) keeps the one that would make room for it
    while drop := {w for w, (n, q, p) in want.items() if any(r.get('lock') or r.get('own') for r in works[w]) or any(x != w and (x not in want or key(want[x][0]) != key(n) or want[x][2] == p) for x in held[(key(n), p)])
                   or any(x != w and want[x][2] == p and key(want[x][0]) == key(n) for x in want) or any((a, b) == (key(n), q) for a, b in left.values())}:
        for w in drop: n, q, p = want.pop(w); left[w] = (key(n), p)
    for w, (n, q, p) in want.items():
        kin, more = {w}, True  # the books that hand their numbers on to each other: one that is written alone would stand on a number that is taken, and the proof of each keeps all
        while more: more = {x for x, (a, b, c) in want.items() if x not in kin and key(a) == key(n) and any(b == want[y][2] or c == want[y][1] for y in kin)}; kin |= more
        put(w, lambda s, n=n, q=q, p=p: [(a, p) if key(a) == key(n) and number(b) == q else (a, b) for a, b in s], f"'{n}' #{p}, not #{q}: the publisher counts it there")
        for r in works[w]:
            if r['k'] in out: out[r['k']].update(by=sorted({*out[r['k']]['by'], *(z for x in kin for z in by_(x))}), **({'with': sorted(y['k'] for x in kin for y in works[x])} if len(kin) > 1 else {}))

    # F2412
    vols = collections.defaultdict(dict)
    for w, v in works.items():
        for r in v:
            if (m := _VOLT.match(r['t'])) and not any(key(a) == key(m[1]) or same(a, m[1]) or labelled2577(a, m[1]) for a, _ in ours[w]) and any(b == m[2] and same(a, m[1]) for a, b in [*hc[w], *((x, number(p)) for y in v if y['a'] for x, p in y['a']['ser'])]): vols[(key(m[1]), next(iter(sorted(who(w))), ''))][w] = (m[1], m[2])
    for (k, a_), v in vols.items():
        name = next(iter(v.values()))[0]; nums = {q for _, q in v.values()}
        if len(nums) != len(v) or any(held.get((k, q)) for q in nums): continue
        one = [w for w in works if w not in v and a_ in who(w) and key(works[w][0]['t']) == k and next(iter(v))[-1] == w[-1] and not any(q for _, q in ours[w])]
        if len(one) == 1 and '1' not in nums and '2' in nums and not held.get((k, '1')): v = {**v, one[0]: (name, '1')}  # the first volume carries the bare name
        for w, (_, q) in v.items(): put(w, lambda s, q=q: [(name, q), *s], f"volume {q} of '{name}'", [name])

    # F2413
    omni = {w for w, v in works.items() if any(_OMNI.search(re.sub(r'<[^>]+>', ' ', r['d'])) or any(span(p) for _, p in (r['a'] or {}).get('ser', ())) for r in v)}
    sets = [(n, span(p), pieces(r['a']['said'], key)) for w in omni for r in works[w] if r['a'] for n, p in r['a']['ser'] if span(p)]
    groups = collections.defaultdict(dict)
    for w, s in ours.items():
        for n, _ in s: groups[key(n)][w] = n
    for k, g in groups.items():
        if fixed(next(iter(g.values()))) or not (om := {w for w in g if w in omni}): continue
        new = {}
        for w, n in g.items():
            if w in om or any(q for a, q in ours[w] if key(a) == k): continue
            h = {b for a, b in hc[w] if same(a, n) and b} or {number(m[2]) for r in works[w] if (m := re.search(r'\(([^()]*?), Book (\d+)\)$', r.get('ht') or '')) and same(m[1], n)}
            l = {number(q) for x in om for r in works[x] for q in [(r.get('mem') or {}).get(k, {}).get(key(works[w][0]['t']))] if q}; inside = [x for a, x, t in sets if same(a, n) and key(works[w][0]['t']) in t]
            if len(h) == 1 and RE_INT.fullmatch(p := next(iter(h))) and (l == {p} or not l and inside and p in inside[0]): new[w] = p
        for a, x, t in sets:  # 'The Weird of the White Wolf': the one title of '1-3, 8' that is left has the one number that is left
            if key(a) != k: continue
            inn = {w: new.get(w) or next((q for b, q in ours[w] if key(b) == k), '') for w in g if key(works[w][0]['t']) in t}; rest = [w for w, q in inn.items() if not q]
            if len(inn) == len(x) and len(rest) == 1 and len(left := x - set(inn.values())) == 1 and not {b for c, b in hc[rest[0]] if same(c, a) and b} - left: new[rest[0]] = next(iter(left))
        for w, p in new.items():
            if any(x != w and x not in om for x in held[(k, p)]) or any(x != w and q == p for x, q in new.items()): continue
            put(w, lambda s, p=p: [(a, p) if key(a) == k and not b else (a, b) for a, b in s], f"'{g[w]}' #{p}: only an omnibus volume carries that number here")
            for r in works[w]:  # a kept list that is out for a while is no reason to forget the number
                if r['k'] in out: out[r['k']]['by'] = sorted({*out[r['k']]['by'], *(['t:' + r['k']] if r.get('ht') else []), *(z for x in om for z in by_(x)), *('m:' + y['k'] for x in om for y in works[x] if y.get('mem')), *(z for a, x, t in sets if key(a) == k and key(r['t']) in t for y in g if key(works[y][0]['t']) in t for z in by_(y))})

    # F2414
    lines_ = []
    for k, g in groups.items():
        name = next(iter(g.values())); beside = [w for w in g if len(ours[w]) > 1]
        if len(beside) < 2 or fixed(name) or any(set(g) <= set(groups[key(a)]) for w in g for a, _ in ours[w] if key(a) != k): continue  # wider than every series beside it
        kin = {a for w in g for a in who(w)}; named = lambda w: any(same(a, name) for a, _ in hc[w]) or any(same(a, name) for r in works[w] if r['a'] for a, _ in r['a']['ser']) or any(words(a) & common for a, _ in ours[w])
        common = words(name) | {x for w in beside for a, _ in ours[w] if key(a) != k for x in words(a)}  # 'Book of the Short Sun', 'Book of the New Sun'
        miss = sorted({works[w][0]['t'] for w in works if w not in g and ours[w] and who(w) & kin and named(w)})
        if miss and len(miss) <= 2 * len(beside): lines_.append(f"'{name}' stands beside another series on {len(beside)} books, not on {len(miss)} that seem to belong to it: {', '.join(miss[:6])}{' ...' if len(miss) > 6 else ''}")
    return out, sorted({*lines_, *doubt})


# F2862 (owner's decision 2026-12-27): one main row over all works of a world whose sources only count its parts. name, author, {part: (what is added to its number, its last volume or None)}: 'Memory, Sorrow & Thorn' #4 is a half of the third book in another edition, not the fourth place. The e-book files of 'The Witchwood Crown' and 'Empire of Grass' said 'Osten Ard Saga' #4 and #5 and
# volumes 1-3 are the first trilogy: the second part counts on by three, 0.5 = 3.5. A work that stands in no part (the prequels, where the sources give 0, 0.6, 0.75, 2.5, 3.75) has its place there without a number.
WHOLE2862 = [('Osten Ard', 'tad williams', {'Memory, Sorrow & Thorn': (0, 3), 'The Last King of Osten Ard': (3, None)})]


OURS2862 = ('manual:series-fix', 'manual:fl10-r2-20261208')  # our own batches in the journal, no value of the owner's


# F3418 (owner 2026-12-30: every book without a series was looked at): books that tell on what another one began - the publisher or the author says so, but the sources have no row, only its first volume or a label in it. (row, author's surname, {title: number}); no number: it belongs there without one
ROWS3418 = (('Catch-22', 'Joseph Heller', {'catch-22': '1', 'closing time': '2'}), ("Rosemary's Baby", 'Ira Levin', {"rosemary's baby": '1', 'son of rosemary': '2'}), ('The Tatami Galaxy', 'Tomihiko Morimi', {'the tatami galaxy': '1', 'the tatami time machine blues': '2', 'tatami time machine blues': '2'}),
            ('Scion', 'James Islington', {'scion': '1'}), ('The Scarlet Pimpernel', 'Baroness Emma Orczy, Baroness Orczy, Emma Orczy, Emmuska Orczy, Baroness Emmuska Orczy', {'the scarlet pimpernel': '1'}), ('Below', 'Ryan Lockwood', {'below': '1', 'what lurks beneath': '2'}), ('Loch Ness Revenge', 'Hunter Shea', {'loch ness revenge': '1', 'savage jungle': '2'}),
            ('Wild Swans', 'Jung Chang', {'wild swans': '1', 'fly, wild swans': '2'}), ('1491', 'Charles C. Mann', {'1491': '1', '1493': '2'}), ('1177 B.C.', 'Eric H. Cline', {'1177 b.c.': '1', 'after 1177 b.c.': '2'}), ('Ancestors', 'Alice Roberts', {'ancestors': '1', 'buried': '2', 'crypt': '3'}),
            ('The Biggest Ideas in the Universe', 'Sean Carroll', {'the biggest ideas in the universe': '1', 'the biggest ideas in the universe 1': '1', 'space, time, and motion': '1', 'quanta and fields': '2', 'the biggest ideas in the universe 2': '2'}),
            ('Fifty Things That Made the Modern Economy', 'Tim Harford', {'fifty inventions that shaped the modern economy': '1', 'fifty things that made the modern economy': '1', 'the next fifty things that made the modern economy': '2'}),
            ('The Ultimates', 'Michael Jan Friedman', {'the ultimates: tomorrow men': '1', 'tomorrow men': '1'}), ('The Ultimates', 'Alex Irvine, Alexander C. Irvine', {'the ultimates: against all enemies': '2', 'against all enemies': '2'}), ('Arkham Horror', 'Josh Reynolds', {"wrath of n'kai": '1'}), ('Arkham Horror', 'S. A. Sidor', {'the last ritual': '2'}),
            ('Hellboy', 'Christopher Golden', {'hellboy and the bprd: the goddess of manhattan': '', 'lobster johnson: the proteus club': ''}), ('Elantris', 'Brandon Sanderson', {'the hope of elantris': ''}),
            ('Cole Family Trilogy', 'Noah Gordon', {'the physician': '1', 'shaman': '2', 'matters of choice': '3'}), ('Théâtre Illuminata', 'Lisa Mantchev', {'eyes like stars': '1', 'perchance to dream': '2', 'so silver bright': '3'}),
            ('Jacop der Fuchs', 'Frank Schätzing', {'tod und teufel': '1', 'helden': '2'}), ('Kommissär Bärlach', 'Friedrich Dürrenmatt', {'der richter und sein henker': '1', 'der verdacht': '2'}),
            ('Pure Dead', 'Debi Gliori', {'pure dead magic': '1', 'pure dead wicked': '2', 'pure dead brilliant': '3', 'pure dead trouble': '4', 'pure dead batty': '5', 'pure dead frozen': '6'}))
# the sub-row that counts for itself although Audible squeezes it into the wider series: 'His Dark Materials' #0.5 took the number of 'Once Upon a Time in the North'; (row, surname, {title: number}, the wider series, titles that keep it as well)
OWN3419 = (('The Book of Dust', 'Philip Pullman', {'la belle sauvage': '1', 'the secret commonwealth': '2', 'the rose field': '3'}, 'His Dark Materials', ('la belle sauvage',)),)


_who3418 = lambda a: re.sub(r'[\W_]+', '', str((a.get('name') if isinstance(a, dict) else a) or '')).lower()
RE_SET3418 = re.compile(r'(?i)\b(?:complete|collect(?:ion|ed)|omnibus|box(?:ed)? ?set|gesamt\w*|trilogy|books? \d+\s*[-\u2013])')


def _names3418(title, authors):
    """-> [the whole title, what stands behind the colon, what stands in front of it], {names of the authors}. A collection is no volume."""
    t = re.sub(r'\s+', ' ', str(title or '').replace('\u2019', "'")).strip().lower(); t = re.sub(r'\s*[\[(](?:dramati[sz]ed|unabridged|[^\])]*\b(?:edition|ausgabe|anniversary)\b)[^\])]*[\])]$', '', t); a, c, b = t.partition(': ')
    return [] if RE_SET3418.search(t) else [t, *([b, a] if c else [])], {_who3418(x) for x in authors or ()} - {''}


def row3418(title, authors):
    """-> (row, number or '') of the list, or None. The whole title first, then the part behind the colon ('The Biggest Ideas in the Universe: Quanta and Fields' is volume 2), then the one in front of it. The full name of the author counts: Alice Roberts' 'Ancestors' is not Nora Roberts'."""
    ts, who = _names3418(title, authors)
    return next(((n, v[t]) for t in ts for n, a, v in ROWS3418 if t in v and who & {_who3418(x) for x in a.split(',')}), None)


def own3419(title, authors, ser):
    """-> the series of a volume of OWN3419, or None."""
    ts, who = _names3418(title, authors)
    for n, a, v, wide, both in OWN3419:
        if _who3418(a) in who and (t := next((t for t in ts if t in v), None)): return [*((x, q) for x, q in ser if x != n and (x != wide or t in both)), (n, v[t])] if t in both else [(n, v[t]), *((x, q) for x, q in ser if x not in (n, wide))]
    return None


ALSO3418 = {core('China Duology'): 'Wild Swans'}  # Hardcover's name of a row of the list. Only what is known: an equal number proves nothing ('Turning Points in Ancient History' #1 on '1177 B.C.' is a series of its own)


def gate3418(title, authors, old, updates, subtitle='', dropped=lambda n: False):
    """F3423 (review 2026-12-30, five runs in a row): one place for every step. A row of the two lists stands because of the list, so no step takes it off ('Catch-22' #1 went as "named like the book, its only book" and came back, every time the book was due) or puts the wider one beside it
    again (Audible's 'His Dark Materials' #0.5 on 'The Secret Commonwealth'), and the name of the row is not cut from the title of its first volume ('1491' became 'New Revelations of the Americas Before Columbus'). The number of the list is right: a step may write it, none may write another
    one. An entry that turns into another book (another author, a title that is no piece of the old one) is none of ours. old: [(series, number)] of now; dropped(name): the user took this row off -> the updates that are left"""
    up = dict(updates); au = [x for x in up.get('authors') or () if _who3418(x)]; new_t = str(up.get('title') or '')
    if not authors or au and not {_who3418(x) for x in au} & {_who3418(x) for x in authors} and row3418(title, au) is None: return up  # 'Emma Orczy' for 'Baroness Orczy' is nobody else
    x = row3418(title, authors); front = str(title).split(': ')[0]
    if new_t and core(new_t) != core(str(title)):
        piece = core(new_t) in {core(str(subtitle or '')), core(str(title).partition(': ')[2])} - {core('')}
        bare_ = not {'authors', 'series', 'asin', 'isbn'} & set(up)  # only the title changes: no repair of a mixed-up entry, but a step that has cut
        if x and (piece or bare_) and core(x[0]) in (core(str(title)), core(front)) and row3418(new_t, authors) is None:
            del up['title']
            if 'subtitle' in up and not up['subtitle']: del up['subtitle']  # it had become the title
        elif row3418(new_t, authors) is None and own3419(new_t, authors, []) is None: return up  # another book
        else: title = new_t; x = row3418(title, authors)
    if not isinstance(up.get('series'), list): return up
    new = [((s.get('name'), str(s.get('sequence') or '')) if isinstance(s, dict) else (s, '')) for s in up['series']]; was = list(new)
    if (o := own3419(title, authors, new)) is not None and not any(dropped(n) for n, _ in o if n not in [m for m, _ in new]): new = o
    elif x and not dropped(x[0]):
        same = lambda n: core(n) == core(x[0]); h = next(((n, q) for n, q in old if same(n)), None)
        if any(same(n) for n, _ in new): new = [(n, (x[1] or q or (h or ('', ''))[1]) if same(n) else q) for n, q in new]
        elif h: new = [(h[0], x[1] or h[1]), *new]
        elif any(ALSO3418.get(core(n)) == x[0] for n, _ in new): new = [x, *((n, q) for n, q in new if ALSO3418.get(core(n)) != x[0])]
    if new == was: pass  # nothing to say: a finished merge writes the same list once more
    elif new == list(old): del up['series']
    else: up['series'] = [{'name': n, 'sequence': q or None} for n, q in new]
    return up


def offset3417(rows, same):
    """F3417 ('Ambush at Sorato', new on 2026-12-30: Audible has it only as "Ranger's Apprentice: The Royal Ranger" #7, volumes 1-3 of that stand here as 11-13 of "Ranger's Apprentice"; it got no series, and the line 'The Royal Ranger, Book 7' stayed as its subtitle): the sub-row's
    number is carried over when at least two other volumes of the author show the same whole distance and none another one. rows: those of series_proofs. -> {key: (series, number)}"""
    out, subs = {}, {}
    for r in rows:
        for s, q in (r['a'] or {}).get('ser', ()) if r['au'] else ():
            if RE_INT.fullmatch(number(q) or ''): subs.setdefault((s.lower(), r['au'][0], r['w'][2]), []).append((r, int(number(q))))
    for (s, *_), v in subs.items():
        new = [(r, q) for r, q in v if not r['ser'] or [(n.lower(), p) for n, p in r['ser']] == [(s, str(q))]]; far = {}  # without a series, or with the sub-row alone as the Audible step has just written it
        for r, q in v:
            for n, p in r['ser']:
                if RE_INT.fullmatch(p or '') and int(p) > q and core(n) != core(s) and words(n) <= words(s): far.setdefault(n, {}).setdefault(int(p) - q, set()).add(r['w'])
        far = {n: next(iter(d)) for n, d in far.items() if len(d) == 1 and len(next(iter(d.values()))) >= 2}
        if len(far) != 1: continue
        (n, d), = far.items()
        for r, q in new:
            if not any(x == n and p == str(q + d) and y['w'] != r['w'] and y['w'][2] == r['w'][2] for y in rows for x, p in y['ser']): out[r['k']] = (n, str(q + d))
    return out


def main_row2935(name, authors):
    """F2935: is this the main row of such a world, by its author? There a volume without a number stands right."""
    return any(core(name) == core(n) and any(''.join(_W(a)) == who.replace(' ', '') for a in authors) for n, who, _ in WHOLE2862)


def held2862(A, E, k): return E.left_alone915(k) and str((A.journal_last(k, 'series') or {}).get('source') or '') not in OURS2862


def whole2862(r, ser):
    """r: a row of series_proofs.rows_of(); ser: its series as the other rules want them -> the series with the main row first, or None. A volume that has only the main row gets its part from Hardcover, by a whole number only (0.75 is how it squeezes a prequel in). English books only."""
    if r['w'][2] != 'english': return None
    f = lambda n: ' '.join(w for w in core(n).split() if w != 'and')
    for name, who, parts in WHOLE2862:
        if not any(''.join(_W(a)) == who.replace(' ', '') for a in r['au']) or not any(f(n) in {f(x) for x in (name, *parts)} for n, _ in ser): continue
        part = lambda n: next((p for p in parts if f(p) == f(n)), None); rest = [(n, q) for n, q in ser if f(n) != f(name)]
        if not any(part(n) for n, _ in rest):
            hc = {(part(n), number(q)) for n, q in [*r['hc'], *(r.get('l') or ())] if part(n) and RE_INT.fullmatch(number(q) or '')}
            if len(hc) == 1: rest = [next(iter(hc)), *rest]
        on = next(((parts[part(n)], q) for n, q in rest if part(n)), None); q = ''
        if on and re.fullmatch(r'\d+(?:\.\d+)?', on[1] or '') and not (on[0][1] and float(on[1]) > on[0][1]): q = f'{float(on[1]) + on[0][0]:g}'
        return [(name, q), *rest]
    return None


def guard2862(A, E, k, up, old):
    """The same for what any other step writes: a new volume stands right with its first write, the folder's number ('01 - The Splintered Sun', '02.5 - Brothers of the Wind') does not come back."""
    s = up.get('series')
    if E.A is None: E.A = A  # F3386
    if not k or not isinstance(s, list) or not s or not all(isinstance(x, dict) for x in s) or str(k).split('_', 1)[0] not in (*A.LIBRARY_IDS, *A.EBOOK_LIBRARY_IDS): return up
    au = up.get('authors') or old.get('authors') or E.author_list732(old.get('authorName')) or []; ser, was = ([(str(x.get('name') or ''), E.num(x.get('sequence')) or '') for x in L or () if isinstance(x, dict)] for L in (s, old.get('series')))
    f = lambda n: ' '.join(w for w in core(n).split() if w != 'and'); parts = {f(p) for w in WHOLE2862 for p in w[2]}; r = {'au': [str((a.get('name') if isinstance(a, dict) else a) or '') for a in au], 'w': ('', '', E.lang_of(up.get('language') or old.get('language'))), 'hc': ()}
    if whole2862(r, ser) and not any(f(n) in parts and q for n, q in ser) and (had := [(n, q) for n, q in was if f(n) in parts and q]):  # a list with the main row alone ('Osten Ard' #4), or the part without its number, says nothing against the place the book has
        ser = [*had, *((n, q) for n, q in ser if f(n) not in parts)]
    got = whole2862(r, ser)
    if not got or got == [(str(x.get('name') or ''), E.num(x.get('sequence')) or '') for x in s] or held2862(A, E, k): return up
    new = [{**next((x for x in s if x.get('name') == n), {'name': n}), 'sequence': q or None} for n, q in got]; low = lambda L: [(str(x.get('name')).lower(), E.num(x.get('sequence')) or '') for x in L or [] if isinstance(x, dict)]
    return {f: v for f, v in up.items() if f != 'series'} if low(new) == low(old.get('series')) else {**up, 'series': new}


def page2861(q, own, online, hc, taken):
    """F2861 ('Stormbringer', the single novel, 'Book Sixth of the Elric Saga'): the book's own page and Audible's list of the series name one and the same number, ours is another one. q: ours, own: the page's, online: {numbers Audible's lists give this title of this author}, hc: Hardcover's,
    taken(number): another work here has the place. Hardcover's record is that of a collected edition ('4, 9, 5, 6') when another work here stands on its number; else it speaks, too. -> the number or ''"""
    if not own or online != {own} or q == own or not RE_INT.fullmatch(own) or taken(own): return ''
    return own if hc in ('', own) or taken(hc) else ''
