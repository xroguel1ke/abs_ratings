"""Missing volumes of series the library has (user request 2026-11-09): only what REALLY is missing.

compare(lib_books, members) decides per series, offline (tests/test_missing_series.py). lib_books: the library books of one series
[{'num', 'title', 'asin', 'variant'}]; members: Audible's series list [{'asin', 'num' (str), 'title', 'release', 'language'}].

A volume counts as present when ANY library book of the series holds its number (another edition / recording of the same volume is
fine), or a library book has its ASIN or its title. Never listed: numberless entries, ranges and box sets ('1-3', 'Books 1-3',
'Box Set'), dramatized / full-cast / GraphicAudio editions when the library series is the plain edition, another language,
fractional numbers (novellas, 0.5 / 2.5) unless with_novellas. A volume released in the future is listed with its date."""
import difflib, re, unicodedata
from datetime import date
from volume_parts import parts_missing, volume_held

BOX_RE = re.compile(r"\b\d+\s*[-–]\s*\d+\b|\b(box\s*set|boxed set|omnibus|sammelband|gesamtausgabe|bundle|publisher.?s pack|complete (series|collection)|"
                    r"collection|trilog(y|ie))\b|\bbooks?\s+\d+\s*(?:-|–|&|and|,)\s*\d+", re.I)
EDITION_RE = re.compile(r"dramati[sz](ed|ation)|full[- ]cast|graphic\s*audio|radio (play|drama)|audio\s*drama|hörspiel|bbc radio|\bmanga\b|\babridged\b|(?<!un)gekürzt|\bcomics?\b|graphic\s*novel", re.I)  # F336: '(Manga) Vol. 9' is no light-novel volume


WEAK3410 = set("the a an of and in to series saga trilogy chronicles cycle novels novel books book order chronological publication published new der die das und von reihe universe".split())


def one_volume3411(title, num):
    """F3411 ('I am Blue, in Pain, and Fragile (The Yoru Sumino Collection Book 5)' was taken for a box set and never searched): the remark at the end names ONE volume of a series called Collection / Trilogy, and it is the number of this very volume. -> the title without the remark"""
    m = re.search(r"(?i)\s*(?:\((?P<a>[^()]*)\)|[:,]\s(?P<b>[^:()]*))\s*$", str(title or ''))
    w = m and re.fullmatch(r"(?i).*\b(?:collection|trilog(?:y|ie)|omnibus)\b(?: series)?,?\s+(?:book|volume|vol\.?|band|teil|#)\s*0*(\d{1,3})", (m.group('a') or m.group('b') or '').strip())
    return title[:m.start()].strip() if w and title[:m.start()].strip() and num_of(w.group(1)) == num_of(num) else title


def span3410(q):
    """The whole numbers a book covers: '3' -> {3}, '1-3' -> {1, 2, 3}."""
    if m := re.fullmatch(r"\s*(\d+)(?:\.\d+)?\s*[-–]\s*(\d+)(?:\.\d+)?\s*", str(q or '')): return {float(i) for i in range(int(m[1]), int(m[2]) + 1)}
    return {n for n in (num_of(q),) if n is not None}


def related3410(a, b):
    """Two names of a series share a word that means something ('Pern' / 'Pern Novels [publication order]')."""
    w = lambda x: {y[:-1] if y.endswith('s') and len(y) > 4 else y for y in norm_title(x).split() if y not in WEAK3410 and not y.isdigit()}
    return bool(w(a) & w(b))


def order3414(books, members):
    """F3414 ('Lilac Girls' is #1 here; Audible's chronological list gives #1 to 'Sunflower Sisters', which hid that this book is missing): does the list number our books as the library does? False = it contradicts more than one in five of the books it shares with us, or the only one"""
    by_asin = {m['asin']: m for m in members or [] if m.get('asin')}; by_title = {}
    for m in members or []: by_title.setdefault(norm_title(m.get('title')), m)
    pairs = [(span3410(b.get('num')), span3410(m.get('num'))) for b in books if (m := by_asin.get(b.get('asin')) or (by_title.get(norm_title(b.get('title'))) if norm_title(b.get('title')) else None))]
    pairs = [(a, b) for a, b in pairs if a and b]
    return not pairs or sum(bool(a & b) for a, b in pairs) >= 0.8 * len(pairs)


def lists_of_books3410(name, books, known):
    """F3410 (user 2026-12-30: every missing book is really searched for; 'Pern', 'Drenai' and 'Woolsey-Ferriday' have another name at Audible and were never checked): the Audible lists that ARE this library series, found through its books.
    known: {book asin: [[list asin, list name, number]]}. A list counts when it has a related name, holds at least 60 % of the books Audible names a series for, and numbers at least 80 % of those the library numbers as the library does. -> list asins, the best first"""
    rows = [(b, {s: (n, q) for s, n, q in known.get(b.get('asin')) or []}) for b in books]
    rows = [(b, k) for b, k in rows if k]
    out = []
    for s in {s for _, k in rows for s in k}:
        inside = [(b, k[s]) for b, k in rows if s in k]
        if not related3410(name, inside[0][1][0]): continue
        numbered = [(b, v) for b, v in inside if span3410(b.get('num'))]
        same = [1 for b, v in numbered if span3410(b.get('num')) & span3410(v[1])]
        if same and len(same) >= 0.8 * len(numbered) and len(inside) >= 0.6 * len(rows): out.append((-len(same), s))
    return [s for _, s in sorted(out)]


def own_gaps3415(books, members, elsewhere=lambda t: False):
    """F3415 (owner 2026-12-30: 'when 1, 2, 3, 5, 6, 7 are there, it is logical that 4 is missing'): the whole numbers below the highest one that no book of the series has, whether Audible has a list or not. books: the library's; members: Audible's list ([] without one) - a number it
    names was judged by compare(). A volume cut in parts (3.1, 3.2) is held. elsewhere(title): the library holds this title in another series; Audible's list names such a volume without its number ('The Dark Lord Trilogy'), then as many gaps are none. -> [int]"""
    have = set().union(*[span3410(b.get('num')) for b in books]) if books else set(); whole = {int(n) for n in have if n == int(n)}
    if not have: return []
    if books[0].get('name') == 'The Dark Lord Trilogy': whole |= {1, 2}  # 'Labyrinth of Evil' and 'Revenge of the Sith' stand under Star Wars, no source has a list
    cut = {int(n) for n in have if n != int(n) and round(n % 1, 2) in (0.1, 0.2)} | {int(v) for b in books if (v := volume_held(b.get('title'), b.get('num'))) is not None}; said = {int(n) for m in members or [] if (n := num_of(m.get('num'))) is not None and n == int(n)}
    out = [i for i in range(1, int(max(have))) if i not in whole | cut | said]
    loose = {norm_title(m.get('title')) for m in members or [] if num_of(m.get('num')) is None and m.get('title') and not BOX_RE.search(m['title'])} - {norm_title(b.get('title')) for b in books} - {''}
    return [] if out and sum(1 for t in loose if elsewhere(t)) >= len(out) else out


def ebook_row3422(row, books, lang, same, foreign=False):
    """F3422: the e-book row of the same name as {number: (title, its author when it is not ours, else '')}. row: [(number, title, authors, language)]. It is this series only when one of its volumes is by our author; of another language nothing counts; a number two authors claim is a clash of names.
    foreign: another series of this name exists, then only our author's volumes. A sequel by somebody else ('The Night of the Triffids', Simon Clark) names its author. same(list, 'A, B') = the caller's comparison of names"""
    own = list(dict.fromkeys(a.strip() for b in books for a in str(b.get('authors') or b.get('author_name') or b.get('author') or '').split(',') if a.strip())); out = {}
    row = [(q, t, a, bool(own and a and same(own, a))) for q, t, a, l in row if t and (not l or not lang or l == lang)]
    if not any(o for *_, o in row): return {}
    for q in sorted({q for q, *_ in row}):
        v = [x for x in row if x[0] == q]
        if len({o for *_, o in v}) == 2 or foreign: v = [x for x in v if x[3]]
        if len({norm_title(x[1]) for x in v}) == 1: out[q] = (v[0][1], '' if v[0][3] else v[0][2])
    return {q: x for q, x in out.items() if not x[1] or not any(len({o for *_, o in row if _[0] == p}) == 2 for p in {y[0] for y in row})}


def norm_title(t):
    t = re.sub(r"\([^)]*\)|\[[^]]*\]", " ", unicodedata.normalize('NFC', str(t or '')).lower())  # F530: decomposed umlauts
    return re.sub(r"[^a-z0-9äöüß]+", " ", t).strip()


def num_of(q):
    q = str(q or '').strip()
    return float(q) if re.fullmatch(r"\d+(\.\d+)?", q) else None


def proof(books, members, same):
    """F2770 (R. A. Salvatore's 'Homecoming' got the volumes 4 and 5 of Orson Scott Card's): is this Audible list the series of these library books, or another one of the same name? 2 = it holds one of them (its ASIN, or its title by its author),
    1 = its author is one of theirs, 0 = nothing speaks for it. books: rows with 'authors' (all of them; 'author_name' / 'author' = the first); members: rows with 'author' ('' = not known, that proves nothing); same(list, 'A, B') = the caller's comparison of names."""
    names = lambda b: [a.strip() for a in str(b.get('authors') or b.get('author_name') or b.get('author') or '').split(',') if a.strip() and not NOBODY2770.fullmatch(a.strip())]
    asins = {b['asin'] for b in books if b.get('asin')}
    if any(m.get('asin') in asins for m in members or []): return 2
    by = {}
    for b in books:
        if t := norm_title(b.get('title')): by.setdefault(t, []).extend(names(b))
    if any(m.get('author') and by.get(norm_title(m.get('title'))) and same(by[norm_title(m.get('title'))], m['author']) for m in members or []): return 2
    own = list(dict.fromkeys(a for b in books for a in names(b)))
    return int(bool(own) and any(same(own, w) for w in dict.fromkeys(m['author'] for m in members or [] if m.get('author'))))


def ours(member, authors, same):
    """F2771: a volume of a kept list has the title of one of our books: is it that book? Its author says so. A list kept before F2770 (no 'author' at all) is believed as it was; the task asks it once more.
    The same name in another writing is he, too: 'C Forester', 'Kenneth Graham' (one or two letters), '理不尽な孫の手' (Rifujin na Magonote; another script cannot be compared and is no contradiction)."""
    a = member.get('author')
    if a is None: return True
    own = [str(x).strip() for x in authors or [] if x and not NOBODY2770.fullmatch(str(x).strip())]; key = lambda n: re.sub(r'[^a-z0-9]', '', unicodedata.normalize('NFKD', n).lower())
    return bool(a and own) and (bool(same(own, a)) or any(not key(w) or any(not key(x) or difflib.SequenceMatcher(None, key(x), key(w)).ratio() >= 0.9 for x in own) for w in a.split(',') if w.strip()))


NOBODY2770 = re.compile(r"(?i)various(?: authors)?|diverse(?: autoren)?|anonym(?:ous|us)?|unknown(?: author)?|unbekannt|div\.?|n/?a|full cast")
COMPLETE_RE = re.compile(r"\b(complete|definitive|collected|gesamtausgabe|all (the )?(novels|stories))\b", re.I)


def compare(lib_books, members, lib_variant=frozenset(), language=None, with_novellas=False, today=None):
    """-> sorted list of missing volumes [{'num', 'title', 'asin', 'release', 'upcoming'}] (one per number).
    Library omnibus editions count: a number range ('1-16.5': Galaxy Outlaws 1-16), the volume titles inside a box set title
    ('Dämonenblut / Nachtfeuer / Perlmond'), a whole-series collection ('The Definitive Collection'); 'X, Part 2' is covered by X."""
    today = today or date.today().isoformat()
    if any(COMPLETE_RE.search(b.get('title') or '') and num_of(b.get('num')) is None for b in lib_books): return []
    have_nums = {n for n in (num_of(b.get('num')) for b in lib_books) if n is not None}
    have_nums |= {v for b in lib_books if (v := volume_held(b.get('title'), b.get('num'))) is not None}  # F3430
    for b in lib_books:
        if m_ := re.fullmatch(r"\s*(\d+)(?:\.\d+)?\s*[-–]\s*(\d+)(?:\.\d+)?\s*", str(b.get('num') or '')):
            have_nums |= {float(i) for i in range(int(m_.group(1)), int(m_.group(2)) + 1)}
    have_asins = {b.get('asin') for b in lib_books if b.get('asin')}
    have_titles = {}
    for b in lib_books:
        if b.get('title'):
            e_ = have_titles.setdefault(norm_title(b.get('title')), [False, set()])
            e_[0] |= bool(BOX_RE.search(b.get('title') or '') or '/' in (b.get('title') or ''))
            e_[1].add(num_of(b.get('num')))
    def held(t, n=None):
        nt = norm_title(t)
        if not nt: return False
        base = re.sub(r"\s+part \d+$", "", nt)  # 'To Green Angel Tower, Part 2' = the library's 'To Green Angel Tower'
        for h, (omnibus, h_nums) in have_titles.items():
            if nt == h or base == h: return True
            # a contained / prefix title only for a library book WITHOUT another number: 'Life Reset' (#1) holds no 'Life Reset: Conquest' (#5)
            if not omnibus and not (None in h_nums or n in h_nums): continue
            # contained titles count only without another NUMBER around them ('Defiance of the Fall 6' is not the library's
            # 'Defiance of the Fall'), except inside an omnibus title ('Dämonenblut / Nachtfeuer / Perlmond ... Trilogie 1-3')
            if len(nt) >= 5 and f" {nt} " in f" {h} " and (omnibus or not re.search(r"\d", h.replace(nt, '', 1))): return True
            if len(h) >= 5 and nt.startswith(h + ' ') and not re.search(r"\d", nt[len(h):]): return True  # 'Title' = Audible's 'Title: A Novel'
        return False
    by_num = {}
    for m in members:
        n = num_of(m.get('num'))
        if n is not None and (t_ := one_volume3411(m.get('title'), m.get('num'))) != m.get('title'): m = {**m, 'title': t_}  # F3411
        if n is None or (n != int(n) and not with_novellas): continue
        if BOX_RE.search(m.get('title') or '') or (EDITION_RE.search(unicodedata.normalize('NFC', m.get('title') or '')) and not lib_variant): continue
        if language and m.get('language') and str(m['language']).lower() != str(language).lower(): continue
        if n in have_nums or m.get('asin') in have_asins or held(m.get('title'), n): by_num[n] = None; continue
        rel_ = str(m.get('release') or '')[:10]
        if n in by_num and not (by_num[n] and by_num[n]['upcoming'] and rel_ and '2100' > rel_ <= today): continue
        # first listing per number (other editions are no extra gaps); a RELEASED listing replaces an announced placeholder of the same number
        rel = str(m.get('release') or '')[:10]
        announced = rel >= '2100'  # Audible's placeholder date for an announced volume without a release date
        by_num[n] = {'num': (str(int(n)) if n == int(n) else str(n)), 'title': m.get('title') or '', 'asin': m.get('asin'),
                     'release': '' if announced else rel, 'upcoming': announced or bool(rel and rel > today), **({'author': m['author']} if m.get('author') else {})}  # F2770: the volume's own author
    for q, m in parts_missing(lib_books, [m for m in members if not BOX_RE.search(m.get('title') or '') and (lib_variant or not EDITION_RE.search(unicodedata.normalize('NFC', m.get('title') or '')))], norm_title, language):  # F3431
        rel = str(m.get('release') or '')[:10]; by_num.setdefault(float(q), {'num': q, 'title': m['title'], 'asin': m.get('asin'), 'release': '' if rel >= '2100' else rel, 'upcoming': rel > today, 'part': True, **({'author': m['author']} if m.get('author') else {})})
    return [v for k, v in sorted(by_num.items()) if v]
