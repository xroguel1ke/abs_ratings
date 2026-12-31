"""F2380 - F2388, F2520 - F2522 (user 2026-12-26: 'World of Warcraft' had two books #2): the place of a book in a franchise that has several series.
F2380 the publisher's line of books ('The Well of Eternity: Blizzard Legends', '(Blizzard Legends)') is no part of a title or subtitle. F2381 a subtitle of series + number + line, in any order, is a label. F2382 the number of a sub-series
('World of Warcraft: War of the Ancients, Book 2') never stands on the umbrella ('World of Warcraft' #2). F2383 a book without a place in a counted series, which Hardcover counts in another main series of the same franchise ('Warcraft' #3),
stands there. F2384 one number on two different books of a series: the one whose number no source names loses it. F2386 the complete edition of a serial is not its part 1. F2387 the label of a sub-series counts in the series pass, too. F2388 a title is never cut down to the name of its umbrella. F2520 a book that has its place in the other series does not stand in the umbrella without a number as well. F2521 one spelling of a name in the whole franchise ('WarCraft'). F2650 - F2652 ('The Sundering:: World of Warcraft: War of the Ancients, Book 3'): doubled separators, the label of the series behind the title. Pure functions; the callers write."""
import logging, re

_W = lambda x: re.findall(r"[^\W_]+", re.sub(r"['’`]", '', str(x or '')).lower())
# a word that makes a line of books; 'edition', 'series', 'collection' alone do not ('Young Readers Edition', 'Storyland Collection')
_LINE = {'legends', 'classics', 'originals', 'original', 'press', 'library'}
_FILL = {'the', 'a', 'an', 'and', 'book', 'books', 'edition', 'editions', 'audio', 'audiobook', 'audiobooks', 'from', 'by'}
_GENERIC = {'entertainment', 'group', 'house', 'verlag', 'media', 'studios', 'publishing', 'publishers', 'random', 'recorded', 'inc', 'limited', 'company', 'productions', 'series', 'world', 'star', 'wars', 'novel', 'novels', 'stories', 'collection', 'audible'}
# lines the kept Audible products carry, some of them without a publisher
KNOWN = {'blizzard legends', 'penguin classics', 'encyclopocalypse originals', 'erato press', 'an audible original', 'audible original', 'audible originals', 'recorded books edition'}
_NO = {w: str(i) for i, w in enumerate('one two three four five six seven eight nine ten eleven twelve'.split(), 1)} | {w: str(i) for i, w in enumerate('eins zwei drei vier fünf sechs sieben acht neun zehn'.split(), 1)}
_VOL = r'(?:book|band|buch|teil|volume|vol\.?)\s*#?\s*0*(?P<q>\d{1,3}(?:\.\d+)?|' + '|'.join(_NO) + r')\b'
_LABEL = re.compile(rf'(?i)^(?P<n>[^;!?()\[\]]{{3,90}}?)\s*(?:,|:|\s[-–—]|\s)\s*{_VOL}\.?$')
_KIND = {'novel', 'roman', 'novella', 'story', 'thriller', 'mystery', 'book', 'volume', 'unabridged', 'edition', 'series', 'saga', 'trilogy', 'collection'}


def line2380(part, publisher, series=()):
    """Is this part of a title the publisher's line of books? A known one, or words of the publisher's name (four letters and more) and line words, nothing else. Never the name of the book's own series."""
    w = _W(part); s = set(w)
    if not w or any(_W(n) == w for n in series): return False
    own = {x for x in _W(publisher) if len(x) >= 4} - _LINE - _FILL - _GENERIC
    return ' '.join(w) in KNOWN or bool(own & s) and bool(_LINE & s) and s <= own | _LINE | _FILL


def cut2380(text, publisher, series=()):
    """F2380: a line of books at the end (behind ':' or a dash, or in brackets) or a text that is nothing else -> the text without it."""
    t = re.sub(r'\s+', ' ', str(text or '')).strip()
    if line2380(t, publisher, series): return ''
    while m := re.match(r'^(.*\S)\s*\(([^()]+)\)$', t) or re.match(r'^(.*\S)\s*(?::|\s[-–—])\s+([^:]+?)$', t):
        if not line2380(m[2], publisher, series): break
        t = m[1].rstrip(' ,:–—-')
    return t


def label2381(text, publisher='', series=()):
    """-> (series name, number) of a text that is only series + number + line ('World of Warcraft: War of the Ancients, Book One', 'Book 2: <series>'), else None."""
    t = cut2380(text, publisher, series); m = _LABEL.match(t)
    if not m and (r := re.match(rf'(?i)^{_VOL}\s*(?::|,|\s[-–—]|\s(?:of|in|von|der)(?:\s+the)?)\s+(?P<n>[^;!?()\[\]]{{3,90}})$', t)): m = r
    if not m: return None
    n = cut2380(m['n'].strip(' ,:–—-'), publisher, series)
    return (n, _NO.get(m['q'].lower(), m['q'])) if n and not set(_W(n)) <= _KIND | _FILL else None


def inside(small, big):
    """The words of small stand in a row in big, which has more ('Warcraft' in 'World of Warcraft'). -> big's spelling of them, or ''"""
    a, b = _W(small), [m for m in re.finditer(r"[^\W_]+(?:['’][^\W_]+)*", str(big or ''))]; w = [''.join(_W(m[0])) for m in b]
    if a[:1] == ['the']: a = a[1:]
    if not a or len(a) >= len([x for x in w if x != 'the']): return ''
    return next((big[b[i].start():b[i + len(a) - 1].end()] for i in range(len(w) - len(a) + 1) if w[i:i + len(a)] == a), '')


def seps2650(text):
    """F2650 ('The Sundering:: World of Warcraft: War of the Ancients, Book 3'): two separators in a row, one at the start or the end and empty brackets are what an importer left of an empty field. One separator stays. 'std::vector' has no space beside it and stays."""
    t = s = re.sub(r'\s+', ' ', str(text or '')).strip()
    t = re.sub(r'\s*(?:\(\s*\)|\[\s*\])', '', t)
    t = re.sub(r'\s*:(?:\s*:)+\s+|\s+:(?:\s*:)+\s*|\s*:\s+[-–—]+\s+|\s+[-–—]+\s*:\s+|\s*,\s*:\s+|\s*:\s*,\s+', ': ', t); t = re.sub(r'\s[-–—]+(?:\s+[-–—]+)+\s', ' - ', t); t = re.sub(r',(?:\s*,)+\s*', ', ', t)
    t = re.sub(r'^(?:[:,–—-]\s+)+|(?:\s*[:,]|\s+[-–—])+$', '', t).strip()
    return t if t and re.search(r'\w', t) else s


def brand2651(name):
    """A franchise by name ('Warhammer 40,000', 'Star Wars'), whether a series here is called so or not."""
    Q = __import__('abs_series'); return Q._ser_key810(name) in {Q._ser_key810(x) for x in Q._FRANCH810} or bool((Q.franchise_series692(name) or ('',))[0] == 'umbrella')


def tail2651(title, series, publisher='', known=lambda n: False):
    """F2651: a title that carries the label of its series behind it, '<title>: <series>, Book N' or '<title>: <umbrella>: <sub-series>, Book N' -> (title, series as named there, N, umbrella or ''), else None. The label counts when the book has that series,
    its umbrella or its sub-series, or the library knows the name; 'Churchill: The Life, Volume 2' is no label. What stands before it must be a name of its own, not the umbrella ('World of Warcraft: War of the Ancients, Book 3') and not another volume."""
    t = seps2650(title); names = [n for n, _ in series]
    for m in re.finditer(r'\s*:\s+|\s[-–—]\s+', t):
        h, l = cut2380(t[:m.start()].strip(), publisher, names), label2381(t[m.end():], publisher, names)
        if not l: continue
        u = re.match(r'^([^:]{3,40}?)\s*:\s+(\S[^:]{2,60})$', l[0]); own = [_W(n) for n in names]; w = _W(l[0])
        if not (w in own or known(l[0]) or u and (_W(u[1]) in own or _W(u[2]) in own and (known(u[1]) or brand2651(u[1])))): continue  # 'Rexus: Side Quest: The Completionist Chronicles, Book 3': 'Side Quest' belongs to the title, the next colon is the one
        a = _W(h)
        if not a or a in own or a == w or u and a in (_W(u[1]), _W(u[2])) or known(h) or brand2651(h) or label2381(h, publisher, names) or _NOTITLE.search(h) or set(a) <= _KIND | _FILL or __import__('abs_series').only_place3510(h): return None  # F3523
        return h, l[0], l[1], u[1] if u else ''
    return None


def place2652(series, tail, aud_series, hc, known=lambda n: False):
    """F2652: the label in the title names the sub-series and its number; a file tag or folder that gives the same number to the umbrella ('World of Warcraft' #3, which is Tides of Darkness) loses. Not when Audible names a series of its own or Hardcover has a place in the
    umbrella ('Exile' = Legend of Drizzt #2). A row without a number moves only to a sub-series this library has. Another number is another count: it stays. -> the new rows or None"""
    h, name, q, u = tail; rows = list(series)
    if any(aud_series or ()): return None
    if not rows: return [(name, q)] if known(name) else None
    if any(_W(n) == _W(name) for n, _ in rows): return [(n, q if _W(n) == _W(name) and not number(x) else x) for n, x in rows]
    if not u: return None
    hn, hq = (list(hc or ()) + [None, None])[:2]; core = lambda s: [w for w in _W(s) if w not in ('the', 'trilogy', 'series', 'saga')]
    if any(core(n) == core(name.split(': ', 1)[-1]) for n, _ in rows): return None  # 'Exile': 'Legend of Drizzt' #2 and 'The Dark Elf Trilogy' #2 stand side by side
    i = next((i for i, (n, x) in enumerate(rows) if _W(n) == _W(u) and (number(x) == q or not number(x) and known(name))), None)
    if i is None or hn and core(hn) == core(u) and number(hq): return None
    return [*rows[:i], (name, q), *rows[i + 1:]]


def number(q):
    q = str(q if q is not None else '').strip(); return re.sub(r'\.0+$', '', q) if re.fullmatch(r'\d+(?:\.\d+)?', q) else q


def sub2382(series, title, aud, publisher, hc, clash=lambda n, q: False, stands=()):
    """F2382: the book's series row is '<umbrella>' #n, or it has none, and Audible - which names no series - labels it '<umbrella>: <sub-series>, Book n' in title or subtitle. aud: Audible's (title, subtitle, [series]); hc: Hardcover's
    [name, number] or None. The umbrella keeps the number when Hardcover counts the book there with it ('Exile' = Legend of Drizzt #2, labelled 'Legend of Drizzt: Dark Elf Trilogy, Book 2'). It needs a proof: Hardcover's own sub-series with this
    number, or the row carries this number and another book here has the umbrella's place (clash). Review: a row without a number is no fault - 'Siege of Darkness' (label 'Legacy of the Drow, Book 3', here without a number) would have left 'Legend of Drizzt' only
    because 'Sojourn' is its #3. stands: the folder's, Hardcover's and the present title - 'World of Warcraft: War of the Ancients - Book Three' + 'The Sundering' is turned round only when one of them is the subtitle
    (of 50 such products of the kept 277,760 this one is right, the others are 'Doctor Who: Tenth Doctor Novels Volume 5' + '10th Doctor Novels'). -> (new series rows, title or None)"""
    at, as_, ser_ = aud
    if any(ser_ or ()): return None
    names = [n for n, _ in series]; new_t = None; l = label2381(as_, publisher, names)
    if not l and (l := label2381(at, publisher, names)):
        s = cut2380(as_, publisher, names)  # 'World of Warcraft: War of the Ancients - Book Three' + 'The Sundering': the subtitle is the title
        if not s or label2381(s, publisher, names) or not any(_W(cut2380(x, publisher, names)) == _W(s) for x in stands): return None
        new_t = s
    if not l or not (m := re.match(r'^([^:]{3,40}?)\s*:\s+(\S[^:]{2,60})$', l[0])): return None
    name, q = f'{m[1]}: {m[2]}', l[1]
    if _W(m[2]) == _W(new_t or title): return None
    same = [(n, x) for n, x in series if _W(n) == _W(name)]
    if same: return ([(n, q if _W(n) == _W(name) and not number(x) else x) for n, x in series], new_t) if new_t and all(number(x) in ('', q) for _, x in same) else None
    if new_t and not series: return [(name, q)], new_t
    if len(series) != 1: return None
    n, x = series[0]
    if _W(n) != _W(m[1]) or number(x) not in ('', q): return None
    hn, hq = (list(hc or ()) + [None, None])[:2]
    core = lambda s: [w for w in _W(s) if w not in ('the', 'trilogy', 'series', 'saga')]
    if hn and core(hn) == core(n) and number(hq): return None  # Hardcover has a place in the umbrella itself ('the legend of drizzt')
    if not new_t and not (hn and core(hn) and core(hn) in (core(m[2]), core(name)) and number(hq) == q) and not (number(x) == q and clash(n, q)): return None
    return [(name, q)], new_t


def judge(title, subtitle, series, publisher, aud=None, hc=None, clash=lambda n, q: False, stands=(), label=True, known=lambda n: False):
    """All rules of one book -> {field: new value}. aud: Audible's (title, subtitle, [series names]) of exactly this product, or None. label False: a subtitle that is only series + number stays (a book you have long seen with it, F2288) unless the publisher's
    line stands in it or its series changes here."""
    up, t, s, ser = {}, str(title or ''), str(subtitle or ''), list(series); pub = publisher
    if (x := seps2650(t)) != re.sub(r'\s+', ' ', t).strip(): t = up['title'] = x
    if (x := seps2650(s)) != re.sub(r'\s+', ' ', s).strip(): s = up['subtitle'] = x
    tail = tail2651(t, ser, pub, known); stands = [*stands, *(y[0] for x in [t, *stands] if (y := tail2651(x, ser, pub, known)))]
    if aud and (r := sub2382(ser, t, aud, pub, hc, clash, [t, *stands])):
        if r[0] != ser: ser = up['series'] = r[0]
        if r[1] and _W(t) != _W(r[1]) and (label2381(t, pub) or _W(t) in [_W(aud[0]), *(_W(x) for a, _ in r[0] for x in (a, a.rsplit(': ', 1)[-1]))]): t = up['title'] = r[1]
    if tail:  # F2651, F2652
        if 'series' not in up and (r := place2652(ser, tail, aud and aud[2], hc, known)) and r != ser: ser = up['series'] = r
        if not up.get('series') and any(_W(a) == _W(tail[1]) and number(b) not in ('', tail[2]) for a, b in ser): tail = None  # its own series, another number: one of the two is wrong
        elif _W(t) != _W(tail[0]): t = up['title'] = tail[0]
    names = [n for n, _ in ser]; n = cut2380(t, pub, names)
    if n and n != t and re.sub(r'\s+', ' ', t).strip() != n: t = up['title'] = n
    c = cut2380(s, pub, names); l = label2381(s, pub, names)
    if s and (_W(c) == _W(t) or c != re.sub(r'\s+', ' ', s).strip() and (any(_W(c) == _W(a) for a, _ in ser) or set(_W(c)) <= set(_W(t))) or l and (label or 'series' in up or c != re.sub(r'\s+', ' ', s).strip()) and any(_W(l[0]) == _W(a) and number(b) == l[1] for a, b in ser)): c = ''
    if c != re.sub(r'\s+', ' ', s).strip(): up['subtitle'] = c
    return up


_TAILW = {'chronicles', 'chronicle', 'saga', 'series', 'trilogy', 'cycle', 'duology', 'quartet', 'universe', 'novels', 'novel', 'books', 'book', 'sequence', 'collection', 'the', 'of', 'a', 'and'}

# behind a title: a volume, a pack, the kind of book, an edition - no name of its own ('Azarinth Healer: Book One', 'Dungeon Crawler Carl: A LitRPG Adventure')
_NOTITLE = re.compile(rf"(?i)^\W*{_VOL}\W*$|^\W*(?:arc|season|staffel|folge|nr\.?|#)?\s*[\divxlc]+\W*$|\b(?:publisher['’]?s pack|box ?set|omnibus|edition|ausgabe|unabridged|ungekürzt\w*|hörbuch|audiobook)\b|\b(?:novel|novella|novelle|roman|litrpg|gamelit|isekai|series|saga|trilogy)\W*$|^(?:an?|eine?) (?:[\w'’-]+ ){{0,4}}(?:novel|roman|thriller|krimi|mystery|litrpg|adventure|story|romance|romantasy|fantasy|memoir)\b")


def bare2388(head, rest, aud_title, here, alone, franchise=lambda n: False):
    """F2388 ('World of Warcraft: Dawn of the Aspects' with the series 'Dawn of the Aspects' #1 -> 'World of Warcraft'): would the title keep only the name of a series, although something of its own stands behind it? head, rest: the two halves of the
    title. Audible's title being the head alone says the head is the title ('Legend: Drenai', 'Skyward: Cytoverse'), and so does a rest that only repeats it ('Red Rising: Red Rising Saga'). here(name): another book of this author here stands in a series of this
    name; alone(): the head is the book's own series ('The Time Traveler's Guides', one volume here), or the rest is called like it and no other book here stands in it - an umbrella this library does not know yet; Audible must have the whole title. -> True: do not cut"""
    w = _W(f'{head} {rest}')
    more = {x for x in set(_W(rest)) - set(_W(head)) - _TAILW if not (x.isdigit() and set(_W(rest)) & set(_W(head)) - _TAILW)}  # 'What If?: What If?, Book 1'
    if _W(aud_title) == _W(head) or not more or _NOTITLE.search(str(rest)) or _LABEL.match(str(rest)): return False
    return bool(franchise(head) or here(head) or _W(aud_title)[-len(w):] == w and alone())


_ROM = {x: i for i, x in enumerate('i ii iii iv v vi vii viii ix x xi xii xiii xiv xv xvi'.split(), 1)}


def parts2386(chapters):
    """-> how many parts the chapter list names ('Part I' ... 'Part V', in this order, each once), 0 when it is no such row."""
    got = []
    for c in chapters or ():
        if m := re.match(r'(?i)^(?:part|teil)\s+(\d{1,2}|[ivx]+|' + '|'.join(_NO) + r')(?=$|\s*[:.–—-])', str((c.get('title') if isinstance(c, dict) else c) or '').strip()):
            q = m[1].lower(); got.append(int(q) if q.isdigit() else int(_NO.get(q) or _ROM.get(q) or 0))
    return len(got) if got and got == list(range(1, len(got) + 1)) else 0


def complete2386(title, series, aud, hc, sn, umbrella, chapters=lambda: ()):
    """F2386 ('World of Warcraft: Dawn of the Aspects', 842 min: Hardcover counts it as 'Dawn of the Aspects' #1, a serial in five parts; this recording has 'Part I' to 'Part V'): the complete edition is not the serial's part 1, it stands in the umbrella,
    without a number. All of it is needed: the title is '<umbrella>: <serial>' with an umbrella the library has (umbrella(name) -> its spelling here), the only series is the serial #1 and that is Hardcover's as well, Audible names no series, and the chapters
    name as many parts as Hardcover counts main volumes, four and more. Many a novel in three parts opens a trilogy of its name ('The Hunger Games', 'The Poppy War'). chapters(): asked last. -> (umbrella, title) or None"""
    if len(series) != 1 or aud or number(series[0][1]) != '1' or not hc or number(hc[1]) != '1' or _W(hc[0]) != _W(series[0][0]) or (sn or 0) < 4: return None
    if not (m := re.match(r'^([^:]{3,40}?)\s*:\s+(\S.*)$', str(title or ''))) or _W(m[2]) != _W(series[0][0]) or not (u := umbrella(m[1])): return None
    return (u, m[2]) if parts2386(chapters()) == sn else None


def leftover2520(ser, hc, au, same, closed, counted):
    """F2520 ('Day of the Dragon': 'World of Warcraft' without a number AND 'WarCraft' #1): two series, one without a number, the other with the very number Hardcover has for this book in it, one name inside the other: the one without is only what a shop
    calls the franchise. counted(name): five works here have Hardcover's number of that very series, so it is counted and this book has no place in it ('Star Wars' is closed(), 'The Cosmere' names no part; Discworld and Drizzt have numbers in both).
    -> the name that goes, or ''"""
    if len(ser) != 2 or not hc or not hc[0]: return ''
    for (n, q), (s, p) in (ser, ser[::-1]):
        if number(q) or not re.fullmatch(r'[1-9]\d*', number(p)) or number(hc[1]) != number(p) or not same(hc[0], s) or same(n, s): continue
        if not (inside(s, n) or inside(n, s)) or closed(n) or closed(s) or any(b and same(a, n) for a, b in au): continue
        if counted(n): return n
    return ''


def spelled2521(groups):
    """F2521 ('WarCraft', as Audible spells one volume, beside 'World of Warcraft', 'Warcraft: The Official Movie'): the capitals inside a word of a series name against the names here that contain it. groups: {name in small letters: [(name, {surnames})]}.
    Two longer names and more books than the series itself has, one spelling in all of them, a shared author; only 'WarCraft' -> 'Warcraft', never the other way ('LitRPG' stays when nobody writes it otherwise). -> {name in small letters: new name}"""
    out = {}
    for k, rows in groups.items():
        odd = sorted({n for n, _ in rows if re.search(r'[a-zß-ÿ][A-Z]', n)}); au = set().union(*(a for _, a in rows))
        for n in odd:
            seen, names, books = set(), set(), 0
            for k2, rows2 in groups.items():
                if k2 == k or k not in k2: continue
                for b, a in rows2:
                    if a & au and (s := inside(n, b)) and s.lower() == k: seen.add(s); names.add(k2); books += 1
            if len(seen) != 1 or len(names) < 2 or books <= len(rows): continue
            new = seen.pop(); x, y = n.split(), new.split()
            if new != n and len(x) == len(y) and all(p == q or re.search(r'[a-zß-ÿ][A-Z]', p) and q == p.capitalize() for p, q in zip(x, y)): out[k] = new
    return out


# F2800, F2845 (owner 2026-12-27: "Ja soll es", then 'The Circle Opens'): every row whose original name has 'The' gets it, nobody is asked any more
_ART2800 = re.compile(r'(?i)^(?:the|an?|der|die|das|le|la|les|el|los|las)\s')


def article2800(rows):
    """F2800 (owner 2026-12-27): 'The' in front of a series name when it is part of the original name ('The Kingkiller Chronicle'). rows: [{'n': name, 't': title, 'hc': names Hardcover gives the volume's series, 'dirs': folders of the book, 'en': English, 'sn': main volumes Hardcover counts in its own row of the volume, 'aud': Audible's names of the row, 'au': authors, 'rt': title of Hardcover's record}] of one row.
    Proof: Hardcover writes it with 'The' for two works here and never without; or Hardcover says nothing of this row and nine of ten books (three and more) lie in a folder with it (The Rising of the Shield Hero). That Audible has no 'The' proves
    nothing, it drops the article nearly everywhere. F2845 ('Circle Opens', only 'Magic Steps' stands here): one work is enough when Hardcover's own row of it has 'The' and two main volumes or more; its record of the book is by this author, it was matched so.
    Or a second witness has it: Audible ('The Light of Terra'), or a title here ('The Once and Future King').
    -> (new name or '', the proof)"""
    n = rows[0]['n'] if rows else ''; low = lambda s: re.sub(r'\s+', ' ', str(s or '')).strip().lower(); the = 'the ' + low(n)
    if not n or _ART2800.match(n) or not all(r['en'] for r in rows): return '', ''
    works = lambda x: {low(r['t']) for r in rows if x in {low(h) for h in r['hc']}}; yes, no = works(the), works(low(n)); new = 'The ' + n
    if len(yes) >= 2 and not no: return new, f"Hardcover {len(yes)} of {len(yes)}"
    au = [{low(a) for a in r.get('au') or ()} for r in rows]; mine = set().union(*[a for a, r in zip(au, rows) if the in {low(h) for h in r['hc']}])
    if yes and not no and any(a and not a & mine for a in au): return '', 'Hardcover 1 work, another author in the row'  # one work speaks for its own author only
    if len(yes) == 1 and not no and not any(the in {low(h) for h in r['hc']} and (not r.get('rt') or re.sub(r'\W+', '', low(r['rt'])) == re.sub(r'\W+', '', low(r['t']))) for r in rows): return '', 'Hardcover 1 work, its record has another title'
    if yes and not no and (v := max((r.get('sn') or 0) for r in rows if the in {low(h) for h in r['hc']})) >= 2: return new, f'Hardcover 1 work, its row has {v} volumes'
    if yes and not no and any(the in {low(a) for a in r.get('aud') or ()} for r in rows): return new, 'Hardcover 1 work, Audible as well'
    if yes and not no and (t := next((r['t'] for r in rows if (low(r['t']) + ' ').startswith(the + ' ') or re.match(re.escape(the) + r'\W', low(r['t']))), '')): return new, f"Hardcover 1 work, the title '{t}'"
    if yes or no: return '', f"Hardcover {len(yes)} with, {len(no)} without"
    lies = sum(the in {low(d) for d in r['dirs']} for r in rows)
    return (new, f'folder {lies} of {len(rows)}') if len(rows) >= 3 and lies * 10 >= len(rows) * 9 else ('', '')


# F2912: 'The' of the original name belongs to 'Series', which is left out here: Shannon Mayer's 'The Elemental Series' (her site, Amazon, Audible's subtitle of 'Recurve'; Audible's and GraphicAudio's row is 'Elemental').
# Hardcover's 'The Elemental' only lost its end. No rule can tell that from 'The Culture': only what was looked up stands here. {name in small letters: (the right name, author)}
# F3240 (owner 2026-12-28): and the names the owner decided: with 'The' only 'The Rithmatist', the other three stay without it. No source and no later rule turns them round.
NO_THE2912 = {'elemental': ('Elemental', 'Shannon Mayer'), 'rithmatist': ('The Rithmatist', 'Brandon Sanderson'), 'book of the ice': ('Book of the Ice', 'Mark Lawrence'), 'inheritance trilogy': ('Inheritance Trilogy', 'N.K. Jemisin'),
              'sarantine mosaic': ('Sarantine Mosaic', 'Guy Gavriel Kay')}


def fixed3240(name, authors):
    """The fixed name of a series by this author, else ''. authors: names; 'N. K. Jemisin' = 'N.K. Jemisin'. Paolini's 'Inheritance Trilogy' is not Jemisin's."""
    x = NO_THE2912.get(re.sub(r'^the ', '', re.sub(r'\s+', ' ', str(name or '')).strip().lower())); k = lambda s: re.sub(r'[\W_]+', '', str(s or '')).lower()
    return x[0] if x and k(x[1]) in {k(a) for a in authors or ()} else ''


def series3240(series, authors):
    """A series list as it is about to be written, with the fixed names; a book in both forms stands in the row once, with its number. The same object when nothing is to change."""
    if not any(isinstance(x, dict) and (n := fixed3240(x.get('name'), authors)) and n != x.get('name') for x in series or ()): return series
    out = {}
    for x in series:
        n = fixed3240(x.get('name'), authors) or x.get('name')
        if n not in out or not out[n].get('sequence') and x.get('sequence'): out[n] = dict(x, name=n)
    return list(out.values())


def articles2800(A, E, g, clean):
    """The rows of series_spelling788 (g: {name in small letters: rows}, clean: the names other rules want) that get their 'The' -> {name in small letters: new name}. Never one you set, joined or locked."""
    aud_ = lambda k: [n for n, _ in E.audible_entries905(([*((A.RESULTS.get(k) or {}).get('compare') or {}).get('Reihe', ()), '', '', ''])[1])]; out = {}; hc_ = lambda k: [n for n, _ in E.audible_entries905(([*((A.RESULTS.get(k) or {}).get('compare') or {}).get('Reihe', ()), '', '', ''])[2])] + [x for x in [(A.hc_facts(k).get('sp') or [None])[0]] if x]
    who_ = lambda m: {a.strip().lower() for a in str(m.get('authorName') or '').split(',') if a.strip()} or {str(a.get('name') or '').lower() for a in m.get('authors') or []}
    by_ = {f"{r[2]}_{r[3]['id']}": who_(r[4]) for rows in g.values() for r in rows}; bare = {}  # F2845: the rows Hardcover's records name, of all books here; F2911: {row: its authors} - Jeff Wheeler's 'Harbinger' says nothing about Jennifer L. Armentrout's
    for k in list(A.HC_CACHE):
        if n_ := str((A.hc_facts(k).get('sp') or [None])[0] or '').strip().lower(): bare.setdefault(n_, set()).update(by_.get(k) or {''})
    for k, rows in g.items():
        fix_ = {fixed3240(clean.get(k) or k, who_(r[4])) for r in rows}  # 'The Rithmatist Series' -> 'Rithmatist' (clean) -> its fixed name, in one run
        if fix_ - {''} and '' in fix_: continue  # two writers of one name
        if x_ := next(iter(fix_ - {''}), ''):
            if any(r[0] != x_ for r in rows) and not any(r[5] or 'series' in (A.MANUAL_FIELDS.get(f"{r[2]}_{r[3]['id']}") or {}) for r in rows): out[k] = x_; logging.info(f"   📚 '{rows[0][0]}' is '{x_}' ({len(rows)} books, fixed name)")
            continue
        base = clean.get(k) if re.fullmatch(rf"(?i)(?:the )?{re.escape(str(clean.get(k) or '-'))} series", rows[0][0]) else ''  # F2875 ('The Harbinger Series' -> 'Harbinger' -> 'The Harbinger' in two runs): at once
        if clean.get(k) and not base or _ART2800.match(base or k) or any(r[5] or 'series' in (A.MANUAL_FIELDS.get(f"{r[2]}_{r[3]['id']}") or {}) for r in rows) or rows[0][0] in A.USER_ALIAS870.values(): continue
        new, why = article2800([{'n': base or r[0], 't': r[4].get('title'), 'hc': hc_(f"{r[2]}_{r[3]['id']}"), 'dirs': str(r[3].get('path') or '').split('/')[1:-1], 'en': E.lang_of(r[4].get('language')) in ('english', ''), 'sn': A.hc_facts(f"{r[2]}_{r[3]['id']}").get('sn'), 'aud': aud_(f"{r[2]}_{r[3]['id']}"), 'rt': A.hc_facts(f"{r[2]}_{r[3]['id']}").get('t'), 'au': re.split(r',\s*', str(r[4].get('authorName') or '')) if r[4].get('authorName') else [a.get('name') for a in r[4].get('authors') or []]} for r in rows])
        if new and why.startswith('Hardcover 1 work') and (o_ := bare.get((base or k).lower())) and ('' in o_ or o_ & set().union(*[who_(r[4]) for r in rows])): continue  # Hardcover has the row without it as well
        if not new or any(x.lower() == k for r in rows for x in A.user_series901(f"{r[2]}_{r[3]['id']}")): continue
        out[k] = new; logging.info(f"   📚 '{rows[0][0]}' is '{new}' ({len(rows)} books, {why})")
    return out


def held2801(aliases, name):
    """F2801: the library's name is this one, with its 'The' (series_aliases.json leads from the name without it): no rule may take the article off again."""
    n = str(name or ''); return n[:4].lower() == 'the ' and any(isinstance(al, dict) and str(al.get(n[4:]) or '').lower() == n.lower() for al in (aliases or {}).values())


def places2383(rows, same, closed, taken_by=lambda k, n, q: False):
    """F2383 / F2384 over the whole stock. rows: {'k': book, 'lib', 'w': its work (title, author), 'ser': [(name, number)], 'au': Audible's series, 'hc': Hardcover's (name, number), 'sn': main volumes Hardcover counts there, 'free': may be written, 'fo': the folder's number, 'la': its language}.
    same(a, b): one series under two names; closed(name): a franchise without a count ('Star Wars': nothing is moved there); taken_by(k, name, number): a step of ours or you wrote this number.
    F2383: five volumes and more of the series here have Hardcover's number of this very series, so it is counted like Hardcover; a book Hardcover files elsewhere has no place in it. Elsewhere = one whole number of a series whose name is a part of this
    one's ('Warcraft' in 'World of Warcraft'), proven as a series: three main volumes and more there, or two different works here with two numbers of it. 'Exploring Azeroth' #1 names no part and stays. -> {book: [(name, number)]}, {book: reason}"""
    out, why, by, there, held = {}, {}, {}, {}, {}
    for r in rows:
        hn, hq = r['hc'] or (None, ''); hq = number(hq)
        if hn and re.fullmatch(r'[1-9]\d*', hq): there.setdefault(' '.join(_W(hn)), {}).setdefault(hq, set()).add(r['w'])
        for n, q in r['ser']:
            by.setdefault((r['lib'], ' '.join(_W(n))), []).append(r)
            if number(q): held.setdefault((r['lib'], ' '.join(_W(n)), number(q)), []).append(r)
    spelled = {' '.join(_W(n)): n for r in rows for n, _ in r['ser']}
    ours = lambda r, n: next((number(b) for a, b in [r['hc'] or ('', '')] if a and number(b) and same(a, n)), '')
    counted = lambda r, n: len({x['w'] for x in by.get((r['lib'], ' '.join(_W(n))), ()) if x is not r and (o := ours(x, n)) and any(same(a, n) and number(b) == o for a, b in x['ser'])}) >= 5
    for r in rows:  # F2520
        if r['free'] and len(r['ser']) == 2 and (n := leftover2520(r['ser'], r['hc'], r['au'], same, closed, lambda n_: counted(r, n_))):
            out[r['k']] = [x for x in r['ser'] if x[0] != n]; why[r['k']] = f"its place is there, '{n}' has none for it"
    for r in rows:
        if not r['free'] or len(r['ser']) != 1 or not r['hc'] or not r['hc'][0]: continue
        (n, q), (hn, hq) = r['ser'][0], r['hc']; q, hq, name = number(q), number(hq), inside(hn, n)
        if not name or closed(n) or same(hn, n) or not re.fullmatch(r'[1-9]\d*', hq) or any(b and same(a, n) for a, b in r['au']) or q and (r.get('fo') == q or taken_by(r['k'], n, q)): continue
        if not counted(r, n): continue
        t = there.get(' '.join(_W(hn))) or {}; works = {w for v in t.values() for w in v}
        if not ((r.get('sn') or 0) >= 3 or len(t) >= 2 and len(works) >= 2) or len(t.get(hq) or ()) > 1: continue  # two works on this number at Hardcover: no counted series
        name = spelled.get(' '.join(_W(hn)), name)
        if any(x['w'] != r['w'] for x in held.get((r['lib'], ' '.join(_W(name)), hq), ())): continue
        out[r['k']] = [(name, hq)]; why[r['k']] = f"Hardcover counts it there, '{n}' has no place for it"
    for (lib, _, q), v in held.items():  # F2384
        if len({x['w'] for x in v}) < 2: continue
        for r in v:
            n = next(a for a, b in r['ser'] if number(b) == q and ' '.join(_W(a)) == _); says = lambda x: any(number(b) == q and same(a, n) for a, b in [*x['au'], *([x['hc']] if x['hc'] and x['hc'][0] else [])])
            if r.get('la') != 'English': continue  # review: as in series_cleanup: 'Harry Potter und der Stein der Weisen' beside 'Harry Potter and the Philosopher's Stone', a German volume in two parts: one number on two titles is right
            if r['k'] in out or not r['free'] or closed(n) or says(r) or not any(x['w'] != r['w'] and x.get('la') == 'English' and says(x) for x in v) or r.get('fo') == q or taken_by(r['k'], n, q): continue
            out[r['k']] = [(a, '' if (a, number(b)) == (n, q) else b) for a, b in r['ser']]; why[r['k']] = f"'{n}' #{q} is another book, no source gives this one the number"
    return out, why
