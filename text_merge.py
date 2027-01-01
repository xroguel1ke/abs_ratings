"""F3625 (owner 2027-01-01): a list found with the text of the e-book (text_chapters) gives the TIMES. The entries and names the book has - parts, prologue, epilogue, credits, 'I: An Unexpected Party' - stay:
ten books would have lost some ('Mariel of Redwall': three books and the epigraph; 'The Hobbit': every name). merge() lays the two lists beside each other; what cannot be put together safely changes nothing.
proven() is the second proof for marks the chain only heard: the chapters have the lengths Audible gives them, and one end of the list sits where Audible's does (a shifted list keeps its lengths)."""
import bisect, re, statistics

LONE = 0.3   # F3632: part of the numbered entries of a list that may have no mark in the text. On 2027-01-01 five of 132 lists stood above 10 %, all CD tracks, with 65 to 93 %
NEAR, LOST, PART_GAP = 15.0, 30.0, 90.0   # s: beside an old mark; further off than its neighbours say: this mark is wrong; an entry this close to the next one moves with it
RE_OPEN = re.compile(r'(?i)^\W*(?:opening(?: credits)?|intro(?:duction by the publisher)?|vorspann|anfang)\W*$|:\s*intro\W*$')
RE_END = re.compile(r'(?i)^\W*(?:(?:end|closing)?\s*credits?|outro\b.*|abspann|end)\W*$')
RE_SECTION = re.compile(r'(?i)^\W*(?:book|part|volume|buch|teil|band)\b')
RE_AD = re.compile(r'(?i)^\W*(?:other titles|(?:also|more|other books|books) (?:by|from)\b|(?:a )?(?:sneak )?(?:preview|excerpt)\b|read (?:on|more)\b|newsletter|.*\btimeline\W*$|the essential legends collection|about the book|leseprobe|weitere (?:titel|b[üu]cher))')   # pages of the e-book
RE_PIECE = re.compile(r'(?i)^\W*(?:track|titel|cd|disc|disk|file|datei|section)\s*\d+\W*$|^(?=\S{15})\S*(?:part|teil|cd)\d+$')   # of a download
def ad(t):
    import chapter_titles as CT
    return bool(RE_AD.match(flat(t)) or CT.RE_PAGE.match(flat(t)))
start = lambda c: float(c.get('start') or 0)
flat = lambda t: re.sub(r'\s+', ' ', str(t or '')).strip()
word = lambda t: re.sub(r'[\W_]+', '', str(t or '').casefold())


def number(t):
    """The chapter number of a title, None for parts and names."""
    import text_chapters as TC
    import ebook_content as EC
    if RE_SECTION.match(flat(t)): return None
    n = TC.numbers([t]); return n[0] if n else EC.chapter_number(flat(t))


def kinds(chs):
    """[(kind, value)]: 'open', 'end', 'part', 'no' (a chapter number), 'name'; 'mark' = a piece of a download, its name says nothing."""
    import chapter_audio as CA, chapter_titles as CT
    junk, out = bool(len(chs) > 2 and CA.numbered_parts(chs) and sum(bool(re.match(r'(?i)\W*(?:chapter|kapitel|chapitre)\b|\W*\d{1,3}\W*$', flat(c.get('title')))) for c in chs) < len(chs) / 2), []
    for i, c in enumerate(chs):
        t = flat(c.get('title'))
        if RE_OPEN.search(t): k = ('open', '')
        elif RE_END.match(t): k = ('end', '')
        elif junk or CT.RE_PIECE.search(t) or CT.RE_FILE.search(t) or RE_PIECE.match(t) or re.fullmatch(r'0\d+', t) or not t: k = ('mark', '')
        elif RE_SECTION.match(t): k = ('part', word(t))
        elif (n := number(t)) is not None: k = ('no', n)
        else: k = ('name', word(t))
        out.append(k)
    return out


def ident(t):
    """F3630: what an entry is, however it is written: ('no', 1) for 'Chapter One', 'One: Dark Matters' and 'Into the Void - Chapter 1', ('part', 1) for 'Part I' and 'Part One', 'prologue', 'epilogue'; None for a name."""
    import text_chapters as TC, ebook_content as EC
    t = re.sub(r'(?i)^.{2,80}?\s[-–—]\s+(?=(?:chapter|kapitel|part|teil|prologue?|epilogue?)\b)', '', flat(t)); q = lambda w: next(iter(TC.numbers(['chapter ' + w])), None)
    if m := re.match(r'(?i)^\W*(prolog|epilog)', t): return m[1].lower()
    if RE_SECTION.match(t): w = re.findall(r'\w+', t); n = q(' '.join(w[1:3])) if len(w) > 1 else None; return ('part', n) if n is not None else None
    n = number(t)
    if n is None and (m := re.match(r'^\W*([A-Za-z]+(?:[- ][A-Za-z]+)?)\s*[:.–—]\s', t)) and EC.number(re.split(r'[- ]', m[1])[0].lower()) and re.sub(r'(?i)[ivxlc]', '', m[1]): n = q(m[1].replace('-', ' '))
    return ('no', n) if n is not None else None


def mixed(chs, *lists):
    """F3632, 'Die Nornenkönigin' ('Kapitel 13' | '2 In Ketten' | 'Kapitel 25'): a number behind a greater or the same one, although none of the lists has these two neighbours; 1 begins a new part -> (number, next) or None."""
    def no(c): x = ident(c.get('title')); m = None if x else re.match(r'\d{1,3}(?=\s+\D)', flat(c.get('title'))); return x[1] if x and x[0] == 'no' else int(m[0]) if m else None
    def steps(l): n = [x for c in l or [] if (x := no(c)) is not None]; return list(zip(n, n[1:]))
    may = {s for l in lists for s in steps(l)}
    return next((s for s in steps(chs) if s[1] <= s[0] and s[1] != 1 and s not in may), None)


def twice(chs, *lists):
    """The first two entries of chs that are the same chapter, part or prologue although neither the text nor the list of the book or of Audible has it that often (each part may count anew) -> their indexes, or None."""
    from collections import Counter
    may = [Counter(ident(c.get('title')) for c in l or []) for l in lists]; seen = {}
    for i, c in enumerate(chs):
        if (k := ident(c.get('title'))) is not None: seen.setdefault(k, []).append(i)
    return next(((v[0], v[1]) for k, v in seen.items() if len(v) > max([1, *[m[k] for m in may]])), None)


def _name_of(t): return word(re.sub(r'(?i)^\W*(?:chapter|kapitel)?\s*(?:\d{1,3}|[ivxlc]+|[a-z]+(?:-[a-z]+)?)\s*[-–—:.]\s*', '', flat(t)))


def fits(a, b, x, y, dt, dur):
    """How well an old entry and a new mark go together (0: not at all)."""
    if abs(dt) > 600 + (0.1 if a[0] == b[0] == 'no' else 0.03) * dur: return 0
    if 'open' in (a[0], b[0]): return 0   # only at 0 on both sides (pair)
    if a[0] == 'no' and b[0] == 'no': return 3 if a[1] == b[1] else 0
    if a[0] == 'part' or b[0] == 'part': return 3 if a[0] == b[0] and (a[1] == b[1] or a[1].startswith(b[1]) or b[1].startswith(a[1])) else 0
    if a[0] == b[0] == 'end': return 3
    na, nb = _name_of(x), _name_of(y)
    if len(na) > 3 and len(nb) > 3 and (na == nb or na.startswith(nb) or nb.startswith(na)) or a[0] == b[0] == 'name' and (a[1].startswith(b[1]) or b[1].startswith(a[1])): return 3
    return 1 if abs(dt) <= NEAR and a[0] != 'end' and b[0] != 'end' else 0


def pair(old, new, dur, near=False):
    """{index in old: index in new}, both rising. near: by the place alone, the lists lie beside each other."""
    a, b = kinds(old), kinds(new); n, m = len(old), len(new); best = [[0.0] * (m + 1) for _ in range(n + 1)]
    def w(i, j):
        dt = start(new[j]) - start(old[i])
        if near: return 0 if abs(dt) > NEAR or a[i][0] != 'mark' and (a[i][0] == 'part') != (b[j][0] == 'part') or (a[i][0] == 'open') != (b[j][0] == 'open') and max(start(new[j]), start(old[i])) > 0 else 2 - abs(dt) / (2 * NEAR)
        if start(old[i]) == start(new[j]) == 0 and 'open' in (a[i][0], b[j][0]): return 3 if a[i][0] == b[j][0] else 0
        f = fits(a[i], b[j], old[i].get('title'), new[j].get('title'), dt, dur); return f and f - min(0.9, abs(dt) / 1000)
    W = [[w(i, j) for j in range(m)] for i in range(n)]
    for i in range(n - 1, -1, -1):
        for j in range(m - 1, -1, -1): best[i][j] = max(best[i + 1][j], best[i][j + 1], W[i][j] and W[i][j] + best[i + 1][j + 1])
    i = j = 0; out = {}
    while i < n and j < m:
        if W[i][j] and abs(best[i][j] - W[i][j] - best[i + 1][j + 1]) < 1e-9: out[i] = j; i += 1; j += 1
        elif best[i][j] == best[i + 1][j]: i += 1
        else: j += 1
    return out


def at_pause(t, sil, reach):
    """The place of our marks in the longest pause (>= 1 s) that ends within reach of t, or None."""
    got = [(e - s, max((s + e) / 2, e - 1.5)) for s, e in sil or [] if e - s >= 1.0 and s - reach <= t <= e + reach]
    return max(got)[1] if got else None


def clean(new, *lists):
    """Without the pages of the e-book nobody reads aloud ('Other Titles', 'The Star Wars Legends Novels Timeline'); they stay where the book or Audible names them, too."""
    names = {word(c.get('title')) for l in lists for c in l or []}
    return [dict(c, title='Opening') if not i and ad(c.get('title')) and word(c.get('title')) not in names else c for i, c in enumerate(new) if not i or not ad(c.get('title')) or word(c.get('title')) in names]


def misplaced(v, old, aud, sil, dur, music=False):
    """F3631 (rule of the review, measured on 158 accepted lists and their shifted copies: +-10 to 20 s 44 -> 0 let through, growing to 30 s 103 -> 1): does the list stand where it stands by the word of the file, or some seconds beside? '' or why not.
    Good when 60 % of the marks sit at pauses. Else two of its three thirds need a proof of their place, and in none of them may three more of the pauses the chain names fit at another distance of up to 30 s.
    The lists of the book and of Audible can lie beside the file themselves ('The First Stop' 8 s, 'The Last Command' 3 s): no single distance of 3 to 30 s may put 60 % of the marks, or of a third of them, at pauses and 30 points more than where they stand (music: text_chapters.heard found that very distance, 'Lies Sleeping').
    Proofs of a third: the named pauses are there, with their length, beyond chance; 60 % of the marks at pauses, twice as many as chance; half of the marks within 3 s of one of the book's own list or of Audible's."""
    import chapter_audio as CA
    rows = [c for c in v['chapters'] if start(c) > 0]; n = len(rows); ends = sorted((float(e), float(e) - float(s)) for s, e in sil or []); at = [e for e, _ in ends]; quiet = lambda xs: CA.on_pause_share([{'start': 0}, *({'start': x} for x in xs)], sil)
    if not n or not ends: return 'the file has no pauses that could say where its marks belong'
    all_ = [start(c) for c in rows]
    if quiet(all_) >= 0.6: return ''
    ps = [(e - l, e) for e, l in ends if l >= 1.0]; first = [s for s, _ in ps]
    def share_at(ts, o): return sum((k := bisect.bisect_right(first, t + o + 1.0) - 1) >= 0 and t + o <= ps[k][1] + 1.0 for t in ts) / len(ts)
    for ts in (all_, *((all_[:n // 3], all_[n // 3:2 * n // 3], all_[2 * n // 3:]) if n >= 12 else ())) if not music else ():
        far = max((share_at(ts, x / 2), -abs(x), x / 2) for x in range(-60, 61) if abs(x) >= 6)
        if far[0] >= max(0.6, share_at(ts, 0) + 0.3): return f"its marks sit at the file's pauses {far[2]:+.1f} s from where they stand: shifted"
    dense = min(0.9, 3.0 * len(ends) / dur); lists = [[start(c) for c in old or [] if start(c) > 0], [float(r[0]) for r in (aud or [None])[0] or [] if float(r[0]) > 0]]; good = 0
    def named(said, o): return sum(any(abs(l - p) <= max(0.7, 0.35 * p) for _, l in ends[bisect.bisect_left(at, s + o - 1.5):bisect.bisect_right(at, s + o + 1.5)]) for s, p in said)
    for g in range(3):
        part = rows[g * n // 3:(g + 1) * n // 3]; ts = [start(c) for c in part]; said = [(start(c), float(c['pause'])) for c in part if isinstance(c.get('pause'), (int, float)) and c['pause'] >= 1]; here, luck = named(said, 0), len(said) * dense / 2
        if (far := max(((named(said, x / 2), -abs(x), x / 2) for x in range(-60, 61) if abs(x) > 3), default=(0, 0, 0)))[0] >= here + 3: return f'{far[0]} of {len(said)} pauses of its {("first", "second", "last")[g]} third lie {far[2]:+.1f} s from where it says, {here} where it says: shifted'
        share = quiet(ts) if ts else 0
        good += here >= 3 and here >= 3 * luck + 1 or here == len(said) >= 2 and here >= 5 * luck or share >= 0.6 and share >= 2 * dense or any(l and sum(any(abs(a - b) <= 3 for b in l) for a in ts) >= 0.5 * max(1, len(ts)) for l in lists)
    return '' if good >= 2 else f'nothing says that its marks stand at the right second in {3 - good} of its three thirds'


def one_place(chs, text, dur):
    """F3643: an entry of Audible's or of the book a few seconds beside a mark of the text is the same place, the name of the text stays: 'Chapter 15' 21 s before "Author's Notes" ('A Murderous Procession'), 'End Credits' 3 s behind 'Chapter 69', which lasts 45 min ('The Aeronaut's Windlass')."""
    ks, out = kinds(chs), []; at = lambda c: any(abs(c['start'] - t) < 0.01 for t in text)
    for i, c in enumerate(chs):
        if i and not at(c):
            by = [j for j in (i - 1, i + 1) if 0 < j < len(chs) and at(chs[j]) and abs(chs[j]['start'] - c['start']) <= 25]
            if ks[i][0] == 'no' and CA_generic(c['title']) and any(ks[j][0] in ('name', 'end') for j in by) or ks[i][0] == 'end' and by and dur - c['start'] > 900: continue
        out.append(c)
    return chs if len(out) == len(chs) else [dict(c, id=i, end=out[i + 1]['start'] if i + 1 < len(out) else chs[-1]['end']) for i, c in enumerate(out)]


def CA_generic(t): import chapter_audio as CA; return bool(CA.RE_GENERIC.match(t) or CA.RE_WORD_NUMBER.match(t))


def bare(old):
    """F3631, 'Into the Void - Chapter 2': the title of the book before nearly every number is no name of a chapter -> the list without it."""
    m = [re.match(r'(?i)^(.{2,80}?)\s+[-–—]\s+((?:chapter|kapitel)\s+[\w-]+)\W*$', flat(c.get('title'))) for c in old]; pre = {x[1].lower() for x in m if x}
    return [dict(c, title=x[2]) if x else c for c, x in zip(old, m)] if len(pre) == 1 and sum(map(bool, m)) >= max(3, 0.8 * len(old)) else old


def real_of(chs, all_=False):
    """How many real chapters a list has: numbers and names; no parts, credits, advertising, and no dedication or epigraph of the first minute and a half. all_: whatever could be one."""
    return sum(k[0] == 'no' or k[0] == 'name' and (all_ or start(c) > PART_GAP) and not ad(c.get('title')) or all_ and k[0] == 'mark' for c, k in zip(chs, kinds(chs)))


def proven(new, aud, dur):
    """Audible's list of this recording says the same -> '' or why not."""
    rows = (aud or [None])[0] or []
    if len(rows) < 4: return 'the announcements were only heard, and there is no list of Audible to compare the lengths with'
    a = [{'start': float(r[0]), 'title': r[2]} for r in rows]; end = float(rows[-1][0]) + float(rows[-1][1]); to = pair(a, new, dur); ks = sorted(i for i in to if kinds([a[i]])[0][0] != 'open')
    inner = [j for j in range(len(new)) if j and kinds([new[j]])[0][0] != 'open']
    if len(ks) < max(4, 0.9 * len(inner)): return f'only {len(ks)} of {len(inner)} marks have a chapter of Audible'
    if (gone := [c['title'] for i, (c, k) in enumerate(zip(a, kinds(a))) if k[0] == 'no' and i not in to]): return f"Audible's '{gone[0]}' has no mark here"
    off = [start(new[to[i]]) - a[i]['start'] for i in ks]; same = sum(abs(y - x) <= max(5.0, 0.02 * (a[q]['start'] - a[p]['start'])) for x, y, p, q in zip(off, off[1:], ks, ks[1:]))
    if same < 0.9 * (len(off) - 1): return f"only {same} of {len(off) - 1} chapters are as long as Audible's"
    first, last = statistics.median(off[:5]), statistics.median(off[-5:]) - (dur - end)
    if abs(first) > 8 and abs(last) > 8: return f"the list lies {first:+.0f} s beside Audible's at the start and {last:+.0f} s at the end: shifted"
    return ''


def _behind(c, t, sil, dur, aud, last=0.0):
    """The place of an entry after the last mark (epilogue, appendix, credits): a clear pause where it is expected - beside the last mark's move, where it stood, as far from the end as Audible's. Credits stay where they stood when there is none. last: where the chapter before it stands now - nothing of this goes before that (F3638, 'The Traitor's Hand': the chapters moved by 820 s, the credits stayed in the middle of chapter 20)."""
    import chapter_titles as CT
    s = start(c); rows = (aud or [None])[0] or []; a = [dur - (float(rows[-1][0]) + float(rows[-1][1]) - float(r[0])) for r in rows if word(r[2]) == word(c.get('title'))][-1:]
    return next((x for e in (t, s, *a) if (x := at_pause(e, sil, 8.0)) is not None and last + 30 < x < dur - 1), s if kinds([c])[0][0] == 'end' and last + 30 < s < dur - 1 else None)


def _begin(s, sil): return at_pause(s, sil, 4.0) or s   # a list has not drifted in its first minute


def _better(t, x, ka, kb, junk):
    """The title of an old entry t beside the one of the text x."""
    import chapter_titles as CT
    if ka[0] in ('open', 'end') or kb[0] in ('open', 'end') and not junk or not junk and CT.stays(t, x): return t
    if junk or ka[0] != 'name' and not CT.real(t) and (CT.real(x) or ka[0] == 'mark' or ka[0] == kb[0] == 'no' and ka[1] != kb[1]): return x or t
    return x if len(x) > len(t) and re.match(re.escape(t) + r'\s*[:–—-]\s', x, re.I) else t   # 'Prologue' -> 'Prologue: Roont'


def _lay(old, new, sil, dur, near, aud=None):
    """The entries of old at the times of new -> (rows [(start, title)], new marks without a partner) or (None, why)."""
    import chapter_audio as CA, chapter_titles as CT
    to = pair(old, new, dur, near); ks = [i for i in sorted(to) if start(new[to[i]]) > 0]   # the first mark of the text stands at 0 whatever stands before it
    inner = [j for j in range(len(new)) if start(new[j]) > 0]
    if len(ks) < 0.85 * len(inner) or len(ks) < 2: return None, f'only {len(ks)} of {len(inner)} new marks have a partner'
    off = {i: start(new[to[i]]) - start(old[i]) for i in ks}; at, far = {}, 0
    even = sum(abs(off[b] - off[a]) <= max(60, 0.15 * (start(old[b]) - start(old[a]))) for a, b in zip(ks, ks[1:]))
    if even < 0.8 * (len(ks) - 1): return None, f'only {even} of {len(ks) - 1} chapters are about as long as in the text'   # the numbers of the two lists mean other chapters
    dense = CA.on_pause_share(new, sil) >= 0.15 or sum(e - s + 6 for s, e in sil or [] if e - s >= 1.0) < 0.01 * dur   # a pause there says something: most marks sit at one, or there are few; not in a book with music at its chapters
    for p, i in enumerate(ks):
        around = [off[x] for x in (*ks[max(0, p - 2):p], *ks[p + 1:p + 3])]; mid = statistics.median(around)
        room = LOST + max((abs(y - x) for x, y in zip(around, around[1:])), default=0)   # a steady drift is none
        if not min(around) - room <= off[i] <= max(around) + room:
            far += 1; t = at_pause(start(old[i]) + mid, sil, 3.0)
            if t is None: return None, f"'{old[i].get('title')}' would move by {off[i]:+.0f} s, its neighbours by {mid:+.0f} s"
            at[i] = t
        elif abs(off[i] - mid) > 5 and dense and max(around) - min(around) <= 5 and CA.on_pause_share([{'start': 0}, new[to[i]]], sil) < 1: at[i] = at_pause(start(old[i]) + mid, sil, 3.0) or start(new[to[i]])   # 'Ender in Exile' 23: 15 s beside its neighbours
        else: at[i] = start(new[to[i]])
    if far > max(1, 0.1 * len(ks)): return None, f'{far} of {len(ks)} marks lie elsewhere than their neighbours say'
    off = {i: at[i] - start(old[i]) for i in ks}; rows, junk, gone = [], old_marks(old), set()
    a_ = [(float(r[0]), r[2], k) for r, k in zip((aud or [None])[0] or [], kinds([{'title': r[2]} for r in (aud or [None])[0] or []]))]; here = [(start(c), start_) for c, k in zip(new, kinds(new)) if k[0] == 'no' and len(w := [x[0] for x in a_ if x[2] == k]) == 1 for start_ in w]
    def there(t): return t - next((n - a for n, a in reversed(here) if n <= t + 1), here[0][0] - here[0][1] if here else 0)   # F3630: the same place in Audible's list, as the chapter before it lies ('Queen's Hope': 440 s later)
    for i, c in enumerate(old):
        s, t = start(c), flat(c.get('title'))
        if i in at:
            rows.append((at[i], _better(t, flat(new[to[i]].get('title')), kinds([c])[0], kinds([new[to[i]]])[0], junk))); continue
        if i in to: t = _better(t, flat(new[to[i]].get('title')), kinds([c])[0], kinds([new[to[i]]])[0], junk)
        if s == 0: rows.append((0.0, flat(new[1].get('title')) if junk and len(new) > 1 and 1 not in to.values() and start(new[1]) <= PART_GAP else t)); continue   # 'The Mammoth Hunters': the first piece holds the title of the book and '1'
        if junk and i not in to and (t := next((flat(r[2]) for r in (aud or [None])[0] or [] if abs(float(r[0]) - there(s)) <= NEAR), '')) == '': rows.append(None); continue   # a piece between the chapters: Audible's name for it ('Queen's Hope - 12'), else it goes ('... - Part 38')
        p, n = max((k for k in ks if k < i), default=None), min((k for k in ks if k > i), default=None)
        if p is None and s <= PART_GAP and n is not None and start(old[n]) - s > PART_GAP: d = _begin(s, sil) - s
        elif n is None and abs(off[p]) > 5:
            if (x := _behind(c, s + off[p], sil, dur, aud, at[p])) is None:
                if kinds([c])[0][0] != 'end': return None, f"no safe place for '{t}'"
                gone.add(i); x = dur   # F3638: credits nobody knows the place of are left out
            d = x - s
        elif n is not None and start(old[n]) - s <= PART_GAP: d = off[n]
        elif p is not None and n is not None and abs(off[p] - off[n]) <= 5: d = off[p]
        elif p is not None and s - start(old[p]) <= PART_GAP: d = off[p]
        elif abs(off[n if p is None else p]) <= 5 and (p is None or n is None): d = off[n if p is None else p]
        else:
            x = at_pause(s + off[p if n is None or p is not None and s - start(old[p]) < start(old[n]) - s else n], sil, 8.0)
            if x is None: return None, f"no safe place for '{t}'"
            d = x - s
        if i not in gone and (p is not None and s + d <= at[p] or n is not None and s + d >= at[n]):   # F3638: between the same neighbours as before, or not at all
            if kinds([c])[0][0] != 'end': return None, f"no safe place for '{t}': it would leave its neighbours"
            gone.add(i); d = dur - s
        rows.append((s + d, t))
    if gone: rows = [None if i in gone else r for i, r in enumerate(rows)]
    if None in rows: return [r for r in rows if r], [j for j in range(len(new)) if j not in to.values()]
    for (i, c), (a, t), (b, _) in zip(enumerate(old), rows, [*rows[1:], (dur, '')]):   # 'Childhood's End': the foreword of 159 s is not in this file, ten seconds of it would be left
        was = (start(old[i + 1]) if i + 1 < len(old) else dur) - start(c)
        if i not in ks and kinds([c])[0][0] not in ('open', 'end') and was >= 45 and b - a < was / 2: return None, f"'{t}' had {was:.0f} s, {b - a:.0f} s would be left"
    return rows, [j for j in range(len(new)) if j not in to.values()]


def old_marks(chs):
    """Pieces of a download: nothing in their names is worth keeping."""
    return sum(k[0] == 'mark' for k in kinds(chs)) > len(chs) / 2


def worth(chs):
    """The entries nobody may lose: parts, prologue, names. Not: numbers, credits, pieces."""
    import chapter_titles as CT
    return [] if old_marks(chs) else [c for c, k in zip(chs, kinds(chs)) if k[0] in ('part', 'name') or k[0] == 'no' and CT.real(c.get('title'))]


def lost_of(old, chs):
    """The first entry of old worth keeping that chs does not name, or ''."""
    have, names = [word(c.get('title')) for c in chs], [_name_of(c.get('title')) for c in chs]
    return next((flat(c.get('title')) for c in worth(old) if not any(h.startswith(word(c.get('title'))) for h in have) and not any(n and n == _name_of(c.get('title')) for n in names)), '')


NEAR3639 = 20.0   # s between Audible's mark and the place in the text


def beside_audible(chs, aud, dur, sil=None, heard=()):
    """F3639 (heard at 12 places, 2027-01-01: between the two lay music or the announcement, never text): the file is as long as Audible's edition of this ASIN (2 s) - of Audible's mark and the place found with the text the earlier one counts, when they are at most 20 s apart
    ('Dark Lord' 1: 139.7, not 152.6, behind the announcement; 'Mossflower' 2: 708.0, not 713.0). Further apart: the text ('The Traitor's Hand'). Another name there ('Brotherhood': 'Introduction' 29.0, Audible 'Prologue' 46.9): Audible's place.
    sil, heard (the starts whose announcement the chain heard): a place before Audible's needs one of them as its proof - the chain missed announcements and had marks 8 to 18 s too early ('Twilight Company' 38). -> (list, how many marks moved)"""
    import chapter_audio as CA, chapter_verdict as V, track_lists as TL
    a = [{'start': float(r[0]), 'title': r[2]} for r in (aud or [None])[0] or []]
    if len(a) < 2 or len(chs or []) < 2 or not V.as_long3640(aud, dur) or old_marks(a) or len(a) > 1.25 * len(chs) and TL.nameless([dict(x, end=y['start']) for x, y in zip(a, [*a[1:], {'start': dur}])]): return chs, 0
    ka, kc = kinds(a), kinds(chs); at = [start(c) for c in chs]; same = lambda i, j: ka[j] == kc[i] if 'no' in (ka[j][0], kc[i][0]) else ka[j][0] == kc[i][0] != 'name' or word(a[j]['title']) == word(chs[i].get('title'))
    near = {i: [j for j in range(1, len(a)) if abs(start(a[j]) - at[i]) <= NEAR3639] for i in range(1, len(chs))}; pair_ = {i: min((j for j in js if same(i, j)), key=lambda j: abs(start(a[j]) - at[i]), default=None) for i, js in near.items()}
    used = {j for j in pair_.values() if j is not None}; sure = lambda t: sil is None or any(abs(t - h) <= 0.6 for h in heard) or CA.on_pause_share([{'start': 0}, {'start': t}], sil) == 1
    want = {i: start(a[j]) if start(a[j]) < at[i] or not sure(at[i]) else at[i] for i, j in pair_.items() if j is not None}
    for i, js in near.items():
        free = [j for j in js if j not in used]
        if pair_[i] is None and len(free) == 1 and not any(free[0] in near[x] and pair_[x] is None for x in near if x != i): want[i] = start(a[free[0]])
    new = [want.get(i, t) for i, t in enumerate(at)]
    while (bad := next((i for i in range(1, len(new)) if new[i] - new[i - 1] < 1.0 and (new[i], new[i - 1]) != (at[i], at[i - 1])), None)) is not None: new[bad], new[bad - 1] = at[bad], at[bad - 1]   # no two at one place, the order stays
    n = sum(abs(x - y) > 0.5 for x, y in zip(new, at))
    return ([dict(c, start=round(t, 3), end=round(new[i + 1], 3) if i + 1 < len(new) else c.get('end')) for i, (c, t) in enumerate(zip(chs, new))], n) if n else (chs, 0)


def merge(new, old, aud, sil, dur, heard=()):
    """new: the marks of the e-book's text, proven; heard: the starts of those whose announcement the chain heard; old: the book's list now; -> (list, how) or (None, why not)."""
    import chapter_audio as CA, chapter_titles as CT
    old = bare(old); inner = [start(c) for c in new if start(c) > 0]; had = sorted(start(c) for c in old); why, got = '', None
    near = len(old) > 1 and sum(min(abs(t - s) for s in had) <= NEAR for t in inner) >= 0.9 * len(inner)
    audible = [{'start': float(r[0]), 'title': r[2]} for r in (aud or [None])[0] or []]
    lonely = False
    for who, base, beside in (*((('the chapters it had', old, True),) if near else ()), ('the chapters it had', old, False), ("Audible's chapters", audible, False)):
        if len(base) < 2 or who[0] == 't' and old_marks(base) and not beside: continue
        rows, rest, to = (*_lay(base, new, sil, dur, beside, aud), pair(base, new, dur, beside))
        if rows is None: why = why or f'{who}: {rest}'; continue
        k = kinds(new); free = {x[1] for i, x in enumerate(kinds(base)) if x[0] == 'no' and i not in to}
        kr, quiet = kinds([{'title': t} for _, t in rows]), lambda t: CA.on_pause_share([{'start': 0}, {'start': t}], sil) == 1
        more = [j for j in rest if k[j][0] not in ('open', 'mark') and not (j == 1 and rows[0][1] == flat(new[1].get('title'))) and all(abs(start(new[j]) - s) > NEAR or x[0] == 'part' != k[j][0] for (s, _), x in zip(rows, kr))]
        kb = kinds(base); no = [i for i, x in enumerate(kb) if x[0] == 'no']; lone = [i for i in no if i not in to]
        if len(lone) > LONE * len(no): why = why or f'{who}: {len(lone)} of its {len(no)} numbered entries have no mark in the text: two countings'; continue   # F3632
        if beside:
            for i, x in enumerate(kinds(base)):   # one number at two places: Audible's list decides, else the entry of the book goes where it was heard, when that is between its neighbours
                j = next((j for j in more if k[j] == x), None) if x[0] == 'no' and i not in to and x[1] in free else None
                says = next((float(r[0]) for r, y in zip((aud or [None])[0] or [], kinds(audible)) if y == x), None)
                if j is not None and (abs(says - start(base[i])) <= NEAR if says is not None else start(new[j]) not in heard and quiet(rows[i][0])): more.remove(j); rest.remove(j); continue   # Audible, or the file, says that the book is right ('Into the Dark': the text has 'Chapter Eight' ten minutes late)
                if says is not None and j is not None and abs(says - start(new[j])) > NEAR: continue   # a third place: refused below
                if j is not None and 0 < i and not quiet(rows[i][0]) and rows[i - 1][0] + NEAR < start(new[j]) < (rows[i + 1][0] if i + 1 < len(rows) else dur) - NEAR: rows[i] = (start(new[j]), _better(rows[i][1], flat(new[j].get('title')), x, k[j], old_marks(old))); more.remove(j); rest.remove(j); free.discard(x[1])
        if (two := next((x[1] for j in rest if (x := k[j])[0] == 'no' and x[1] in free and (j in more or not beside)), None)) is not None: why = why or f'{who}: chapter {two:g} would stand there twice'; continue
        if (bad := next((new[j] for j in more if start(new[j]) not in heard and not quiet(start(new[j]))), None)): lonely = True; why = why or f"{who}: '{flat(bad.get('title'))}' stands in neither of its lists, and nothing in the file says it"; continue
        rows += [(start(new[j]), flat(new[j].get('title'))) for j in more]
        if k[0][0] == 'open' and more and len(w0 := word(rows[0][1])) > 3 and word(new[more[0]].get('title')).startswith(w0) and start(new[more[0]]) < start(base[1]): rows[0] = (0.0, flat(new[0].get('title')))   # the prologue begins later than the file
        if k[0][0] == 'open' and kb[0][0] == 'no' and len(new) == len(base) + 1 and k[1][0] == 'name' and start(new[1]) <= PART_GAP and rows[0][0] == 0 and all(to.get(i) == i + 1 for i in range(1, len(base))): rows[0] = (0.0, flat(new[0].get('title')))   # 'Champion of the Titan Games': 'Chapter 1' at 0 is the opening, its chapter is 'Paradise' at 47 s
        rows = sorted(rows, key=lambda r: r[0])
        while (two := twice(rows_ := [{'start': s, 'title': t} for s, t in rows], new, old, audible)) and rows[two[1]][0] - rows[two[0]][0] <= 2 * PART_GAP:   # F3630: one chapter under two names
            (a, x), (b, y) = rows[two[0]], rows[two[1]]; own = {start(c): flat(c.get('title')) for c in new}
            if a == 0: rows[two[0]] = (0.0, flat(new[0].get('title')) if k[0][0] == 'open' else 'Opening'); name = _better(x, y, *kinds([rows_[two[0]], rows_[two[1]]]), old_marks(old)); rows[two[1]] = (b, name if b in own else y); continue   # 'Master & Apprentice': the old 'Chapter 1' at 0 was the opening
            t_, o_ = ((a, x), (b, y)) if a in own else ((b, y), (a, x)); at_ = o_[0] if quiet(o_[0]) and not quiet(t_[0]) else t_[0]
            rows[two[0]:two[1] + 1] = sorted([*rows[two[0] + 1:two[1]], (at_, _better(o_[1], t_[1], *kinds([{'title': o_[1]}, {'title': t_[1]}]), old_marks(old)))])
        got = (rows, who); break
    if not got and lonely: return None, why
    if not got:
        rows, lost = [(start(c), flat(c.get('title'))) for c in new], worth(old); ko, kn = kinds(old), kinds(new); no = [(k[1], flat(c.get('title'))) for k, c in zip(ko, old) if k[0] == 'no']; its = dict(no)
        if not old_marks(old) and len(no) > sum(k[0] == 'no' for k in kn): return None, f"{len(no)} numbered chapters stand against {sum(k[0] == 'no' for k in kn)} of the text ({why})"
        if len(its) == len(no) and [q for q, _ in no] == [k[1] for k in kn if k[0] == 'no']: rows = [(s, its[k[1]] if k[0] == 'no' and (not CT.real(t) or CT.stays(its[k[1]], t)) else t) for (s, t), k in zip(rows, kn)]   # the same numbers: 'Chapter 5' stays, not '5'
        rows = [(s, next((flat(c.get('title')) for c in old if abs(start(c) - s) <= 60 and CT.stays(c.get('title'), t)), t)) for s, t in rows]   # '1. Cog Hive Seven' / '1: Cog Hive Seven'
        if ko[0][0] == 'open' and kn[0][0] == 'open': rows[0] = (rows[0][0], flat(old[0].get('title')))
        elif ko[0][0] == 'open' and 0 < start(old[1]) <= PART_GAP and rows[1][0] > start(old[1]) + PART_GAP: rows[:1] = [(0.0, flat(old[0].get('title'))), (_begin(start(old[1]), sil), rows[0][1])]
        if ko[-1][0] == 'end' and kn[-1][0] != 'end':
            s = start(old[-1]); x = _behind(old[-1], s, sil, dur, aud, rows[-1][0])
            if x is not None: rows.append((x, flat(old[-1].get('title'))))   # F3638: else they are left out
        for c in lost:   # a part right before a chapter of the text
            if any(word(t) == word(c.get('title')) for _, t in rows): continue
            n = next((s for s, _ in sorted(rows) if start(c) - 8 <= s <= start(c) + NEAR), None); x = n and next((max((a + b) / 2, b - 1.5) for a, b in reversed(sil or []) if b - a >= 0.6 and n - NEAR <= b < n - 1.5), None)
            if kinds([c])[0][0] != 'part' or x is None: return None, why or f"no safe place for '{flat(c.get('title'))}'"
            rows.append((x, flat(c.get('title'))))
        got = (sorted(rows), f'the text of the e-book ({why})')
    rows, who = got
    if rows[0][0] > 0:
        if rows[0][0] <= 3: rows[0] = (0.0, rows[0][1])
        else: rows.insert(0, (0.0, flat(new[0].get('title')) if start(new[0]) == 0 else 'Opening'))
    while len(rows) > 2 and rows[-1][0] >= dur - 1 and RE_END.match(rows[-1][1]) and who[0] == 'A': rows.pop()
    if (two := next(((a, b) for a, b in zip(rows, rows[1:]) if b[0] - a[0] < 0.5), None)) or rows[-1][0] >= dur - 1: return None, f'two entries would stand at one place: {two or rows[-1]}'
    if (gone := lost_of(old, [{'title': t} for _, t in rows])): return None, f"'{gone}' would be lost"
    its = {k[1]: c['title'] for c, k in zip(audible, kinds(audible)) if k[0] == 'no'}
    if len(its) == sum(k[0] == 'no' for k in kinds(audible)) and all(int(t) in its for _, t in rows if re.fullmatch(r'\d{1,3}', t)): rows = [(s, flat(its.get(int(t), t)) if re.fullmatch(r'\d{1,3}', t) else t) for s, t in rows]   # '01' -> 'Chapter 1'
    if (two := twice([{'title': t} for _, t in rows], new, old, audible)): return None, f"'{rows[two[0]][1]}' ({rows[two[0]][0]:.0f} s) and '{rows[two[1]][1]}' ({rows[two[1]][0]:.0f} s) would be the same chapter"   # F3630
    if (two := mixed([{'title': t} for _, t in rows], new, old, audible)): return None, f"chapter {two[1]:g} would stand behind chapter {two[0]:g}: two countings"   # F3632
    n, least = real_of([{'start': s, 'title': t} for s, t in rows], True), max((real_of(new), 'the text'), (real_of(audible), "Audible"))
    if n < least[0]: return None, f'{n} chapters, {least[1]} has {least[0]}'   # 'Champion of the Titan Games' lost the 44th
    return [{'id': i, 'start': round(s, 3), 'end': round(rows[i + 1][0] if i + 1 < len(rows) else dur, 3), 'title': t} for i, (s, t) in enumerate(rows)], who
