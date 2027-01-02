"""F3646 (main 2027-01-01: put the missing named entries in instead of refusing the whole list): a list from the text that the merge refuses lacks a few entries the book has ('Epilogue', 'Glossary', 'Chapter 1: II', chapters 55 and 56).
They are put in where the pairs around them say; the list as a whole then goes through the same checks as any other (text_chapters.chapter_list, text_merge.misplaced). Used only when the book's own marks are not proven."""
import bisect, difflib, re, statistics

STEADY, MOST, REACH = 5.0, 0.5, 8.0   # s: the offsets of the pairs around a place agree this well, then the place is known without a pause; part of the entries that may come from the book; s beside the expected place a pause is looked for


def name(t): import chapter_audio as CA, text_chapters as TC; p = TC.plain(t); return '' if CA.RE_GENERIC.match(str(t)) or CA.RE_WORD_NUMBER.match(str(t)) else '' if re.fullmatch(r'(?:chapter|kapitel|part|teil|track)?(?:\d*|[ivx]+)', p) else p


def same(a, b):
    """One entry of both lists: the same number when one of them is a bare number, else the same name."""
    import text_chapters as TC, text_merge as TM
    ka, kb = TM.kinds([a, b]); na, nb = TC.numbers([a['title']]), TC.numbers([b['title']]); no = bool(na and nb)
    if no and na != nb: return False
    if ka[0] in ('open', 'end') or kb[0] in ('open', 'end'): return False
    x, y = name(a['title']), name(b['title'])
    return TC.alike(a['title'], b['title']) and (x in y or y in x or difflib.SequenceMatcher(None, x, y).ratio() >= 0.9 or no) if x and y else no   # ('Wahre Wärme kommt von innen' is not '... von außen')


def pairs(own, text, dur):
    """[(i, j)]: own[i] is text[j], in order, no place more than 3 % of the book (at least 2 min; 10 % when both have a name) away; the longest such row, the nearest of equal ones."""
    far = max(120.0, 0.03 * dur); wider = 0.1 * dur; n, m = len(own), len(text); best = [[(0, 0.0)] * (m + 1) for _ in range(n + 1)]; ok = {}
    for i in range(n - 1, -1, -1):
        for j in range(m - 1, -1, -1):
            d = abs(own[i]['start'] - text[j]['start']); b = max(best[i + 1][j], best[i][j + 1])
            if (d <= far or d <= wider and name(own[i]['title']) and name(text[j]['title'])) and (p := (best[i + 1][j + 1][0] + 1, best[i + 1][j + 1][1] - d)) > b and same(own[i], text[j]): b = p; ok[i, j] = True
            best[i][j] = b
    out, i, j = [], 0, 0
    while i < n and j < m:
        if (i, j) in ok and best[i][j] == (best[i + 1][j + 1][0] + 1, best[i + 1][j + 1][1] - abs(own[i]['start'] - text[j]['start'])): out.append((i, j)); i += 1; j += 1
        elif best[i + 1][j] >= best[i][j + 1]: i += 1
        else: j += 1
    return out


def place(s, at, sil, dur):
    """Where an entry of the book at s lies in the file. at: [(own start, offset)] of the pairs. -> seconds or None"""
    k = bisect.bisect_left(at, (s, -1e9))
    if len(at) < 4: return None
    if 0 < k < len(at): (a, x), (b, y) = at[k - 1], at[k]; off = x + (y - x) * (s - a) / max(1e-9, b - a); wide = abs(y - x)
    else: last = [o for _, o in (at[-3:] if k else at[:3])]; off = last[-1] if k else last[0]; wide = max(last) - min(last)
    if k == 1 and at[0] == (0.0, 0.0) and s <= 120 and wide > STEADY: off, wide = 0.0, 12.0   # before the first chapter: the file begins where the book begins, a pause has to say it ('Salem's Lot')
    t = s + off
    if not 0 <= t < dur - 1 or wide > 60: return None
    r = REACH + wide; ps = sorted(((e - b, e) for b, e in sil or [] if e - b >= 1.2 and t - r <= e <= t + r), reverse=True)
    if ps and (len(ps) == 1 or ps[0][0] >= 1.3 * ps[1][0]): return round(ps[0][1], 3)
    return round(t, 3) if wide <= STEADY else None


RB = re.compile(r'(?i)\W*(?:part|book|teil|buch)\s+\w+\W*')
RS = re.compile(r'(?i)\W*(?:part|book|teil|buch)\s+(?:the\s+)?(?:\w+)\b')
def TMK(chs): import text_merge as TM; return TM.kinds(chs)


THANKS = re.compile(r'(?i)\W*(?:acknowledge?ments?|danksagung|about the authors?|über den autor|über die autorin)\b')
CH = re.compile(r'(?i)\W*(?:chapter|kapitel)\b')
flat = lambda t: re.sub(r'[\W_]+', '', str(t)).lower()
pieces = lambda t: [p for p in re.split(r'\s[-–—]\s', str(t)) if p.strip()]


def says(new, own):
    """F3646: the title new carries the name own has: the whole name, another spelling of it ('Favourite'), 'Part Two' for 'Part II'; a bare chapter number has no name to lose."""
    import text_merge as TM
    if RB.fullmatch(str(own)): k = TM.ident(own); return flat(own) in flat(new) or k is not None and any(TM.ident(p) == k for p in (new, *pieces(new)))
    n = flat(name(own)); return not n or n in flat(new) or len(n) >= 6 and any(difflib.SequenceMatcher(None, n, flat(name(p))).ratio() >= 0.85 and re.findall(r'\d+', n) == re.findall(r'\d+', flat(name(p))) for p in (new, *pieces(new)))


def titled(text, own):
    """The title of one mark from both lists, nothing lost: 'Chapter Two' + 'Chapter Two: The Outer Rim' -> the longer one; 'Part One: The Great Disaster - Chapter One' gets the name of its chapter; 'II.' is 'Part II'."""
    import text_chapters as TC, text_merge as TM
    half = re.match(re.escape(str(text).lower()) + r'\b\W*[ivx]+\W*$', str(own).lower())   # 'Chapter 1' -> 'Chapter 1: I'
    if name(text) == '' and (half or RB.fullmatch(str(own)) and not CH.match(str(text)) and not RB.match(str(text))): return own
    if says(text, own): return own if TC.numbers([own]) and not TC.numbers([text]) and not RS.match(str(text)) and len(pieces(text)) == 1 and says(own, text) else text   # 'AN UNEXPECTED ARRIVAL' -> 'CHAPTER 2: AN UNEXPECTED ARRIVAL'
    ps = pieces(text); n = TC.numbers([own])
    if len(ps) > 1 and all(flat(p) in flat(own) for p in ps): return own
    for q, p in enumerate(ps):
        if flat(name(own)).startswith(flat(p)) or (name(p) == '' and (n and TC.numbers([p]) == n and not RB.match(p) or RB.match(str(own)) and TM.ident(p) == TM.ident(own) is not None)): return ' - '.join([*ps[:q], str(own), *ps[q + 1:]])
    return own


def lost(own, new, left=()):
    """The first entry of the book whose name no title of new carries, or ''. Credits and what stands in left do not count."""
    import text_merge as TM
    return next((c['title'] for c, k in zip(own, TM.kinds(own)) if k[0] not in ('open', 'end') and c['title'] not in left and not any(says(x['title'], c['title']) for x in new)), '')


LONG = 300   # s of "Opening Credits" nobody has


def credits3648(own, i, ks):
    """F3648 ('The Rogue', 18 min): the book's list has nothing but an opening of several minutes before own[i], its first chapter (a part right before it counts as the chapter). A foreword, a prologue, a dedication with a name of its own: no."""
    k = next((q for q in range(i) if ks[q][0] != 'open'), i)
    return own[i]['start'] > LONG and k > 0 and own[k]['start'] > LONG and all(RS.match(str(c['title'])) and own[i]['start'] - c['start'] <= 60 for c in own[k:i])


def fill(v, own, dur, sil):
    """-> (the chain's list v with the missing entries of the book, their names), or (None, why not)."""
    import text_chapters as TC, text_merge as TM, track_lists as TL
    text = [dict(c, start=float(c['start'])) for c in v['chapters']]; own = [dict(c, start=float(c['start'])) for c in own if 0 <= float(c['start']) < dur]; ps = pairs(own, text, dur)
    off = [text[j]['start'] - own[i]['start'] for i, j in ps]
    def fits(q): w = off[max(0, q - 2):q + 3]; m = statistics.median(w); return abs(off[q] - m) <= max(10.0, 3 * statistics.median(abs(x - m) for x in w))
    zero = bool(text[0]['start'] < 1 and not (text[0].get('heard') is True) and own[0]['start'] < 1); far = next((i for i, j in ps if zero and j == 0 and own[i]['start'] > 5), None)
    ps = [p for q, p in enumerate(ps) if fits(q) and p != (far, 0)]; new = [dict(c) for c in text]; put, left, loc, ks = [], [], {}, TM.kinds(own)
    if len(ps) < max(4, 0.6 * min(len(own), len(text))): return None, f'only {len(ps)} entries of the book are found again in the text'
    again = any(same(own[0], x) for x in text[1:4])   # its name stands at the next mark ('Revan': opening, then the prologue)
    first = far is not None and credits3648(own, far, ks)
    if first: new[0]['title'] = titled(text[0]['title'], own[far]['title']); loc[far] = 0.0   # both say chapter 1, and only the length of an opening speaks for the book: it begins where the chain has it
    elif far is not None: new[0]['title'] = own[0]['title']   # the chain puts its first entry at 0 when it has not heard it: no proven place, the book says what stands there ('The Rogue', 'The Goldfinch')
    if first: pass
    elif zero and not again and ps[0][0] != 0 and ks[0][0] not in ('open', 'end', 'mark'): new[0].update({'title': own[0]['title']} if TM.kinds(text[:2])[0][0] == 'open' else {} if says(text[0]['title'], own[0]['title']) else {'both': f"{own[0]['title']} - {text[0]['title']}"})   # 'Epigraph' at 0
    if zero and not again and not first and ps[0][0] != 0: loc[0] = 0.0
    at = [(0.0, 0.0)] * (own[ps[0][0]]['start'] > 0) + [(own[i]['start'], text[j]['start'] - own[i]['start']) for i, j in ps]; got = dict(ps); taken = ({0} if zero else set()) | set(got.values())
    for i, j in ps: loc[i] = text[j]['start']; new[j]['title'] = titled(text[j]['title'], own[i]['title'])
    lone = [x for j, x in enumerate(text) if j not in taken]; short = lambda x: x.get('both') or x['title']
    def both(x, c, before):   # one place, both names: 'The Prisoner' and '1. The Door', 'Part I' and 'Chapter 1'; the title that carries the number stays the one the checks read
        t, o = str(short(x)), str(c['title']); bare = TC.numbers([o]) and not RB.match(o) and (not TC.numbers([x['title']]) or RS.match(str(x['title'])))
        if bare: x.update(title=o, both=t)
        if says(t, o): return
        m = titled(t, o); m = m if m != o or flat(t) in flat(o) or t.lower() in ('introduction', 'opening') else f'{o} - {t}' if before else f'{t} - {o}'
        x['both'] = m
    for i in range(len(own) - 1, -1, -1):   # from the end: a part stands before the chapter that follows it
        c, s = own[i], own[i]['start']
        if i in loc or ks[i][0] in ('open', 'end') or ks[i][0] == 'mark' and not RB.fullmatch(str(c['title'])): continue
        if (y := next((x for x in lone if abs(x['start'] - s) <= max(120.0, 0.03 * dur) and same(c, x)), None)) is not None: x = next(x for x in new if x['start'] == y['start']); x['title'] = titled(x['title'], c['title']); loc[i] = x['start']; taken.add(new.index(x)); continue   # it is there, only further away than the others
        no, part, nx = ks[i][0] == 'no' and not name(c['title']), bool(RS.match(str(c['title']))), i + 1 if i + 1 in loc else None
        free = [(j, x) for j, x in enumerate(new) if j < len(text) and j not in taken]; k = bisect.bisect_left(at, (s, -1e9))
        if part and nx is not None and own[nx]['start'] - s <= 60:
            d = own[nx]['start'] - s; end = loc[nx]
            if says(short(next(x for x in new if x['start'] == end)), c['title']): loc[i] = end; continue   # the text has both in one title already
            x = next((x for _, x in free if end - d - 12 <= x['start'] < end - 1), None)
            if x is not None: x['title'] = titled(x['title'], c['title']) if name(x['title']) == '' else x['title']; both(x, c, True); loc[i] = x['start']; continue   # 'II.' -> 'Part II'
            near = [(e - b, e) for b, e in sil or [] if e - b >= 1.2 and abs(e - (end - d)) <= 5 and e < end - 1]; t = round(max(near)[1] if near else end - d, 3)
            if d <= 5 or end - t <= 5 or end < 1: both(next(x for x in new if x['start'] == end), c, True); loc[i] = end; continue
            if t <= 0 or any(t - 1 <= x['start'] < end for x in new): return None, f"no place for '{c['title']}' before '{own[nx]['title']}'"
            new.append({'start': t, 'title': c['title'], 'heard': False}); put.append(c['title']); loc[i] = t; continue
        if not no and nx is not None and own[nx]['start'] - s <= 15: both(next(x for x in new if x['start'] == loc[nx]), c, True); loc[i] = loc[nx]; continue
        by = [x for _, x in free if any(abs(x['start'] - s - o) <= 12 for _, o in at[max(0, k - 1):k + 1])]
        if len(by) == 1 and (ks[i][0] == 'no' and RS.match(str(by[0]['title'])) or not no and not TC.numbers([by[0]['title']])): x = by[0]; both(x, c, False); loc[i] = x['start']; put += [c['title']] * (ks[i][0] == 'no'); continue   # 'Part Two: Apprenticed to Power' stands for its chapter 13
        if len(by) == 1 and part and name(by[0]['title']) == '' and not CH.match(str(by[0]['title'])): by[0]['title'] = titled(by[0]['title'], c['title']); loc[i] = by[0]['start']; continue   # 'II.' -> 'Part II'
        t = place(s, at, sil, dur)
        if t is None and i > ps[-1][0] and THANKS.match(str(c['title'])): left.append(c['title']); continue   # thanks behind the last chapter: left out, no reason to refuse the rest
        if t is None and not no and len(by) == 1: both(by[0], c, True); loc[i] = by[0]['start']; continue
        n = TC.numbers([c['title']]) if ks[i][0] == 'no' else None
        if n and (x := next((x for x in new if abs(x['start'] - (s + at[max(0, k - 1)][1] if t is None else t)) <= 30 and any(TC.numbers([p]) == n and not RS.match(p) for p in pieces(short(x))[1:])), None)): both(x, c, False); loc[i] = x['start']; continue   # 'Part One: The Bargain - Chapter One' has it already ('Convergence')
        if t is None: return None, f"no safe place for '{c['title']}' at {s:.0f} s"
        x = min(new, key=lambda x: abs(t - x['start']))
        if abs(t - x['start']) <= (5 if no else 15): both(x, c, t <= x['start']); loc[i] = x['start']; continue
        new.append({'start': t, 'title': c['title'], 'heard': False}); put.append(c['title']); loc[i] = t
    row = [(loc[i], own[i]['title']) for i in sorted(loc)]
    if (no := next((b for a, b in zip(row, row[1:]) if b[0] < a[0] - 0.5), None)): return None, f"'{no[1]}' would stand before an entry it follows in the book"
    if len(put) > MOST * len(text): return None, f'{len(put)} entries of the book are missing in the text, which has {len(text)}'
    put = put[::-1]; v = {**v, 'chapters': sorted(new, key=lambda c: c['start'])}; lack = TL.lacking(v)
    if (no := lost(own, [{'title': t} for c in v['chapters'] for t in (c['title'], short(c))], left)): return None, f"the name '{no}' would be lost"
    if lack and put: rest = [q for q, t in enumerate(lack) if not any(same({'start': 0, 'title': t}, {'start': 0, 'title': p}) for p in put)]; v['missing'] = [v['missing'][q] for q in rest] if isinstance(v.get('missing'), list) else len(rest); v.pop('missing_after', None)   # what the chain did not find is there now
    return {**v, 'left': left}, put
