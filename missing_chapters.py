"""F3649 (main 2027-01-02, 'Allegiance', 'Mavericks', 'The Invisible Library'): a list whose marks all sit at pauses counted as proven although chapter 1 was not in it - the first mark held "Opening Credits" (15 s) and chapter one (30 min) and had the name of the credits; "Part Two" (4 s) and chapter 17 the same.
Marks prove places, not that none is missing. Audible's list of the same edition says what is missing; it gets a mark where the marks around it say, and its name. Nothing of the book is moved or taken away."""
import bisect, re, statistics

SAME, NEAR, FIT, LEAST, FRONT = 0.005, 5.0, 0.85, 60.0, 300.0   # the lengths of file and edition differ by less than this part (30 s at least); s: a mark of the book is Audible's; so many of Audible's entries of a minute or more must be there; s: shorter ones are not missed; s: an entry Audible has in the first five minutes
RE_CH = re.compile(r'(?i)\b(?:chapter|kapitel|ch|chap)[\s.:_]*0*(\d+)\b')


def tracks(own):
    """'001', '002' ...: numbers of files, none of chapters."""
    return sum(bool(re.fullmatch(r'\W*\d+\W*', str(c.get('title') or ''))) for c in own) > len(own) / 2 or __import__('chapter_audio').numbered_parts(own)


def number(t):
    import text_merge as TM
    k = TM.kinds([{'start': 0, 'title': t}])[0]; return k[1] if k[0] == 'no' else None


def called(a, b, na=None, nb=None):
    """Two titles name one chapter: the same number, or the same name. na, nb: the numbers as their lists say them ('One' alone is a word)."""
    import text_chapters as TC, text_fill as TF
    x, y = number(a) if na is None else na, number(b) if nb is None else nb
    bare = lambda t: re.sub(r'(?i)^\s*(?:(?:chapter|kapitel)\s+\w+|\d+)\s*[.:–-]\s*', '', str(t)).strip().lower()   # '25. Eris' and 'Eris'
    if str(a).strip().lower() == str(b).strip().lower() or bare(a) and bare(a) == bare(b) and TF.name(bare(a)) and None in (x, y): return True
    return x == y and not (TF.name(a) and TF.name(b) and not TC.alike(a, b)) if x is not None and y is not None else bool(TF.name(a) and TF.name(b)) and (TF.flat(a) == TF.flat(b) or TC.alike(a, b))


def holds(t, title, no):
    """'Part Two - Chapter 20', 'Dennis - Teenage Car_First Views', 'Grant Ch01': the chapter's name or number is a piece of this one."""
    t = re.sub(r'(?i)^\s*(?:[ivx]+|\d+)[.:]\s*(?=(?:part|book|teil|buch)\b)', '', str(t or '')); return called(t, title, nb=no) or no is not None and any(int(x) == no for x in RE_CH.findall(t)) or any(called(x, title, nb=no) for x in re.split(r'\s[-–]\s|[:;,_]\s?|\.\s', t) if x.strip())


def pairs(own, al, dur, end):
    """-> ([(index in Audible's list, index of the book's mark)], [offset at every entry of Audible's]) or None: another edition, or a list that lies elsewhere. Each mark is one entry of Audible's, the nearest."""
    if abs(end - dur) > max(30.0, SAME * dur): return None
    import text_merge as TM
    at = [float(c['start']) for c in own]; got, off = {}, 0.0; offs = []; na, no = ([k[1] if k[0] == 'no' else None for k in TM.kinds(l)] for l in (al, own))
    def by(t): j = bisect.bisect_left(at, t); return min((q for q in (j - 1, j) if 0 <= q < len(at)), key=lambda q: abs(at[q] - t))
    for i, c in enumerate(al):
        t = float(c['start']) + off; j = by(t); jump = at[j] - float(c['start'])
        if NEAR < abs(at[j] - t) <= 60 and len(nxt := [float(x['start']) + jump for x in al[i + 1:i + 6]]) >= 4 and sum(abs(at[by(x)] - x) <= NEAR for x in nxt) >= len(nxt) - 1 and sum(abs(at[by(x)] - x) <= NEAR for x in (y - jump + off for y in nxt)) < len(nxt) - 1: off, t = jump, at[j]   # the recording was cut anew here: from now on everything lies elsewhere
        if abs(at[j] - t) <= (NEAR if got and not called(own[j].get('title'), c['title'], no[j], na[i]) else 30.0) and (j not in got or abs(at[j] - t) < got[j][1]): got[j] = (i, abs(at[j] - t)); offs.append((i, at[j] - float(c['start']))); off = statistics.median([o for _, o in offs[-5:] if abs(o - offs[-1][1]) <= NEAR])
    ps = sorted((i, j) for j, (i, _) in got.items()); long = [i for i, c in enumerate(al) if (float(al[i + 1]['start']) if i + 1 < len(al) else end) - float(c['start']) >= LEAST]; have = {i for i, _ in ps}
    if len(long) < 4 or sum(i in have for i in long) < FIT * len(long): return None
    o = [statistics.median([at[j] - float(al[q]['start']) for q, j in sorted(ps, key=lambda p: abs(p[0] - i))[:3]]) for i in range(len(al))]; return ps, o


def look(own, aud, dur, sil=None):
    """-> (the list with what is missing, [titles]) or (None, [titles that are missing and have no place]); (None, []): nothing is missing."""
    import text_merge as TM, track_lists as TL
    own = [c for c in own or [] if isinstance(c, dict)]; al = TL.as_list(aud)
    if len(own) < 3 or len(al) < 4 or not dur or tracks(own): return None, []
    last = (aud or [None])[0][-1]; end = float(last[0]) + float(last[1] or 0); p = pairs(own, al, dur, end)
    if not p: return None, []
    ps, offs = p; mark = dict(ps); ks, ko = TM.kinds(al), TM.kinds(own); names = [str(c.get('title') or '') for c in own]; new = [dict(c) for c in own]; put, no = [], []
    na, no_ = [k[1] if k[0] == 'no' else None for k in ks], [k[1] if k[0] == 'no' else None for k in ko]; same = lambda i, j: called(names[j], al[i]['title'], no_[j], na[i])
    at = [float(c['start']) for c in own]; ends = [(float(e), float(e) - float(b)) for b, e in sil or [] if e - b >= 1.0]; by_mark = {j: i for i, j in ps}; nums = [(i, j) for i, j in ps if na[i] is not None]
    for i, c in enumerate(al):
        if i in mark or ks[i][0] not in ('no', 'name'): continue
        ln = (float(al[i + 1]['start']) if i + 1 < len(al) else end) - float(c['start']); t = float(c['start']) + offs[i]; j = bisect.bisect_right(at, t + NEAR) - 1
        if ln < LEAST or j < 0 or j + 1 < len(at) and at[j + 1] < t + LEAST or t >= dur - LEAST or ks[i][0] == 'name' and not (ko[j][0] == 'open' and float(c['start']) <= FRONT): continue   # a name: only where "Opening Credits" stand in its place
        if holds(names[j], c['title'], na[i]) or any(same(i, q) and abs(at[q] - t) <= max(FRONT, 2 * ln) for q in range(len(own))): continue   # it is there under this mark, or a little further away
        if ks[i][0] == 'no':   # the chapters around it have Audible's numbers here
            b, a = next((same(*x) for x in reversed(nums) if x[0] < i), None), next((same(*x) for x in nums if x[0] > i), None)
            if False in (a, b) or a is b is None or ko[j][0] == 'name' and not a: continue
        near = [(-abs(e - t), e) for e, _ in ends if abs(e - t) <= 3]; s = round(max(near)[1] if near else t, 3)
        if ko[j][0] == 'part' and by_mark.get(j) == i - 1 and abs(s - at[j]) < 2:   # "Part One" and chapter 1 on one pause
            hit = next(x for x in new if float(x['start']) == at[j]); hit['title'] = f"{names[j]} - {c['title']}"; put.append(c['title']); continue
        if j not in by_mark or by_mark[j] >= i or any(abs(s - float(x['start'])) < 2 for x in new): no.append(c['title']); continue   # the mark it stands under is none of Audible's: two ways to cut the book
        new.append({'start': s, 'title': c['title']}); put.append(c['title'])
    if not put: return None, no
    new.sort(key=lambda c: float(c['start'])); return [{'id': i, 'start': float(c['start']), 'end': float(new[i + 1]['start']) if i + 1 < len(new) else float(own[-1].get('end') or dur), 'title': c['title']} for i, c in enumerate(new)], put


def whole(new, aud, dur, sil=None):
    """(list, what was put in) for a list about to be written; the list itself when nothing is missing."""
    try: more, put = look(new, aud, dur, sil)
    except (KeyError, TypeError, ValueError, IndexError): return new, []
    return (more, put) if more else (new, [])


def write(A, key, item, aud, chs, fresh=False):
    """The book gets the chapters it lacks (with journal and undo; no lock, no list of yours). -> the new list or None"""
    if not __import__('chapter_titles').free(A, key, item, chs, fresh): return None
    m = item.get('media') or {}; more, put = look(chs, aud, float(m.get('duration') or 0), __import__('chapter_audio').known3614(item, A.SILENCE_CACHE_DIR))
    return more if more and A.abs_set_chapters(item['id'], key, (m.get('metadata') or {}).get('title') or '?', more, chs, SOURCE) else None


SOURCE = 'missing_chapters3649'   # in the journal
