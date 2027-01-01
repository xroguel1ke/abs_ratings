"""F3629 (owner 2027-01-01): CD tracks are no chapters. Many audiobooks, most of them German, carry the tracks of the CDs as 'Kapitel 1' ... 'Kapitel 270', at Audible, too ('Eragon - Das Erbe der Macht', 'Hawaii' 931). The e-book knows the real chapters: a list
the audiobook chain found with its text (text_chapters) takes the place of ALL tracks when the e-book has at most half as many chapters, nearly all of them were heard in the file, and they sit at its pauses or at the borders of its tracks (the second, independent
proof: Audible's lengths are those of the tracks). The one exception from 'never fewer entries than the book or Audible has' (F3627). Real short chapters with names stay ('Die Känguru-Chroniken'), and so does a list of numbers when the e-book has as many.
TRACK_LISTS=off: everything as before."""
import bisect, json, os, re
from collections import Counter

WHY, WISHES = 'tracks instead of chapters', 'text_wishes3629.json'  # cache/: books whose real chapters the chain may look for with the text of the e-book - no order for another file
MISSING = 0.12   # F3633 (owner 2027-01-01: nearly all chapters are far better than hundreds of tracks): part of the chapters of a list from the text that may be missing - only here, beside CD tracks
LEAST, MOST_NAMES, WIDE, LONG = 20, 0.25, 0.4, 540.0   # entries; part of them with a name of their own; spread of the lengths (CD tracks: most under 0.3, all but two under 0.4; the chapters of a book: 0.37 to 1.2), and their mean in seconds: a suspicion, no proof
PART = re.compile(r'(?i)^\W*(?:(?:book|part|buch|teil|band)\b|\w+(?:er|es|st|nd|rd|th)\s+(?:teil|buch|band|part|book)\b)')   # 'Teil 2', 'Zweiter Teil: Der lodernde Turm'
HEARD = re.compile(r'(\d+) of (\d+) chapters of the e-book heard')


def on(): return os.getenv('TRACK_LISTS', 'on').strip().lower() not in ('off', '0', 'false', 'no')


def own_names(chs):
    """The entries whose name says more than a number, a track or a piece; a name three entries share but for its number is the title of the book or a chapter cut into pieces ('Sehen 18', 'Feuersturm (1 von 4)')."""
    import chapter_audio as CA, chapter_titles as CT
    rows = [(CT.flat(c.get('title')), c) for c in chs or [] if not CA.RE_CREDITS.match(t := CT.flat(c.get('title'))) and not re.fullmatch(r'(?i)\W*the end\W*', t)]; stem = lambda t: re.sub(r'[\d\W_]+', '', t).lower(); n = Counter(stem(t) for t, _ in rows)
    return [c for t, c in rows if CT.real(t) and n[stem(t)] < 3]


def nameless(chs): return len(chs or []) >= LEAST and len(own_names(chs)) <= MOST_NAMES * len(chs)


def even(chs, spread):
    """Nearly all entries of one length, and short: cut by the clock. Pieces under 45 s (credits) do not count."""
    l = [x for c in chs or [] if (x := float(c.get('end') or 0) - float(c.get('start') or 0)) >= 45]; m = sum(l) / len(l) if l else 0
    return len(l) >= LEAST and m < LONG and (sum((x - m) ** 2 for x in l) / len(l)) ** 0.5 < spread * m


def count(chs):
    import text_merge as TM
    return TM.real_of(chs or [])


def as_list(aud): return [{'start': float(r[0]), 'title': r[2], 'end': float(r[0]) + float(r[1] or 0)} for r in (aud or [None])[0] or []]


def places(ts, chs0, dur, sil):
    """-> (how many of the times sit at a pause (sil given; the chain heard the announcement there, so a short one of 0.6 s will do: 'Song of the Wanderer') or within 3 s of a border of the tracks, how probable that is for times that have nothing to do with the file)"""
    import chapter_audio as CA
    at = sorted(float(c.get('start') or 0) for c in chs0)
    def near(t): j = bisect.bisect_left(at, t); return any(abs(x - t) <= 3 for x in at[max(0, j - 1):j + 1])
    ps = sorted((float(s), float(e)) for s, e in sil or [] if e - s >= 0.6); first = [s for s, _ in ps]
    def quiet(t): j = bisect.bisect_right(first, t + 0.3) - 1; return j >= 0 and t <= ps[j][1] + 0.3
    at_pause = CA.pause_test(sil) if sil else lambda t: False; ok = lambda t: near(t) or quiet(t) or at_pause(t)
    k = sum(map(ok, ts)); p = sum(ok((i + 0.5) * dur / 2000) for i in range(2000)) / 2000
    return k, CA._tail(len(ts), k, p) if p < 1 else 1.0


def cut_finer(new, audible, dur):
    """Audible has more entries than the e-book, all of them numbers: it cuts the chapters further. No chapter of the e-book may hold many of them, else something is missing there."""
    st = [float(c['start']) for c in new] + [dur]; most = max(4, 3 * len(audible) / len(new))
    return all(sum(a + 20 < c['start'] < b - 20 for c in audible) <= most for a, b in zip(st, st[1:]))


def lacking(v):
    """The headings of the e-book the chain did not find in the file, its field 'missing': titles, or entries with one."""
    m = v.get('missing') if isinstance(v, dict) else None
    return [str((x.get('title') if isinstance(x, dict) else x) or '?') for x in m] if isinstance(m, list) else ['?'] * m if isinstance(m, int) and m > 0 else []


BLIND = ', nobody knows where it belongs'


def unplaced(v, lack):
    """The chain's field 'missing_after': behind which entry (counted from 1, 0 = before the first) each heading of 'missing' belongs. -> None: the field is not there; '' = each one alone at its place; else why the list is refused."""
    at = v.get('missing_after') if isinstance(v, dict) else None
    if not lack or not isinstance(v, dict) or 'missing_after' not in v: return None
    if not isinstance(at, list) or len(at) != len(lack) or any(type(x) is not int or not 0 <= x <= len(v.get('chapters') or []) for x in at): return 'the chain does not say where its missing chapters belong'
    return next((f"behind entry {x} {at.count(x)} chapters in a row are missing" for x in at if at.count(x) > 1), '')


def gaps(titles, lack=(), placed=False):
    """F3633 -> (what the names of a list from the text show to be missing, why that is too much: '' = single chapters only). Numbers ('12 The Gull', 'Chapter 12', 'FÜNFTES KAPITEL'), parts, entries nobody can read; lack: what the chain itself names (lacking).
    A list may begin with a later number (the second volume of one numbering); a part that begins right at its first chapter stands for it, too ('Der Engelsturm': 'Erster Teil: ...', then '2 Geistermond')."""
    import text_chapters as TC, text_merge as TM
    whole, titles = list(titles), TC.told(titles)
    gone, nos, parts, part, bare = [f"entry {i + 1} has no readable name" for i, t in enumerate(titles) if not re.search(r'[^\W_]', str(t or ''))], [], {}, False, [None if TC.RE_DATE.match(str(t or '')) else re.match(r'\s*(\d{1,3})(?=\s|$)', str(t or '')) for t in titles]
    plain = sum(map(bool, bare)) >= 0.8 * TM.real_of([{'start': 999, 'title': t} for t in titles])
    for w, t, m in zip(whole, titles, bare):
        t, new = str(t or ''), t != w; word = PART.match(str(w or '')); o = TC.ordinals([t])
        n = int(m[1]) if m and plain else next(iter(TC.numbers([t]) or o.get('kapitel') or o.get('chapter') or ()), None) if not word or new else None   # (new: 'Part 2 - Into the Wilderness - Chapter 6', told has found the number)
        if word and new: t, o = str(w), TC.ordinals([w])
        if n is not None: nos += [n - 1] * (part and n in (2, (nos[-1] if nos else 0) + 2)) + [n]
        part = bool(word)
        if word and (x := next(iter([*(y for v in o.values() for y in v), *TC.numbers(['chapter ' + re.sub(r'^\W*\w+\s+', '', t)])]), None)): parts.setdefault(re.search(r'(?i)book|part|buch|teil|band', word[0])[0].lower(), []).append(x)
    for k, p in parts.items():
        if g := next(((a, b) for a, b in zip(p, p[1:]) if b > a + 1), None): return gone, f'after {k} {g[0]} comes {k} {g[1]}: a whole part is missing'
    if plain and nos and nos[0] > 2: return gone, f'its first chapter is number {nos[0]}'
    nos = [0] * (nos[:1] == [2]) + nos
    says = [(t, {n for n in [*(int(m[0]) for m in [re.match(r'\s*\d{1,3}(?=\s|$)', t)] if m and plain), *TC.numbers([t]), *(x for l in TC.ordinals([t]).values() for x in l)]}) for t in lack]; told = {n for _, s in says for n in s}; seen = {a + 1 for a, b in zip(nos, nos[1:]) if b == a + 2}
    gone += [f"'{t[:60]}' has no mark{'' if placed or s & seen else BLIND}" for t, s in says]
    if g := next((n for n in sorted(told) if n + 1 in told), None): return gone, f'chapters {g} and {g + 1} in a row are missing'
    for a, b in zip(nos, nos[1:]):
        if b in (a, a + 1, 1): continue
        if b < a: return gone, f'chapter {b} stands behind chapter {a}'
        if b > a + 2: return gone, f'after chapter {a} comes chapter {b}: {b - a - 1} in a row are missing'
        gone += [f'chapter {a + 1} has no mark'] * (a + 1 not in told)
    return gone, '' if len(gone) <= MISSING * (len(titles) + len(gone)) else f'{len(gone)} of {len(titles) + len(gone)} entries are missing'


def fuller(new, old):
    """A list from the text may follow another one: it has more chapters, and every mark of the old one is in it."""
    at = [float(c['start']) for c in new]; return count(new) > count(old) and all(min(abs(float(c['start']) - t) for t in at) <= 3 for c in old)


def mixed(new, old):
    """F3643 ('Der Verfluchte', 307 entries): the tracks came in between the chapters of the list from the text: half as many entries again, and every mark of the clean list is there."""
    at = [float(c['start']) for c in old]; return len(old) >= 1.5 * len(new) and sum(min(abs(float(c['start']) - t) for t in at) <= 25 for c in new) >= 0.95 * len(new)


def tidy(t, word):
    """'Kapitel59' -> 'Kapitel 59'; the chain's own 'Chapter 1: Erster Teil' in a German list -> 'Kapitel 1: Erster Teil'."""
    if m := re.fullmatch(r'\s*[-–—]\s*(\d{1,3})\s*[-–—]\s*', t): return f'{word} {m[1]}'   # '- 12 -' ('Das Parfum')
    t = re.sub(r'^(Kapitel|Chapter)(?=\d{1,3}(?:\W|$))', r'\1 ', t); return re.sub(r'^Chapter(?= \d{1,3}(?::|$))', word, t)


def take(v, chs0, dur, sil, aud=None, word='Chapter'):
    """-> (list, why), (None, why not), or None: no track list beside this e-book, the usual rules (F3625) decide."""
    import chapter_audio as CA, chapter_verdict as V, text_chapters as TC, text_merge as TM
    try: text = [{'start': float(c['start']), 'title': c.get('title')} for c in v['chapters']]
    except (KeyError, TypeError, ValueError): return None
    lack = lacking(v); where = unplaced(v, lack); gone, no = gaps([c['title'] for c in text], lack, where == ''); no = where or no; first = len(text) > 1 and not re.search(r'[^\W_]', str(text[1]['title'] or '')); v = {**v, 'chapters': [c for c in v['chapters'] if re.search(r'[^\W_]', str(c.get('title') or ''))]} if gone else v; text = [c for c in text if re.search(r'[^\W_]', str(c['title'] or ''))]
    n, audible = count(text), as_list(aud)
    if not on() or not nameless(chs0) or n < 4 or not fewer(n, chs0): return None
    if no: return None, f"{WHY}, but {no}"
    def proof(chs):
        k, m = TC.spoken3625(v, len(chs) - 1), len(chs) - 1
        if not k: return None, f'{WHY}, but the announcements of its chapters were not heard in the file'
        hit, luck = places([c['start'] for c in chs[1:]], chs0 if places([c['start'] for c in chs[1:]], chs0, dur, None)[1] <= V.CHANCE else [], dur, sil if even(chs0, WIDE) else None)   # long entries, or of very different lengths, may be real chapters ('King of Duels': 'Chapter 1a'): only when those of the e-book begin exactly where some of them do
        if hit < V.ENOUGH * m or luck > V.CHANCE: return None, f'{WHY}, but only {hit} of {m} chapters of the e-book begin at a pause or at the border of a track'
        if gone and (k < m or hit < m): return None, f"{WHY}, but {'; '.join(gone[:3])}, and only {min(k, hit)} of its {m} marks are proven"   # F3633: with a hole every mark has to be
        most = max(5400, 3 * dur / len(chs)); no = lambda c: next(iter(TC.numbers([c['title']])), None) or (int(m[1]) if (m := re.match(r'\W*(\d{1,3})\b(?!\s*/)', str(c['title'] or ''))) else None)
        for c, d in zip(chs, [*chs[1:], {'title': ''}]):   # a long one is whole when the next number follows ('Käpt'n Blaubär': 12 lasts 5.3 h, then 13)
            if c['end'] - c['start'] > most and (no(c) is None or no(d) != no(c) + 1): return None, f"{WHY}, but one chapter of the e-book would last {(c['end'] - c['start']) / 3600:.1f} h: others may be missing in it"
        long = sorted((c['end'] - c['start'] for c in chs), reverse=True)
        if (b := sum(g.endswith(BLIND) for g in gone)) > 1 and long[0] > 2 * long[1]: return None, f"{WHY}, but {b} chapters are missing nobody knows where, and one piece of {long[0] / 60:.0f} min may hold them in a row"   # (the next longest has less than half of it)
        edge, few = places([c['start'] for c in chs[1:]], chs0, dur, None)   # hundreds of borders are met by chance: they prove a place only far beyond that
        if not (edge >= m / 2 and few <= V.CHANCE) and (no := TM.misplaced(v, [], None, sil, dur)): return None, f'{WHY}, but {no}'
        return chs, f'{WHY}: {k} of {m} chapters of the e-book heard, {hit} of them at a pause or at the border of a track' + (f"; {len(gone)} missing: {'; '.join(gone[:6])}" if gone else '')
    new, why = TC.chapter_list(v, dur, sil, None if nameless(audible) else aud, proof, 'holes' + ' opening' * first)
    if not new: return None, why
    if len(audible) > 1 and count(audible) > count(new) and not (nameless(audible) and (2 * count(new) <= len(audible) or cut_finer(new, audible, dur))): return None, f"{WHY}, but Audible has {count(audible)} chapters, the e-book {count(new)}"
    for a, c, b in zip(new, new[1:], new[2:]):   # 'VII - 49' between '48' and '50' ('Todesurteil': the number of the part was left in the e-book)
        if (m := re.fullmatch(r'[IVXLC]+\s*[-–—]\s*(\d{1,3})', c['title'])) and a['title'] == str(int(m[1]) - 1) and b['title'] == str(int(m[1]) + 1): c['title'] = m[1]
    new = TM.clean(new, chs0, audible)
    if lost := TM.lost_of(own_names(chs0), new): return None, f"{WHY}, but '{lost}' would be lost"
    if len(new) < 4: return None, 'fewer than four chapters'
    old = TM.kinds(chs0)
    if old[-1][0] == 'end' and TM.kinds(new)[-1][0] != 'end' and new[-1]['start'] + 60 < float(chs0[-1]['start']) < dur - 1: new = [*new, dict(chs0[-1])]   # the credits at the end stay
    return [dict(c, id=i, title=f"{word} {int(c['title'])}" if re.fullmatch(r'\d{1,3}', c['title']) else tidy(c['title'], word), end=round(new[i + 1]['start'] if i + 1 < len(new) else dur, 3)) for i, c in enumerate(new)], why


_TEXTS = {'at': None}


def text_of(data_dir, key, item):
    """(how many chapters the list from the e-book's text has, made for this book, None without one; whether the chain has to look again: a hole in its names, F3633)"""
    import text_chapters as TC
    d = TC.folder(data_dir)
    try: at = (d, os.stat(d).st_mtime_ns)
    except OSError: return None, False
    if _TEXTS['at'] != at: _TEXTS.update(at=at, files=TC.load(data_dir))
    m = item.get('media') or {}; n = TC.assign(_TEXTS['files'], [(key, item.get('path'), (m.get('metadata') or {}).get('asin'))]).get(key)
    try:
        chs = [{'start': float(c['start']), 'title': c.get('title')} for c in _TEXTS['files'][n]['d']['chapters']] if n else []; dur = float(m.get('duration') or 0); st = [c['start'] for c in chs] + [dur]
        return (count(chs), any(gaps([c['title'] for c in chs], lacking(_TEXTS['files'][n]['d'])))) if chs and not TC.breaks_off([b - a for a, b in zip(st, st[1:])], dur) else (None, False)   # 'Debt of Honor': the text was found up to chapter 20 of 47, that says nothing about the book
    except (KeyError, TypeError, ValueError, AttributeError): return None, False


def listed(data_dir, key, item):
    """F3642: the chain has a list for this book which is not taken: refused, or not judged yet. The chain and we may still find the chapters with it."""
    import embed_new as EN, text_chapters as TC
    text_of(data_dir, key, item); files = _TEXTS.get('files') or {}
    if not files or not os.path.isdir(TC.folder(data_dir)) or not TC.lists3624(item): return False
    n = TC.assign(files, [(key, item.get('path'), ((item.get('media') or {}).get('metadata') or {}).get('asin'))]).get(key); s = EN.load(os.path.join(data_dir, TC.STATE)).get(n) if n else None
    return bool(n) and not (isinstance(s, dict) and s.get('v') == 'taken' and s.get('f') == files[n]['f'])


def fewer(n, chs):
    """The e-book has at most half as many chapters as the list has entries; F3643: three quarters will do when these are short and all alike ('Todesurteil' 139 entries, 77 chapters; real short chapters are as many as in the e-book: 110 and 111, 83 and 91)."""
    return 2 * n <= len(chs) or 4 * n <= 3 * len(chs) and even(chs, WIDE)


def verdict(data_dir, key, item, chs, aud=None):
    """-> (why, ask): why: these are tracks, proven by the e-book or by Audible's much shorter list, whatever lies at the pauses ('' = not proven); ask: nobody knows yet how many chapters the e-book has, or its list was refused."""
    if not on() or not nameless(chs): return '', False
    n, again = text_of(data_dir, key, item); audible = count(as_list(aud))
    if n and n >= 4: return (f'{WHY}: {len(chs)} entries, the e-book has {n} chapters', again) if fewer(n, chs) and even(chs, WIDE) else ('', again and even(chs, WIDE))
    if audible >= 4 and 2 * audible <= len(chs) and even(chs, WIDE): return f'{WHY}: {len(chs)} entries, Audible has {audible} chapters', True
    l = [float(c.get('end') or 0) - float(c.get('start') or 0) for c in chs]
    if even(chs, WIDE) and sum(l) / len(l) < 330: return f'{WHY}: {len(chs)} entries of {sum(l) / len(l) / 60:.1f} min, all alike', True   # F3643: Audible has the same tracks ('Hawaii' 931, 'Tschick', 'Der dunkle Thron' 500)
    return '', even(chs, WIDE) or len(chs) >= 120 and even(chs, 0.5)   # ('Der Name des Windes': 250 entries, a spread of 0.41; its text says what they are)


def wishes(data_dir, d):
    """The list for the chain: {item id: entries}, only for the text of the e-book."""
    return {k.partition('_')[2]: e.get('n') for k, e in sorted(d.items()) if e.get('ask')}
