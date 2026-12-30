"""F3391-F3394: the chapter list ABS shows does not fit the file, and what does. ABS keeps the list of the old file whenever one is replaced under the same id (its own store is the highest source in all libraries), so the marks inside the new one stay
unseen ('Ishura' 5: 21 chapters that end 67 min early, the file has 24; the drama 'Dawnshard': 4 of 6). Nothing here reads audio or writes; every list is proven on the pauses of the file (sil), nothing is guessed:
  F3391 the file's own marks: real names, or plain numbers when ABS has no better names; never the numbered parts of a download; at least as many marks as ABS has; nine in ten on a pause and not by chance; the last one reaches the end.
  F3392 the list stops where Audible's goes on ('Champion of the Titan Games': 43 chapters, the 44th is the missing 618 s): Audible's further chapters are added.
  F3393 one chapter in the middle is missing and every later mark stands too early by its length ('Debt of Honor' without 43, 3032 s): it comes in at the old mark, the later ones move. Two missing ones in one gap ('The Three-Body Problem' 19 + 20): nothing.
  F3394 the marks are right and nothing knows of further ones (a drama without a list at Audible: 'Forget This Ever Happened'): the last chapter ends with the file.
What follows Audible's own last chapter (a preview, an interview: 'American Gods') stays outside, as ever."""
import re

import chapter_audio as CA

OPEN = 60.0     # s: the list ends this long before the file does
FAILS = 0.6     # share of marks on a pause: below, the list is another file's (as in chapter_check)
PROVEN = 0.9
CHANCE = 1e-6
SAME = 3.0      # s: the same chapter length in two lists
FIT = 15.0      # s: the added chapter is as long as the gap (as close_tail)
RE_NUM = re.compile(rf"(?i)^\s*(?:(?:chapter|kapitel|track|ch\.?)\s*)?(?:#?\s*\d+|{CA._NW_})\s*\.?\s*$")
RE_PARTS = re.compile(r"(?i)\b(?:part|teil|disc|disk|cd|track|file)\s*[#_-]?\d+|^\W*\d+\s*(?:of|von|/)\s*\d+\b|\bd\d+\s*t\d+\b|p\d+\s*$|\d+\s*[-/]\s*\d+\s*$|\d\d:\d\d:\d\d")
_f = lambda c, k='start': float(c.get(k) or 0)
_t = lambda c: re.sub(r'\s+', ' ', str(c.get('title') or '')).strip()


def kind(chs, title=''):
    """'names', 'numbers' (nothing but numbers) or 'parts' (the pieces of a download: the book's name with a number, 'Part 3', '01/67') - what most of the titles are."""
    ts = [_t(c) for c in chs or []]; w = lambda x: ' '.join(re.findall(r"[^\W_]+", str(x or '').lower())); own = w(title)
    if not ts: return 'numbers'
    if CA.numbered_parts(chs) and not all(RE_NUM.match(t) for t in ts): return 'parts'
    part = lambda t: bool(RE_PARTS.search(t)) and len(re.findall(r'[^\W\d_]{4,}', t)) < 3 or bool(own) and re.search(r'\d', t) is not None and own in w(t)
    n = sum(bool(t) and not RE_NUM.match(t) and not part(t) for t in ts); p = sum(part(t) for t in ts)
    return 'parts' if p >= len(ts) / 2 else 'names' if n >= 0.3 * len(ts) else 'numbers'


def file_marks(item):
    """The marks inside the book's only audio file, or [] (several files: ABS builds the list from them)."""
    fs = [f for f in ((item or {}).get('media') or {}).get('audioFiles') or [] if not f.get('exclude')]
    return [c for c in fs[0].get('chapters') or [] if isinstance(c, dict)] if len(fs) == 1 else []


def chance(sil, dur):
    """How much of the book lies at a pause: what a mark set anywhere would hit."""
    ts = range(37, int(dur), 97); return CA.on_pause_share([{'start': 0}, *({'start': t} for t in ts)], sil) if len(ts) else 1.0


def proven(chs, dur, sil):
    n = len(chs or []) - 1; s = CA.on_pause_share(chs, sil) if n >= 3 else 0.0
    return s >= PROVEN and CA._tail(n, round(s * n), chance(sil, dur)) <= CHANCE


def gap(chs, dur): return float(dur or 0) - max((_f(c, 'end') for c in chs or []), default=0.0)


def ordered(chs): return all(_f(a) < _f(b) for a, b in zip(chs, chs[1:]))


def differ(a, b, tol=2.0): return len(a or []) != len(b or []) or any(abs(_f(x) - _f(y)) > tol for x, y in zip(a, b))


def lists(aud): return [(float(s), float(l), str(t or '').strip()) for s, l, t in (aud or [None])[0] or []]


def out(chs, dur):
    """The list as ABS takes it; every chapter ends where the next one starts."""
    return [{'id': i, 'start': round(_f(c), 3), 'end': round(_f(chs[i + 1]) if i + 1 < len(chs) else float(dur), 3), 'title': _t(c) or f'Chapter {i + 1}'} for i, c in enumerate(chs)]


def own_marks3391(item, chs, dur, sil, title='', lang=None):
    """-> (list, why) or (None, why not)."""
    m = file_marks(item)
    if len(m) < 4 or not differ(m, chs): return None, 'the file has no other marks'
    if len(m) < len(chs or []): return None, f"the file has fewer marks ({len(m)})"
    if _f(m[0]) > 1 or not ordered(m) or abs(gap(m, dur)) > 30: return None, "the file's marks do not span it"
    k, k0 = kind(m, title), kind(chs, title)
    if k == 'parts' or k == 'numbers' and k0 == 'names': return None, "the file's marks are " + ('the parts of a download' if k == 'parts' else 'only numbers, the book has names')
    if len(chs or []) > 1 and gap(chs, dur) <= OPEN and gap(chs, dur) >= -30 and CA.on_pause_share(chs, sil) >= FAILS: return None, "the book's list fits"
    if not proven(m, dur, sil): return None, f"the file's marks: only {CA.on_pause_share(m, sil):.0%} at a pause"
    if k == 'numbers': w = 'Kapitel' if str(lang or '').lower().startswith(('german', 'de')) else 'Chapter'; m = [dict(c, title=f'{w} {i + 1}') for i, c in enumerate(m)]
    return out(m, dur), f"the {len(m)} marks inside the file, {CA.on_pause_share(m, sil):.0%} of them at its pauses; the old list of {len(chs or [])} belongs to another file (F3391)"


def lengths(chs): return [_f(b) - _f(a) for a, b in zip(chs, chs[1:])] + [_f(chs[-1], 'end') - _f(chs[-1])]


def goes_on(chs, dur, aud):
    """F3392 without the pauses: Audible's chapters behind ours, or None."""
    a, g = lists(aud), gap(chs, dur)
    if g <= OPEN or len(chs or []) < 4 or len(a) <= len(chs) or not ordered(chs): return None
    more = a[len(chs):]
    if any(abs(x - y[1]) > SAME for x, y in zip(lengths(chs), a)) or abs(sum(l for _, l, _ in more) - g) > FIT or any(l < 0.5 for _, l, _ in more): return None
    return more


def one_missing(chs, dur, aud):
    """F3393 without the pauses: the place of the only chapter Audible has and we do not, or None."""
    a, g = lists(aud), gap(chs, dur)
    if g <= OPEN or len(chs or []) < 8 or len(a) != len(chs) + 1 or not ordered(chs): return None
    l = lengths(chs)[:-1]  # the last one ends where its file did
    hit = [j for j in range(1, len(chs)) if abs(a[j][1] - g) <= FIT and all(abs(x - y[1]) <= (SAME if i else FIT) for i, (x, y) in enumerate(zip(l, a[:j] + a[j + 1:])))]  # the first one may hold a longer opening ('Debt of Honor': 6 s)
    return hit[0] if len(hit) == 1 else None


def open_end(chs, dur, aud): return bool(goes_on(chs, dur, aud)) or one_missing(chs, dur, aud) is not None


def titles(chs, a, title):
    """Audible's names for a list that has none; else its own, the added ones from Audible."""
    return [t for _, _, t in a] if kind(chs, title) != 'names' and all(t for _, _, t in a) else None


def goes_on3392(chs, dur, aud, sil, title=''):
    if not (more := goes_on(chs, dur, aud)): return None, ''
    at, add = max(_f(c, 'end') for c in chs), []
    for _, l, t in more: add.append({'start': at, 'title': t}); at += l
    new = [*chs, *add]
    if not proven(new, dur, sil) or any(CA.on_pause_share([{'start': 0}, c], sil) < 1 for c in add): return None, ''
    if (ts := titles(chs, lists(aud), title)): new = [dict(c, title=t) for c, t in zip(new, ts)]
    return out(new, dur), f"the list stopped {gap(chs, dur):.0f} s before the end: Audible's {len(more)} further chapter{'s' if len(more) > 1 else ''}, all lengths before are the same (F3392)"


def one_missing3393(chs, dur, aud, sil, title=''):
    j = one_missing(chs, dur, aud)
    if j is None or CA.on_pause_share([{'start': 0}, chs[j]], sil) < 1: return None, ''
    g = gap(chs, dur); late = [{'start': 0}, *chs[j:]]; moved = lambda d: [*chs[:j], {'start': _f(chs[j]), 'title': lists(aud)[j][2]}, *(dict(c, start=_f(c) + d) for c in chs[j:])]
    hits = lambda d: CA.on_pause_share([{'start': 0}, *moved(d)[j + 1:]], sil)
    d = max((g + x / 2 for x in range(-int(FIT) * 2, int(FIT) * 2 + 1)), key=lambda d: (hits(d), -abs(d - g))); new = moved(d); n = len(chs) - j
    if not proven(new, dur, sil) or hits(d) < PROVEN or n >= 3 and CA.on_pause_share(late, sil) >= FAILS or not ordered(new) or _f(new[-1]) >= dur - 1: return None, ''
    if (ts := titles(chs, lists(aud), title)): new = [dict(c, title=t) for c, t in zip(new, ts)]
    return out(new, dur), f"'{lists(aud)[j][2]}' was missing: it starts at {_f(chs[j]):.0f} s, the {n} later marks move by {d:.0f} s and sit at the pauses only then ({hits(d):.0%}) (F3393)"


def to_the_end3394(chs, dur, aud, sil):
    if lists(aud) or len(chs or []) < 4 or gap(chs, dur) <= OPEN or not ordered(chs) or CA.RE_CREDITS.match(_t(chs[-1])) or not proven(chs, dur, sil): return None, ''
    return [*(dict(c) for c in chs[:-1]), dict(chs[-1], end=float(dur))], f"the marks sit at the pauses, the last chapter stopped {gap(chs, dur):.0f} s before the end of the file: it ends there now (F3394)"


def due(item, chs, dur, aud=None, changed=False):
    """Is it worth reading the pauses? The file was replaced and has other marks, or the list misses its end and one of the rules may apply."""
    if not dur: return False
    m = file_marks(item); other = len(m) >= max(4, len(chs or [])) and differ(m, chs)
    return other and changed or gap(chs, dur) > OPEN and (other or open_end(chs, dur, aud) or len(chs or []) >= 4 and not lists(aud))


def decide(item, chs, dur, aud, sil, title='', lang=None):
    """-> (list, why) of the first rule that applies, or (None, '')."""
    if not dur or not sil: return None, ''
    if (r := own_marks3391(item, chs, dur, sil, title, lang))[0] and not (kind(file_marks(item), title) == 'numbers' and lists(aud) and CA.decide([], dur, aud, sil)[0]): return r  # Audible's names on the pauses are better than numbers
    for f in (goes_on3392, one_missing3393):
        if chs and (r := f(chs, dur, aud, sil, title))[0]: return r
    return to_the_end3394(chs, dur, aud, sil) if chs else (None, '')
