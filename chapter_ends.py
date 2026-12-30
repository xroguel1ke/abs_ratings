"""F3384: chapters that cannot be right whatever the book is: they start where the file ends, or they stand from 0 to 0 in front of the first one. Imports nothing of abs_ratings
(chapter_check, embed_new and the tasks use it). Headings without length inside the book ('Part Two') stay: they tell the listener where he is."""
import re
from datetime import datetime
from settle import PAST_END

END = 0.2      # s: a chapter that starts this close to the end holds nothing
OVER = 30      # s over the end are usual (rounding, as chapters_poor)
NEAR = 1.0     # s: the same start in two lists
LEAST = 5      # so many other starts must agree before Audible's list puts misplaced ones right
SOURCE = 'chapter_ends'
_f = lambda c, k: float(c.get(k) or 0)


def cand1140(fp):
    """The candidate of a 'past the end' entry: with the time of the file, a decision counts for that file only (F1140)."""
    fp = str(fp or '').split('|'); t_ = fp[2] if len(fp) > 2 else ''
    return f"{PAST_END} {datetime.fromtimestamp(int(t_)).strftime('%Y-%m-%d %H:%M') if t_.isdigit() else t_ or fp[0]}"


def same_second(chs): return any(abs(_f(b, 'start') - _f(a, 'start')) < 0.001 for a, b in zip(chs, chs[1:]))


def zero_first(chs): return len(chs) > 1 and _f(chs[0], 'start') < 0.001 and _f(chs[0], 'end') < 0.001 and _f(chs[1], 'start') < 0.001


def suspect(chs, dur):
    """Cheap look: is there anything for tidy()?"""
    try:
        return bool(chs and dur) and (same_second(chs) or zero_first(chs) or any(_f(c, 'start') >= dur - END for c in chs) or max(_f(c, 'end') for c in chs) > dur + OVER
                                      or len(chs) == 1 and _f(chs[0], 'end') <= _f(chs[0], 'start') + 0.001)
    except (TypeError, ValueError, AttributeError): return False


def from_audible(chs, dur, aud):
    """Two chapters at the same second: Audible's list, when it has as many chapters, every start of the book is one of its starts (1 s) and only the doubled ones are missing. Else None."""
    a = [(float(s), str(t or '').strip()) for s, _, t in (aud or [None])[0] or []]
    if not same_second(chs) or len(a) != len(chs) or any(y[0] - x[0] < 0.5 for x, y in zip(a, a[1:])) or not all(t for _, t in a) or a[-1][0] >= dur - END: return None
    own = [_f(c, 'start') for c in chs]; one = [s for i, s in enumerate(own) if not i or s - own[i - 1] >= 0.001]
    if len(one) < LEAST or any(min(abs(s - x) for x, _ in a) > NEAR for s in own): return None
    lost = [s for s, _ in a if min(abs(s - x) for x in own) > NEAR]
    if len(lost) != len(own) - len(one): return None
    return [{'id': i, 'start': s, 'end': a[i + 1][0] if i + 1 < len(a) else float(dur), 'title': t} for i, (s, t) in enumerate(a)]


def tidy(chs, dur, aud=None, wait=False):
    """-> (new list, what was done) or (None, ''). aud: Audible's list of the book's own product. wait: that list is not known yet, the first chapter keeps its place until it is."""
    if not suspect(chs, dur): return None, ''
    dur = float(dur)
    if (new := from_audible(chs, dur, aud)): return new, "two chapters stood at the same second: Audible's list, all other starts agree"
    out, did = [dict(c) for c in chs], []
    while not wait and zero_first(out): did.append(f"'{out[0].get('title')}' from 0 to 0 goes"); out = out[1:]
    n_ = sum(_f(c, 'start') >= dur - END for c in out)
    if n_ and n_ < len(out): out = [c for c in out if _f(c, 'start') < dur - END]; did.append(f'{n_} that start{"s" if n_ == 1 else ""} at or behind the end of the file go{"es" if n_ == 1 else ""}')
    else: n_ = 0
    if out[-1:] and _f(out[-1], 'start') < dur - END and (n_ or _f(out[-1], 'end') > dur + OVER or len(out) == 1 and _f(out[0], 'end') <= _f(out[0], 'start') + 0.001):
        if not n_: did.append('the last one ends with the file')
        out[-1]['end'] = dur
    if not did: return None, ''
    for i, c in enumerate(out): c['id'] = i; c['end'] = min(_f(c, 'end'), dur)
    return out, '; '.join(did)
