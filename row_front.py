"""F3395 ('The Accidental Alchemist': its row is 'Mystery', it got its Audible genres three weeks later than the others, and since then 'Literary Fiction' stood in front of both editions; 'The Great Cleric' 5: 'Light Novel'): the genre that stands first in a row stands first in a volume,
too, when a later write of ours took it from there. Only the order: a volume without that genre gets nothing.
Proof, all from our own journal: four volumes or more, three in four of them begin with the genre (never one for an audience: 'Young Adult'); this volume began with it; the write that put another one in front came later than those of three in four of the others. The book's other edition follows.
A volume that was put right stays in the answer (the journal shows the taking and the giving back), else its other edition, held back with the old order, would turn it round again on the next day. `ebook_meta.twin_up1092` asks here, too: one place for the order, whichever step writes.
A volume that never began with the row's genre keeps its order (Discworld's 'The Wee Free Men': Humorous, Fantasy). genre_order.heads (F2647) decides between the KINDS of book by votes; 'LitRPG', 'Light Novel' and 'Literary Fiction' are none of them."""
import json, os

LEAST, SHARE = 4, 0.75
COPY = 'ebook_twin725'  # the audiobook's genres copied to its e-book: no write of its own, it proves nothing ('Welcome to Hell': the audiobook got 'Science Fiction' in front for a reason, the row of e-books still began with 'Fantasy', and the copy was turned round in the same run)
_TURNS = {}


def first(genres):
    from abs_series import genre_key
    return next((genre_key(g) for g in genres or () if isinstance(g, str) and g), '')


def turns(A):
    """{key: (time, what stood first before)} of the last write that changed the first genre; when it gave the front back to a genre: (time, before, (time it had been taken, the genre, time of the change before that)). A copy of the audiobook's (COPY) takes nothing: before = ''. Read again only when the journal has grown."""
    from abs_series import journal_lines
    p = getattr(A, 'CHANGES_FILE', ''); now = (p, os.path.getsize(p) if p and os.path.isfile(p) else 0)
    if _TURNS.get('at') != now:
        t, und = {}, A._undone_ids()
        try:
            for l in journal_lines(p, '"genres"'):
                try: e = json.loads(l)
                except ValueError: continue
                if not isinstance(e, dict) or e.get('field') != 'genres' or e.get('dry_run') or f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in und: continue
                o, n = (first(e.get(x)) if isinstance(e.get(x), list) else '' for x in ('old', 'new'))
                if o != n: t.setdefault(e.get('key'), []).append((str(e.get('ts') or ''), '' if e.get('source') == COPY else o, n))
        except OSError: pass
        for k, ts in t.items():
            i = next((i for i in range(len(ts) - 2, -1, -1) if ts[i][1] == ts[-1][2] != ''), None)
            t[k] = ts[-1][:2] if i is None else (*ts[-1][:2], (ts[i][0], ts[-1][2], ts[i - 1][0] if i else ''))
        _TURNS.clear(); _TURNS.update(at=now, t=t)
    return _TURNS['t']


def fronts(A, rows):
    """rows: [(key, library, work, [series], genres)] of all books -> {key: the genre key that goes to the front}."""
    from abs_series import AUDIENCE_GENRES, KIDS845, genre_key
    by, works, hit = {}, {}, {}
    for r in rows:
        if not first(r[4]): continue
        works.setdefault(r[2], []).append(r)
        for s in dict.fromkeys(r[3]): by.setdefault((r[1], s), []).append(r)
    stay = {}  # put right before: another row of the volume does not turn it round again
    has = lambda r, g: g in {genre_key(x) for x in r[4] if isinstance(x, str)}
    for vs in by.values():
        if len(vs) < LEAST: continue
        n = {}
        for r in vs: n[first(r[4])] = n.get(first(r[4]), 0) + 1
        g = max(sorted(n), key=n.get)
        if n[g] < SHARE * len(vs) or g in AUDIENCE_GENRES or g in KIDS845: continue
        t = turns(A); back = lambda r: (t.get(r[0]) or ())[2:3]  # given back: ((taken, genre, before),)
        came = {r[0]: back(r)[0][2] if back(r) and back(r)[0][1] == g else t.get(r[0], ('',))[0] for r in vs if first(r[4]) == g}
        for r in vs:
            if not has(r, g): continue
            here = first(r[4]) == g
            if here and not back(r): continue
            at, was = back(r)[0][:2] if here else t.get(r[0], ('', ''))[:2]
            others = [o for k, o in came.items() if k != r[0]]
            if at and was == g and sum(o < at for o in others) >= SHARE * len(others): (stay if here else hit)[r[0]] = (g, r[2])
    hit.update(stay); out = {k: g for k, (g, _) in hit.items()}
    for g, w in list(hit.values()):
        for r in works.get(w) or ():
            if has(r, g): out.setdefault(r[0], g)  # the one that has it in front already, too: its other edition is copied to it
    return out


def front(genres, g):
    """The same genres, g first."""
    from abs_series import genre_key
    i = next((i for i, x in enumerate(genres or ()) if isinstance(x, str) and genre_key(x) == g), 0) if g else 0
    return [genres[i], *genres[:i], *genres[i + 1:]] if i else genres
