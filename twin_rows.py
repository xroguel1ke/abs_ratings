"""F2686 ('From a Certain Point of View: The Empire Strikes Back'): the e-book had 'Star Wars: From a Certain Point of View' #2 + 'Star Wars'; its audiobook came with Audible's bare 'Star Wars', and the twin step wrote that over it. A franchise's
umbrella series says less than the numbered sub-series, never something else: a book with nothing but the umbrella takes its place in the sub-series when the other kind of the same book stands there, or its own Hardcover record (same title) names it
with a whole number. Only a sub-series of which other volumes are here, only a free number, both directions, also for a new book. twin_up1092 asks kept() before it copies the audiobook's series."""
import logging, re

SOURCE = 'twin_row2686'


def _full(t): return re.sub(r'\W+', ' ', re.sub(r'\([^()\d]*\)', ' ', str(t or ''))).strip().lower()  # review: '(Star Wars)' says nothing, '(Part 2 of 2)' / '(2 of 2)' is another piece than part 1


def _bare(Q, series): return bool(series) and all(Q.umbrella_series692(n) and not str(q or '').strip() for n, q in series)


def _part(Q, n):
    """'Star Wars: From a Certain Point of View' -> 'from a certain point of view'"""
    c = Q.franchise_series692(n); return _full(c[2].split(': ', 1)[1]) if c and c[0] == 'sub' and ': ' in str(c[2]) else ''


def of_hardcover(E, Q, title, facts):
    """(part, '2') of the book's own Hardcover record, or None"""
    sp = (facts or {}).get('sp') or (); q = E.num(sp[1]) if len(sp) > 1 and sp[1] is not None else ''
    return (p, q) if q.isdigit() and int(q) > 0 and _full(facts.get('t')) == _full(title) and (p := _part(Q, sp[0])) else None


def rows(E, Q, books):
    """{name of a sub-series: {number: {(whole title, language)}}} and the authors of each volume. books: [(key, title, authors, [(series, number)], language)]"""
    out = {}
    for k, t, au, ser, la in books:
        for n, q in ser:
            if q and (_part(Q, n)): out.setdefault(n, {}).setdefault(E.num(q), []).append((k, _full(t), {E.fold(a) for a in au}, la))
    return out


def place(E, Q, book, facts, R):
    """[(series, number), ...] for a book that has only the umbrella, or None."""
    k, t, au, ser, la = book
    if not _bare(Q, ser): return None
    want, me = {}, {E.fold(a) for a in au}; hc = of_hardcover(E, Q, t, facts)
    for n, vol in R.items():
        u = next((u for u, _ in ser if n.lower().startswith(u.lower() + ': ')), '')
        if not u or len({x[1] for v in vol.values() for x in v} - {_full(t)}) < 1: continue
        for q, v in vol.items():
            if any(x[1] == _full(t) and x[2] & me and x[3] == la for x in v): want.setdefault((n, q), 'twin')
        if hc and hc[0] == _part(Q, n): want.setdefault((n, hc[1]), 'hardcover')
    if len(want) != 1: return None
    (n, q), = want
    if any(x[1] != _full(t) and x[3] == la for x in R[n].get(q, [])) or not re.fullmatch(r'\d+(?:\.\d+)?', q): return None  # another book has this number
    new = Q.franchise_fixed_series693(t, au, None, [{'name': n, 'sequence': q}, *({'name': u, 'sequence': None} for u, _ in ser)], [])  # the owner's fixed lists (High Republic) decide before this
    return [(x['name'], str(x.get('sequence') or '')) for x in new] if any(x['name'] == n for x in new) else None


def kept(A, E, Q, key, akey, em, up):
    """The series list for the e-book when `up` (the audiobook's) is only the umbrella of the numbered sub-series the e-book has and Hardcover proves; else `up`."""
    if not _bare(Q, [(s.get('name'), s.get('sequence')) for s in up or []]): return up
    hc = {x for k in (key, akey) if (x := of_hardcover(E, Q, em.get('title'), A.hc_facts(k)))}; have = {str(s['name']).lower() for s in up}
    mine = [{'name': s['name'], 'sequence': s['sequence']} for s in em.get('series') or [] if s.get('name') and s.get('sequence') and (_part(Q, s['name']), E.num(s['sequence'])) in hc and any(str(s['name']).lower().startswith(u + ': ') for u in have)]
    return [*mine, *up] if mine and any(x['name'] == mine[0]['name'] for x in Q.franchise_fixed_series693(em.get('title'), [], None, mine, [])) else up


def run(A, E, books, dry, st, only=None):
    """books: [(library, item)] of all libraries; only: item ids of a quick run. -> books written"""
    import abs_series as Q; by, row, n_ = {}, [], 0
    for l, it in books:
        m = (it.get('media') or {}).get('metadata') or {}
        if it.get('isMissing') or not m.get('seriesName'): continue
        k = f"{l}_{it['id']}"; by[k] = (l, it); row.append((k, str(m.get('title') or ''), E.author_list732(m.get('authorName')), A.split_series_name(m['seriesName'], E.lib_series_names732(l)), E.lang_of(m.get('language')) or 'english'))
    R = rows(E, Q, row)
    to = {b[0]: new for b in row if R and _bare(Q, b[3]) and (new := place(E, Q, b, A.hc_facts(b[0]), R))}; claim = {}
    for b in row:
        if b[0] in to: claim.setdefault((*to[b[0]][0], b[4]), set()).add(_full(b[1]))
    for b in row:  # review: two books without a place that name the same number (Hardcover has it twice): nobody gets it, also when only one of them is in this run
        l, it = by[b[0]]
        if only is not None and it['id'] not in only or not (new := to.get(b[0])) or len(claim[(*new[0], b[4])]) > 1: continue
        try:
            f = E.full(it['id']); em = f['media']['metadata']; cur = em.get('series') or []; up = [{'name': n, 'sequence': q or None} for n, q in new]; j = A.journal_last(b[0], 'series') or {}
            tags = Q.expand_locks({x.strip() for x in [*(f['media'].get('tags') or []), *(it['media'].get('tags') or [])] if isinstance(x, str)})
            if {'lock_all', 'lock_series', 'lock_metadata'} & tags or 'series' in (A.MANUAL_FIELDS.get(b[0]) or {}) or (A.OVERRIDES.get(b[0]) or {}).get('ignore') or not _bare(Q, [(s.get('name'), s.get('sequence')) for s in cur]): continue
            if A.without_user_dropped_series(b[0], up, cur) != up or j.get('source') not in (E.TWIN_SOURCE, SOURCE) and E.taken_off1161(b[0], E.series_key732(new[0][0])) or E.left1900(b[0], up, em, SOURCE) is None: continue
            if dry and not A.DRY_RUN or A.abs_update(it['id'], b[0], em.get('title'), {'series': up}, em, SOURCE):
                n_ += 1; it['media']['metadata']['seriesName'] = ', '.join(f"{n} #{q}" if q else n for n, q in new)
                logging.info(f"   📚 '{em.get('title')}': series {', '.join(str(s.get('name')) for s in cur)} -> {it['media']['metadata']['seriesName']} (its place beside the other volumes)")
        except Exception as e: logging.warning(f"   📚 '{b[1]}': place in the sub-series failed ({type(e).__name__}: {e})")
    if n_: st['rows2686'] = st.get('rows2686', 0) + n_
    return n_
