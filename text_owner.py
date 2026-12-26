"""F2630, F2631, F2633 (live sample 3, 2026-12-26): a description that is not this book's. Only e-books (an audiobook's text comes with its own Audible product), three kinds, each with proof out of what is stored here:
  copy     'The Wandering Inn (Web)' 3 - 7 all carried the text of volume 1: the file of a web novel repeats one text in every volume. Only series marked '(Web)'; a publisher's text for a whole series ('Weirkey', 'Dragon Heart') fits every volume and stays.
  foreign  'Gods of War' had the text of the science fiction novel 'Warchild', 'Fractured Earth' that of 'Soul Music', 'Three Men on the Bummel' that of 'Three Men in a Boat'. The text shares no rare word with that of the book's own audiobook here, names neither title, author
           nor series, AND shows whose it is: a name that only one other author's books here have, the title of another book by the same author, or creatures of science fiction / fantasy in a book whose genres and audiobook know none. Hardcover repeats such
           texts, so it is no witness for them. Without the audiobook's text nothing is judged.
  note     'First published in Great Britain in 2016 by ... as: ...': a line of a library's catalogue instead of a text; 'This hardcover edition of the classic tale of ...': an advertisement for one edition .
The book gets its audiobook's text (made fit for readers) or Hardcover's when that is another one; without any a copy or a note goes and the ratings stay, a foreign text or an advertisement stands until there is one. text_owner2630.json keeps the fingerprint of the refused text: guard() keeps every source from writing it back."""
import collections, hashlib, logging, os, re

FILE = 'text_owner2630.json'
SOURCE = 'text_owner2630'
OWN = ('applied:', 'manual', 'review', 'book_page')
STATE = {}  # {library_item: {'t': title, 'no': [fingerprints of refused texts], 'why': kind}}
RE_NOTE = re.compile(r'First published in [^\n!?]{3,60}(?:19|20)\d\d by [^\n!?]{3,80}? as: [^\n!?]{3,160}')
RE_ADVERT = re.compile(r'(?:This|The) (?:hardcover|paperback|illustrated|collectible|deluxe) edition of (?:the|this) (?:classic|beloved) (?:tale|story|novel|book)\b')
RE_STRANGE = re.compile(r'(?i)\b(aliens?|spaceships?|starships?|human race|galaxy|galactic|space ?station|cyborgs?|androids?|interstellar|wizards?|sorcerers?|dragons?|elves|goblins?|dungeons?)\b')
RE_FANTASTIC = re.compile(r'Fantas|Science Fic|Horror|LitRPG|Light Novel|Space|Supernat|Paranormal|Myth|Fairy|Magic|Dystop|Alternate|Steampunk|Dragon|Apocal|Children|Humor')
RE_WEB = re.compile(r'(?i)\s*\(web\)\s*$')
RE_BRACKET = re.compile(r'\s*\(([^()]+)\)')
LEAST = 150  # letters of a text that can be judged


def load(A):
    STATE.clear(); d = A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), track=False)
    STATE.update({k: e for k, e in (d.items() if isinstance(d, dict) else ()) if isinstance(e, dict) and isinstance(e.get('no'), list)})


def mark(A, html):
    """The fingerprint of a text: its letters, without the rating block."""
    t = re.sub(r'\W+', '', A._plain_text(A.RE_RATING_BLOCK.sub('', html or ''))).lower()
    return hashlib.sha1(t.encode('utf-8', 'replace')).hexdigest()[:12] if t else ''


def refused(A, key, html):
    """This text was found to be another book's here before."""
    e = STATE.get(key); return bool(e and html and mark(A, html) in e['no'])


def asks(key):
    """F2649: this book lost its text here and has none since: the sources are asked at once, not 60 days after its last turn (ebook_meta.text_due829)."""
    return bool((STATE.get(key) or {}).get('ask'))


def asked(A, key):
    if asks(key): STATE[key].pop('ask'); A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), dict(STATE))


def with_ratings(A, body, html):
    """body with the rating block of html, letter for letter."""
    b = A.RB.cut(html or ''); t = A.build_description(body or '', {}, {})
    return A.RB.join(t, b[1], A.RB.side(html) or A.RATING_POSITION) if b else t


def guard(A, key, up, old, source=''):
    """The updates without a text that was refused here before; new ratings beside it are written with the text that stands."""
    e = STATE.get(key)
    if not e or not up.get('description') or str(source).startswith(OWN) or not refused(A, key, up['description']): return up
    up = dict(up); cur = (old or {}).get('description') or ''
    n = with_ratings(A, A.RE_RATING_BLOCK.sub('', cur) if mark(A, cur) not in e['no'] else '', up['description'])
    if A.normalize_desc(n) == A.normalize_desc(cur): up.pop('description')
    else: up['description'] = n
    return up


def words(fold, t): return set(re.findall(r'[^\W\d_]{4,}', fold(t)))


def names(t):
    """Words with a capital inside a sentence: names."""
    return {w for w in re.findall(r"(?<=[a-zäöüß,;] )[A-ZÄÖÜ][\w'’-]{4,}", t)}


def copies(rows, same):
    """rows: [{'k', 'ti', 'web': [(series, number)], 'nos': [(series without '(web)', number)], 'p' (plain text)}] -> {key: title or number of the volume whose text it has}: volume 2 and later of a web series with the text of volume 1 of the series,
    or with one text on three volumes and more."""
    ser, first, out = collections.defaultdict(list), collections.defaultdict(list), {}
    for r in rows:
        if len(r['p']) < LEAST: continue
        for n, q in r['nos']:
            if q == 1: first[n].append(r)
        for n, q in r['web']: ser[n].append((q, r))
    for n, v in ser.items():
        for q, r in v:
            if q is None or q <= 1: continue
            a = next((x for x in first[n] if x is not r and same(r['p'], x['p'])), None); m = [p for p, x in v if x is not r and p != q and same(r['p'], x['p'])]
            if a or len(m) >= 2: out[r['k']] = a['ti'] if a else 'the volumes ' + ', '.join(f'{p:g}' for p in sorted(x for x in m if x is not None))
    return out


def strangers(rows, fold):
    """rows: [{'k', 'p' plain text, 'twin' plain text of its audiobook or '', 'own' [title, author, series ...], 'au' (key of the first author), 'ti' (title), 'g' [genres], 'l' library, 'eb' (it is an e-book)}] -> {key: (kind of the proof, what)}"""
    df, by, mine, out = collections.Counter(), collections.defaultdict(lambda: collections.defaultdict(set)), collections.defaultdict(list), {}
    flat = lambda t: ' ' + ' '.join(re.findall(r'\w+', fold(t))) + ' '
    for r in rows:
        r['w'] = words(fold, r['p']); df.update(r['w']); mine[r['au']].append(r)
        for x in names(r['p']): by[x][r['au']].add(fold(r['ti']))
    low = lambda w: {x for x in w if df[x] < 0.02 * len(rows)}
    for r in rows:
        if not r['eb'] or len(r['p']) < LEAST or len(r['twin']) < LEAST: continue
        tw = words(fold, r['twin'])
        if len(low(tw)) < 4 or low(r['w']) & low(tw): continue  # the audiobook's text has to say something itself
        f = flat(r['p'])
        if flat(r['ti']) in f or any(flat(x) in f for x in r['own'][2:]): continue
        other = [x for x in mine[r['au']] if fold(x['ti']) != fold(r['ti']) and flat(x['ti']) not in flat(r['ti']) and flat(r['ti']) not in flat(x['ti'])]
        # the title of another book of this author, or what stands in brackets behind it ('Three Men in a Boat (To Say Nothing of the Dog)')
        if t := next((x['ti'] for x in other for y in (RE_BRACKET.sub('', x['ti']), *RE_BRACKET.findall(x['ti'])) if len(fold(y).split()) >= 3 and flat(y) in f), None): out[r['k']] = ('title', t); continue
        if flat(r['own'][1]) in f or low(set().union(*(words(fold, x) for x in r['own']))) & r['w']: continue
        z = [x for x in names(r['p']) if len(p := list(by[x])) == 2 and r['au'] in p and by[x][r['au']] == {fold(r['ti'])} and len(by[x][next(a for a in p if a != r['au'])]) >= 5]
        if z: out[r['k']] = ('name', ', '.join(sorted(z)[:4])); continue
        s = {x.lower() for x in RE_STRANGE.findall(r['p'])}
        if len(s) >= 2 and r['g'] and not RE_FANTASTIC.search(' '.join(r['g'])) and not RE_STRANGE.search(r['twin']): out[r['k']] = ('kind', ', '.join(sorted(s)))
    return out


def rows_of(A, E, ebooks, audio):
    """The listing as rows of strangers() and copies()."""
    md = lambda it: (it.get('media') or {}).get('metadata') or {}; twins, out = collections.defaultdict(list), []
    text = lambda m: re.sub(r'\s+', ' ', A._plain_text(A.RE_RATING_BLOCK.sub('', m.get('description') or ''))).strip()
    tk = lambda m: (E.core_title(m.get('title')), E.surname(str(m.get('authorName') or '').split(',')[0]), E.lang_of(m.get('language')))
    for l, it in audio:
        m = md(it); twins[tk(m)].append((it, m)); f = E.folder_key739(it.get('path'))
        if f: twins[('__folder__', f)].append((it, m))
    for eb, ls in ((True, ebooks), (False, audio)):
        for l, it in ls:
            m = md(it); ser = A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l)); t = []
            if eb: t = [x for x in twins.get(('__folder__', E.folder_key739(it.get('path'))), ()) if E.lang_of(x[1].get('language')) == E.lang_of(m.get('language'))] or twins.get(tk(m), [])
            t = t[0] if len(t) == 1 and E.same_volume767(m.get('title'), t[0][1].get('title')) else (None, {})
            out.append({'k': f"{l}_{it['id']}", 'l': l, 'it': it, 'm': m, 'eb': eb, 'p': text(m), 'twin': text(t[1]), 'tm': t[1], 'own': [m.get('title') or '', m.get('authorName') or '', *(n for n, _ in ser)], 'au': E.surname(str(m.get('authorName') or '').split(',')[0]),
                        'ti': m.get('title') or '', 'g': m.get('genres') or [], 'web': [(RE_WEB.sub('', n.lower()), A.num849(q)) for n, q in ser if eb and RE_WEB.search(n)], 'nos': [(RE_WEB.sub('', n.lower()), A.num849(q)) for n, q in ser]})
    return out


def judge(A, E, rows):
    """-> {key: (kind, what)}"""
    import settle as RL
    by = {r['k']: r for r in rows}; out = {k: ('copy', v) for k, v in copies(rows, RL.same_text).items()}
    for k, v in strangers(rows, E.fold).items(): out.setdefault(k, ('foreign', f'{v[0]}: {v[1]}'))
    for r in rows:
        if r['eb'] and RE_NOTE.fullmatch(r['p']): out.setdefault(r['k'], ('note', 'a line of a library catalogue'))
        elif r['eb'] and RE_ADVERT.match(r['p']): out.setdefault(r['k'], ('advert', 'an advertisement for one edition'))
    return out


def own_text(A, E, r, no, taken):
    """The audiobook's text without the listening, else Hardcover's when it is not the refused one -> HTML or ''."""
    src = [A.desc_tidy940(x) for x in (A.RE_RATING_BLOCK.sub('', r['tm'].get('description') or ''), E.hc_kept942(r['k']) or '') if x and mark(A, x) not in no]
    return next((t for s in src if (t := E.text_from942(A.RE_RATING_BLOCK.sub('', r['m'].get('description') or ''), r['m'].get('language'), True, [s], 'foreign', taken)[0]) and mark(A, t) not in no), '')


def run(A, E, ebooks, audio, dry, st, only=None):
    import abs_series as Q
    from main_fields import held_
    rows = rows_of(A, E, ebooks, audio); bad = judge(A, E, rows); by = {r['k']: r for r in rows}; new, gone = {}, []
    marks = collections.defaultdict(set)
    for r in rows:
        if r['eb'] and r['p']: marks[mark(A, r['m'].get('description'))].add(r['k'])
    for k, (kind, what) in bad.items():
        r = by[k]; it = r['it']; cur = r['m'].get('description') or ''
        if only is not None and it['id'] not in only or held_(A, Q, k, it, 'description'): continue
        j = A.journal_last(k, 'description') or {}
        if str(j.get('source') or '').startswith(OWN): continue  # your own text
        no = {mark(A, cur), *(STATE.get(k) or {}).get('no', ())}; t = own_text(A, E, r, no, lambda h: bool(marks.get(mark(A, h), set()) - {k}))
        if not t and kind in ('advert', 'foreign'): continue  # 'Three Men on the Bummel': its audiobook's text speaks of the reader throughout
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if mark(A, em.get('description')) != mark(A, cur) or held_(A, Q, k, it, 'description', f_['media'].get('tags')): continue
        d = with_ratings(A, t, em.get('description'))
        if A.undone_before(k, 'description', d) or not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'description': d}, em, SOURCE)): continue
        r['m']['description'] = d; st['text_owner'] = st.get('text_owner', 0) + 1; new[k] = {'t': em.get('title'), 'why': kind, 'no': sorted(x for x in no if x), **({} if t else {'ask': True})}
        logging.info(f"   📕 '{em.get('title')}': description was not this book's ({kind} - {what}) -> {'the text of its own edition' if t else 'empty, no text of its own found'}")
    if only is None: gone = [k for k in STATE if k.partition('_')[0] in {l for l, _ in ebooks} and k not in by]
    if (new or gone) and not dry and not A.DRY_RUN:
        STATE.update(new)
        for k in gone: STATE.pop(k, None)
        A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), dict(STATE))
    return len(new)
