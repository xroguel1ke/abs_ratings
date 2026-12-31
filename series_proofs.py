"""F1610-F1616, F1800-F1804 (reading of the stock 2026-12-25): series, numbers and the authors of an anthology that every source repeats and the library itself proves wrong - judged per KIND of error, never per book.
run() looks at the listing of all books right after main_fields.run() (new audiobooks: new_audio()), asks nobody outside. Each rule needs stored evidence of its own; plan() is pure. A work is judged once with the
answers of ALL its editions, so the audiobook and the e-book never get two answers. What was settled stands in series_proofs1610.json ('was' -> 'now'); guard() keeps Audible, Hardcover, the folder and the twin
step from writing it back. The proof is made again in every run as if the old value still stood ('was' put back in): when it is gone (a volume of the own series turns up in the other one, Hardcover names it) the entry goes, too -
but not because an answer it rests on ('by') is missing now: a source that is out says nothing."""
import collections, io, logging, os, re, zipfile

FILE = 'series_proofs1610.json'
SOURCE = 'series_proofs1610'
OWN = ('applied:', 'manual', 'review', 'book_page', 'series_page')
STATE = {}  # {library_item: {'t': title, 'was': [[series, number]], 'now': [[series, number]], 'ren': {old name: new name}, 'noau': [name keys]}}
RE_RANGE = re.compile(r'(\d+(?:\.\d+)?)\s*[-–]\s*(\d+(?:\.\d+)?)')
RE_MANY = re.compile(r'(?i)\b(?:novellas|novelettes|novels|stories|collection|omnibus|bind-?up|box(?:ed)? ?set)\b')
RE_HERO = re.compile(r"(?i:an?) ([A-Z]\S+ [A-Z]\S+) (?i:short story|mystery)")
RE_VOLUME = re.compile(r'(?i)\b(?:book|volume|vol|part|band|buch|teil)\b\W*(?:\d|one\b|two\b|three\b|four\b|five\b|six\b)')  # 'Book Three of Memory, Sorrow, and Thorn': one volume, whatever else the line says
RE_CYCLE = re.compile(r'(?i)\b(?:trilogy|trilogie|saga|series|reihe|sequel|prequel|fortsetzung)\b')

RE_ORDER1781 = re.compile(r'(?i)\s*[(\[](chron|publi)\w*(?:\s+order)?[)\]]$')
RE_LINE1782 = re.compile(r"(?i)an? (?:novel|story|tale) (?:of|from|in) (?:the )?(\S.*)")
_HELP1783 = r'(?:foreword|afterword|introduction|preface|vorwort|nachwort|geleitwort|einleitung)'


def turned1781(works, held):
    """F1781 ('Woolsey-Ferriday': Lilac Girls 2016 #3, Lost Roses 2019 #2, Sunflower Sisters 2021 #1): a series counted by the time of its story, from its last book back to its first. Audible keeps two orders ('[chronological order]' 3,
    '[published order]' 1). Most series stay in the order their folders have ('Jack Ryan', 'Drenai', "Ranger's Apprentice"); this one is taken only when ALL volumes 1 .. n (3+) run against the years of publication, Audible's verified record of one
    shows both orders, ours as the chronological one, and every other volume has its place in the order of publication from that same record or from Hardcover; one answer that says otherwise ends it. Once turned, only the volumes that were counted then
    are looked at: a fourth book took the proof away and Audible wrote the old numbers back. -> {series key: ({work: number}, [proofs])}"""
    out = {}
    for k, ws in held.items():
        if done := {w for w in ws if any(k in r.get('turn', ()) for r in works[w])}:
            top = max(int(q) for w in done for q in ws[w] if q.isdigit()) if any(q.isdigit() for w in done for q in ws[w]) else 0; taken = {q for w in done for q in ws[w]}
            ws = {w: q for w, q in ws.items() if w in done or len(q) == 1 and not q & taken and (x := next(iter(q))).isdigit() and int(x) <= top}
        num = {w: next(iter(q)) for w, q in ws.items() if len(q) == 1 and re.fullmatch(r'\d+', next(iter(q)))}; n = len(ws)
        if n < 3 or len(num) != n or sorted(map(int, num.values())) != list(range(1, n + 1)): continue
        year = {w: {r.get('y') for r in works[w]} for w in ws}
        if any(len(y) != 1 or not re.fullmatch(r'\d{4}', str(next(iter(y)))) for y in year.values()) or len({next(iter(y)) for y in year.values()}) != n: continue
        rank = {w: str(i) for i, w in enumerate(sorted(ws, key=lambda w: next(iter(year[w]))), 1)}
        if any(int(num[w]) != n + 1 - int(rank[w]) for w in ws): continue
        both, by, sure = False, set(), 0
        for w in ws:
            hc = {q for r in works[w] for _, q in r['hc'] if q}; ok = hc == {rank[w]}
            if hc and not ok: break
            if ok: by |= {'h:' + r['k'] for r in works[w] if r['hc']}
            for r in works[w]:
                o = {m[1].lower(): q for s, q in (r['a'] or {}).get('ser', ()) if (m := RE_ORDER1781.search(s)) and _fold(s[:m.start()]) == k}
                if len(o) == 2:
                    if o != {'chron': num[w], 'publi': rank[w]}: break
                    both = ok = True; by.add('a:' + r['k'])
            else: sure += ok; continue
            break
        if both and sure == n: out[k] = (rank, sorted(by))
    return out


def line_names1782(rows, held, key, all_):
    """F1782 ("A Novel from Hell's Library", 'A Novel of the Malazan Empire'): the line on the cover, which Audible keeps as the name of the series; Hardcover calls the same series "Hell's Library" / 'Novels of the Malazan Empire'. Its name is taken when
    it names the same series at the same number for two volumes or more and at every volume it has an answer for, one name only, with all words of the line in it. Volumes that carry the right name already (a new one gets it through the alias) join when they are the same author's and none of them has the number of another
    book. Once settled the name stays while Hardcover still has it at one volume: a new one without a number or with another one split the series in two and gave the other names free. -> {series key: (name, [proofs])}"""
    out, names = {}, {}
    for r in rows:
        for n, q in r['ser']:
            if m := RE_LINE1782.fullmatch(n): names.setdefault(key(n), (m[1], []))[1].append((r, q))
    for k, (core, vols) in names.items():
        got, by, works, odd = {}, set(), {}, False; done = {b for r, _ in vols for a, b in (r.get('ren') or {}).items() if key(a) == k}; done = next(iter(done)) if len(done) == 1 else ''
        for r, q in vols:
            hit = {h for h, p in r['hc'] if q and p == q}; odd = odd or bool(r['hc'] and not hit)
            for h in hit: got.setdefault(key(h), set()).add(h); works.setdefault(key(h), set()).add(r['w'])
            if hit: by.add('h:' + r['k'])
        if done and key(done) in got: out[k] = (done, sorted(by)); continue
        if odd or len(got) != 1 or len(works[next(iter(got))]) < 2: continue
        new = max(next(iter(got.values())), key=lambda h: (sum(c.isupper() for c in h), h)); nk = key(new)
        if RE_LINE1782.fullmatch(new) or not new[:1].isupper() or nk == k or not set(key(core).split()) <= set(nk.split()): continue
        ours = {a for r, _ in vols for a in r['au']}
        if any(not ours & {a for r in all_[w] for a in r['au']} or any(w != x and w[-1] == x[-1] and q & p - {''} for x, p in held[k].items()) for w, q in held.get(nk, {}).items()): continue
        out[k] = (new, sorted(by))
    return out


def helper1783(docs, name, fold):
    """F1783: one of the book's own texts begins 'Afterword / John le Carré': he wrote that, not the book."""
    n = fold(name); return bool(n) and any(re.match(rf'(?:{_HELP1783} ){{1,3}}(?:(?:by|von) )?{re.escape(n)}(?: |$)', fold(t)[:300]) for t in docs)


def joint1783(docs, first, name, fold):
    """F1783, second review: the title or copyright page has both as authors ('Terry Pratchett and Stephen Baxter'): whoever wrote the afterword of his own book as well stays, even when Hardcover and the file's record left him out."""
    a, b = re.escape(fold(first)), re.escape(fold(name)); rx = re.compile(rf'\b(?:{a} (?:(?:and|und|with|mit|amp) )?{b}|{b} (?:(?:and|und|with|mit|amp) )?{a})\b'); return any(rx.search(fold(t)) for t in docs)


def helpers1783(A, E, ebooks, lead=()):
    """F1783 ('A Spy Among Friends': Ben Macintyre, 'John le Carré' - Audible lists him as a plain author, the audiobook had him, the e-book got him from there): the writer of a foreword or an afterword is no author of the book. Hardcover's list alone is no
    proof (it lacks Stephen Baxter at 'The Long Cosmos'), so the file has to say it, too: Hardcover names one of ours and not him, the file's own record the same, and one of its texts begins with 'Foreword / Afterword / Introduction' and his name.
    Only somebody who leads a book of his own here (lead: name keys): a pen name beside the real name ('TheFirstDefier', 'JF Brink') is no such case, and no file is read for it. One file each, new or at night, HELP_MAX a run, the answer kept. -> {key: [name keys]}"""
    import html
    out, left = {}, HELP_MAX
    for k, it, m in ebooks:
        old = [str(x) for x in (STATE.get(k) or {}).get('noau') or ()]; au = E.author_list732(m.get('authorName')); h = A.hc_facts(k).get('id')
        if not h or len(au) + len(old) < 2: continue
        hc = (E.kept_roles1351(h) or ([],))[0]; miss = [a for a in au[1:] if A.name_key(a) in lead and not any(E.same_person889(a, x) for x in hc)] if any(E.same_person889(au[0], x) for x in hc) else []
        if not miss and not old: continue
        kk = f"fw1783:{k}:{it.get('size')}"; d = E.answer_get855(kk)
        if d is None and miss and left > 0 and str((it.get('media') or {}).get('ebookFormat') or 'epub').lower() == 'epub' and (E.fresh1190(it) or E.night1190()):
            left -= 1
            try:
                r = A.abs_session.get(f"{A.ABS_URL}/api/items/{it['id']}/ebook", timeout=180)
                if r.status_code != 200 or r.content[:2] != b'PK': continue  # no file: no answer
                z = zipfile.ZipFile(io.BytesIO(r.content)); own = E.parse_opf731(next((z.read(n).decode('utf-8', 'replace') for n in z.namelist() if n.lower().endswith('.opf')), ''))['authors']
                docs = [re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', re.sub(r'(?is)<(style|script|title)\b.*?</\1>', ' ', z.read(n)[:6000].decode('utf-8', 'replace'))))) for n in z.namelist() if re.search(r'(?i)\.x?html?$', n)]
            except Exception: continue
            d = {'v': 'read', 'n': [A.name_key(a) for a in miss if any(E.same_person889(au[0], x) for x in own) and not any(E.same_person889(a, x) for x in own) and helper1783(docs, a, E.fold) and not joint1783(docs, au[0], a, E.fold)]}; E.answer_put855(kk, d)
        if d and d.get('n'): out[k] = [str(x) for x in d['n']]
    return out


HELP_MAX = 5


def _fold(s):
    from ebook_meta import fold
    return fold(s)


def range_from(number, start):
    """'0.1-0.5' starts with 0.1: the folder of a book of several volumes ('00.1 - The Assassin's Blade') carries its first number only."""
    return bool((m := RE_RANGE.fullmatch(str(number or '').strip())) and start not in (None, '') and float(m[1]) == float(start))


def plan(rows, same, key, umbrella):
    """rows: [{'k', 'w' (work: title, author, language), 't' (title), 'sub', 'd' (description), 'au' [name keys], 'ser' [(name, number)], 'nf' its library is non-fiction, 'hc' {(name, number or range)} Hardcover's stored series (its ONE leading series: that it names no second proves nothing),
    'a' Audible's verified record {'said' (title and subtitle), 'ser': [(name, part)], 'ed' [editors' keys], 'co' [the others' keys], 'wr' [those of them who are proven to be only writers]} or None}]; same(a, b): one series; key(name); umbrella(name).
    -> {k: {'ser': [(name, number)], 'why': [..], 'noau': [..], 'by': ['a:<k>' (Audible) / 'h:<k>' (Hardcover) / 't:<k>' (Hardcover's title) / 'n:<k>' (kind of the library): the answers it rests on]}}"""
    works, held, out = collections.defaultdict(list), collections.defaultdict(lambda: collections.defaultdict(set)), {}
    for r in rows:
        works[r['w']].append(r)
        for n, q in r['ser']: held[key(n)][r['w']].add(q)
    val = lambda q: float(q) if re.fullmatch(r'\d+(?:\.\d+)?', q or '') else None
    nums = lambda n, but: {v for w, qs in held[key(n)].items() if w != but for q in qs if (v := val(q)) is not None}
    vol = lambda n, w: any(val(q) is not None for q in held[key(n)].get(w, ()))
    # F1611 ('Great Lives' at 'Peter the Great'): Audible writes the publisher's line and then the real series where the number stands - part 'Great Lives: The Romanovs'.
    # Only non-fiction and never numbered: in fiction 'X: Y' is a world and its sub-series ('Forgotten Realms: The Legend of Drizzt', 'The Cosmere: Mistborn'), both stay
    lines = {}
    for r in rows:
        for _, p in (r['a'] or {}).get('ser', ()):
            x, _, y = str(p or '').partition(': ')
            if y and not umbrella(x) and key(x) != key(y) and any(key(y) == key(o) for o, _ in [*r['ser'], *r['a']['ser']]) and all(h['nf'] and not q for h in rows for n, q in h['ser'] if key(n) == key(x)): lines.setdefault(key(x), set()).update({'a:' + r['k'], 'n:' + r['k']})
    # F1612 ('The Kite Runner Collection' at all three novels by Hosseini): a seller's name made of the first title that Hardcover alone knows; Audible has every volume (2+) and names no series at any of them,
    # and no text calls them a series, a sequel or a volume (then the books belong together and only the name is odd)
    shop = {}
    for r in rows:
        for n, q in r['ser']:
            if q == '1' and (m := re.fullmatch(r'(?i)(.+) collection', n)) and key(m[1]) == key(r['t']) and key(n) not in shop:
                vols = [x for x in rows if any(key(o) == key(n) for o, _ in x['ser'])]; aud = [x for x in vols if x['a']]
                if len(h := {x['w'] for x in aud}) >= 2 and h == {x['w'] for x in vols} and not any(x['a']['ser'] for x in aud) and not any(RE_CYCLE.search(y := f"{x['sub']} / {(x['a'] or {}).get('said', '')} / {x['d']}") or RE_VOLUME.search(y) for x in vols): shop[key(n)] = {'a:' + x['k'] for x in aud}
    turned, lines_ = turned1781(works, held), line_names1782(rows, held, key, works)
    for w, v in works.items():
        ser = {(n, q) for r in v for n, q in r['ser']}; hc = {x for r in v for x in r['hc']}; drop, put, why, by = set(), {}, [], set()
        for n, q in sorted(ser):
            k = key(n); hs = {p for h, p in hc if same(h, n)}
            if k in lines_: by |= set(lines_[k][1]); why.append(f"'{n}' is a line on the cover, the series is '{lines_[k][0]}'")
            if k in turned and turned[k][0].get(w, q) != q: put[k] = (q, turned[k][0][w]); by |= set(turned[k][1]); why.append(f"'{n}' runs against the years, this is its place in the order of publication"); continue
            if k in lines and not q: drop.add(k); by |= lines[k]; why.append(f"'{n}' is a publisher's line"); continue
            if k in shop: drop.add(k); by |= shop[k]; why.append(f"'{n}' is a seller's name for the author's books"); continue
            # F1610 ('The Maze Cutter' = 'The Maze Runner' #6, 'The Ornithologist's Field Guide to Love' = another series' #4): the first volume of a series of its own, counted on as the next number of the older one as
            # well. A sub-series beside its main series stays (Discworld, Elderlings, Shannara, Riftwar, Drizzt), so all of it must hold: two more volumes of the own series stand here and Audible's verified record of
            # each names the own series only (it counts this one volume there and none that follows); none of them is in the older one; no other book of the older one belongs to a second series (it has no
            # sub-series); its name is no order and not part of the own one ('Shannara (Chronological Order)' / 'Paladins of Shannara'); Hardcover leads the book under its own series, not under the older one
            if (x := val(q)) is not None and len(o := nums(n, w)) >= 2 and max(o) < x <= int(max(o)) + 1 and not hs and not umbrella(n) and not re.search(r'[(\[]', n):
                if not any(vol(n, r['w']) and any(key(m) != k and not umbrella(m) for m, _ in r['ser']) for r in rows if r['w'] != w):
                    for n1, q1 in sorted(ser):
                        k1 = key(n1); sib = [y for y in held[k1] if y != w and vol(n1, y)]
                        if k1 == k or q1 != '1' or umbrella(n1) or len(sib) < 2 or set(k.split()) <= set(k1.split()) or not any(same(h, n1) for h, _ in hc) or any(y in held[k] for y in sib): continue
                        recs = {y: [r for r in works[y] if r['a'] and any(same(m, n1) for m, _ in r['a']['ser'])] for y in sib}
                        if all(recs.values()) and not any(same(m, n) for y in sib for r in works[y] if r['a'] for m, _ in r['a']['ser']):
                            drop.add(k); why.append(f"#1 of '{n1}', no volume of '{n}'"); by |= {'a:' + r['k'] for v_ in recs.values() for r in v_} | {'h:' + r['k'] for r in v if r['hc']}; break
                if k in drop: continue
            # F1613 ('The Lord of the Rings', the whole book beside its three volumes): Hardcover names the range and every volume of it is held on its own (a volume called like
            # the series, too, is 'It' in another edition: which of them Hardcover's range means is open)
            # F1701: Hardcover's short record gives such a book its first number beside the range (['the lord of the rings', 1.0] and '#1-3'): that is no second answer; the file's own #1 is the same first number ('The Lord of the Rings' #1 beside 'The Fellowship of the Ring' #1)
            # ... and a collection with a title of its own ('The Many Lives of Stephen Leeds', the folder's #4 of 'Legion' = '1-3'): its number is the next one behind the volumes it holds
            if len(rs := {p for p in hs if RE_RANGE.fullmatch(p)}) == 1 and (m := RE_RANGE.fullmatch(p := next(iter(rs)))) and hs <= {p, m[1], ''} and m[1].isdigit() and m[2].isdigit() and int(m[1]) < int(m[2]) and (q in ('', m[1]) if key(v[0]['t']) == k else q == str(int(m[2]) + 1)):
                if set(map(float, range(int(m[1]), int(m[2]) + 1))) <= nums(n, w) and (key(v[0]['t']) != k or not any(key(r['t']) == k for r in rows if r['w'] != w and vol(n, r['w']))):
                    put[k] = (q, p); by |= {'h:' + r['k'] for r in v if r['hc']}; why.append(f"the volumes {p} of '{n}' in one book")
                    # F1702 ('Stephen Leeds' #1 of the file beside it): a one-book series named after this very title, which neither Hardcover nor Audible gives the book
                    for n1, q1 in ser:
                        if key(n1) not in (k, key(v[0]['t'])) and q1 in ('', '1') and len(key(n1).split()) >= 2 and re.search(rf'(?<!\w){re.escape(key(n1))}(?!\w)', key(v[0]['t'])) and set(held[key(n1)]) == {w} and not any(same(h, n1) for h, _ in hc) and not any(r['a'] and any(same(o, n1) for o, _ in r['a']['ser']) for r in v): drop.add(key(n1)); why.append(f"'{n1}' is part of its title")
                    continue
            # F1614 ('The Assassin's Blade' = Throne of Glass #0.1): Audible's part of the verified edition is '0.1 - 0.5', every source and the folder give its first number only. The edition calls itself a book of several
            # ('The Throne of Glass Novellas'): Audible alone counts the one novel 'To Green Angel Tower' as '3 - 4', that stays 3
            if q and val(q) is not None and len(rg := {plain(str, p) for r in v if r['a'] and RE_MANY.search(r['a']['said']) and not RE_VOLUME.search(r['a']['said']) for o, p in r['a']['ser'] if same(o, n)}) == 1 and range_from(p := next(iter(rg)), q): put[k] = (q, p); by |= {'a:' + r['k'] for r in v if r['a']}; why.append(f"the volumes {p} of '{n}' in one book"); continue
            # F1615 ('The Harlequin Tea Set: A Harley Quin Short Story' = 'Hercule Poirot' #46): the subtitle names another hero, Audible has the book without a series and its text does not know the hero of ours (the e-book
            # had the text of a whole collection) - whose name stands in the texts of the other volumes (2+): that proves the series is named after its hero ('A Paul Atreides Short Story' in 'Dune Chronicles' stays)
            # ... and he is another person: the book's Audible text names him, no other volume of the series does ('An Inspector Barnaby Mystery' in 'Midsomer Murders'), no word in common ('An Inspector Alleyn Mystery' in 'Roderick Alleyn')
            he = {m[1] for r in v if (m := RE_HERO.fullmatch(r['sub'].strip()))}
            if len(n.split()) == 2 and len(he) == 1 and not set(key(h_ := next(iter(he))).split()) & set(k.split()) and any(r['a'] for r in v) and not any(r['a'] and r['a']['ser'] for r in v):
                told = {r['w'] for r in rows if n.lower() in r['d'].lower() and r['w'] in held[k] and r['w'] != w}; last = re.compile(rf"\b{re.escape(h_.split()[-1])}\b")
                if len(told) >= 2 and not any(r['a'] and n.lower() in r['d'].lower() for r in v) and any(r['a'] and h_ in r['d'] for r in v) and not any(last.search(f"{r['t']} {r['sub']} {r['d']}") for r in rows if r['w'] in held[k] and r['w'] != w):
                    drop.add(k); why.append(f"the subtitle names another hero than '{n}'"); by |= {'a:' + r['k'] for r in v if r['a']}
        for r in v:
            new = [(lines_.get(key(n), (n,))[0], put[key(n)][1] if put.get(key(n), (None,))[0] == q else q) for n, q in r['ser'] if key(n) not in drop]
            if any(key(n) in lines_ for n, _ in r['ser']):  # F1782: a book in the line and in the series stands there once, with its number
                once = {}
                for n, q in new: once[key(n)] = (n, once.get(key(n), (n, ''))[1] or q)
                new = list(once.values())
            if new != r['ser']: out[r['k']] = {'ser': new, 'why': why, 'by': sorted(by), 'ren': {n: lines_[key(n)][0] for n, _ in r['ser'] if key(n) in lines_ and key(n) not in drop}}
        # F1783: the writer of the foreword, proven by the e-book, for both editions
        help_ = {a: 'b:' + r['k'] for r in v for a in r.get('fw', ())}
        for r in v:
            if (x := [a for a in r['au'] if a in help_]) and len(x) < len(r['au']):
                o = out.setdefault(r['k'], {'ser': r['ser'], 'why': [], 'by': []}); o['noau'] = sorted(x); o['by'] = sorted({*o['by'], *(help_[a] for a in x)}); o['why'] = [*o['why'], 'the writer of a foreword or an afterword is no author of the book']
        # F1616 ('The Best Horror of the Year' 4: Ellen Datlow and 2 of the writers Audible lists): an anthology is its editor's (F1351); some of the contributors are no list of authors. Audible often labels
        # one of two editors only ('Datlow - editor', 'Windling', 'Gaiman'): the names go when each is proven to be a writer ('wr')
        for a, by_ in ((r['a'], 'a:' + r['k']) for r in v if r['a']):
            if len(a['ed']) != 1 or len(a['co']) < 2: continue
            for r in v:
                x = set(r['au']) - set(a['ed'])
                if x and set(a['ed']) < set(r['au']) and x < set(a['co']) and x <= set(a['wr']):
                    o = out.setdefault(r['k'], {'ser': r['ser'], 'why': [], 'by': []}); o['noau'] = sorted({*x, *o.get('noau', ())}); o['by'] = sorted({*o['by'], by_}); o['why'] = [*o['why'], 'the editor, not some of the writers']
    return out


RE_WIDE1802 = re.compile(r'(?i)^(.+?) (?:universe|world|cosmos)$')
_WORDS1804 = {'one': 1, 'two': 2, 'three': 3, 'four': 4, 'five': 5, 'six': 6, 'seven': 7, 'eight': 8, 'nine': 9, 'ten': 10}


def plan1800(rows, same, key, umbrella, merged=(), heard=()):
    """F1800-F1804 (whole library read 2026-12-25): the name of a series and its count, judged from all its volumes together. rows as in plan(), and 'tx' the description without the rating block (above or below the text), 'ht' Hardcover's title, 'fo' (key of the series folder, number, key of the
    title behind it) of 'Series/01 - Title', 'lone' the names of Audible's series whose kept list holds this book alone. merged: keys of names the library chose on purpose (series_aliases.json). heard: every series name in a kept record of Audible, also of books that are gone. 'isa' the row is an audiobook. 'ren1800' {old name: new name} and 'gone' [keys] of an entry made before: what is settled does not need the whole proof again, only nothing against it - a new volume (no number yet, another number at Hardcover, a second series,
    a title of its own) took the proof away from all and split the series. -> as plan(), without 'noau'; 'ren' {old: new name}, 'undo' True: the value goes back when the proof is refuted"""
    works, held, out = collections.defaultdict(list), collections.defaultdict(lambda: collections.defaultdict(set)), {}
    for r in rows:
        works[r['w']].append(r)
        for n, q in r['ser']: held[key(n)][r['w']].add((n, q))
    hc = {w: {x for r in v for x in r['hc']} for w, v in works.items()}
    text = {w: ' '.join(f" {key(x)} " for r in v for x in (r['sub'], re.sub(r'<[^>]+>', ' ', r['tx']))) for w, v in works.items()}
    said = lambda w: [(n, p) for r in works[w] if r['a'] for n, p in r['a']['ser']]; by_ = lambda ws, t: {f'{t}:' + r['k'] for w in ws for r in works[w] if r.get({'a': 'a', 'h': 'hc', 't': 'ht'}[t])}
    who = lambda w: {a for r in works[w] for a in r['au']}
    def put(w, k, h, why, by):  # the series k is called h from now on (None: it goes)
        for r in works[w]:
            ser = out.get(r['k'], r)['ser']; old = next((n for n, _ in ser if key(n) == k), None)
            if old is None: continue  # an edition that has the right name already keeps it
            q_ = next((q for n, q in ser if key(n) == k and q), '') or next((q for n, q in ser if h and key(n) == key(h)), ''); new, seen = [], False
            for n, q in ser:
                if key(n) != k and not (h and key(n) == key(h)): new.append((n, q))
                elif h and not seen: new.append((h, q_)); seen = True
            o = out.setdefault(r['k'], {'why': [], 'by': []}); o['ser'] = new; o['why'] = [*o['why'], why]; o['by'] = sorted({*o['by'], *by})
            if h: o['ren'] = {**o.get('ren', {}), old: h}
            else: o['undo'] = True
    def settled(k, vols):  # the name given before to volumes of this series, and the volumes of their authors
        done = {(b, w) for w in vols for r in works[w] for a, b in (r.get('ren1800') or {}).items() if key(a) == k}; kin = {a for _, w in done for a in who(w)}
        return (min(b for b, _ in done), [w for w in vols if who(w) & kin]) if len({b for b, _ in done}) == 1 else (None, [])
    for k, vols in held.items():
        name = min(n for e in vols.values() for n, _ in e)
        if umbrella(name): continue
        one = {w: next(iter(e))[1] for w, e in vols.items() if len({q for _, q in e}) == 1}
        aud_own = any(same(n, name) for w in vols for n, _ in said(w))
        silent = lambda: not aud_own and not any(r.get('isa') and not r['a'] for w in vols for r in works[w]) and (heard or not any(r.get('isa') for r in rows)) and not any(same(n, name) for n in heard)  # Audible really does not know the name: without its answers 'Harry Potter (Narrated by Stephen Fry)' became 'Harry Potter'
        done, mine = settled(k, vols) if k not in merged else (None, [])
        if done and (sure := [w for w in mine if any(key(h) == key(done) for h, _ in hc[w])]):  # F1800, settled: Hardcover still has the name
            for w in mine: put(w, k, done, f"'{name}' is called '{done}' by its publisher and Hardcover", by_(sure, 'h'))
            continue
        # F1800 ('Muirwood and Mirrowen' 1-3, a folder's name): Hardcover has every volume (2+) under one other name with the same number, the publisher's text of two of them writes that name out, nobody writes ours.
        # Audible's name always stays (some 60 series are called otherwise at Hardcover), so does a name the library merged on purpose, and a book with a second series ('First Law World' beside 'The First Law Trilogy') is left alone
        if len(vols) >= 2 and len(one) == len(vols) and all(one.values()) and all(len(r['ser']) == 1 for w in vols for r in works[w]) and k not in merged and not any(f' {k} ' in f' {key(r["t"])} {text[w]}' for w in vols for r in works[w]) and len(known := [w for w in vols if hc[w]]) >= 2 and len(known) * 2 > len(vols) and all(who(w) & {a for x in known for a in who(x)} for w in vols):  # a new volume of the same author without an answer yet follows the others
            oth = [{key(h): h for h, p in sorted(hc[w], reverse=True) if p == one[w]} for w in known]; oth = [x for x in oth if x]  # sorted: 'whispers ...' first, the spelling with capitals wins
            if len(oth) == len(known) and not any(same(h, name) for w in vols for h, _ in hc[w]) and len(c := set.intersection(*map(set, oth))) == 1 and len((c := next(iter(c))).split()) >= 2:
                h = next((n for e in held.get(c, {}).values() for n, _ in e), oth[0][c]); told = [w for w in vols if f' {c} ' in text[w]]
                if h != h.lower() and not umbrella(h) and len(told) >= 2 and silent() and not any(one[w] == q for w in vols for x, e in held.get(c, {}).items() if x not in vols for _, q in e):
                    for w in vols: put(w, k, h, f"'{name}' is called '{h}' by its publisher and Hardcover", by_(vols, 'h'))
                    continue
        # F1801 a single novel has no series: one book here, Hardcover does not know the series and Audible's record of the book does not either ...
        w = next(iter(vols)); was_ = any(k in (r.get('gone') or ()) for r in works[w])
        if len(vols) == 1 and not any(same(h, name) for h, _ in hc[w]):
            t = works[w][0]['t']; rec = [r for r in works[w] if r['a']]
            # ... 'Musashi: An Epic Novel of the Samurai Era' #1-7: its name is the book's title WITH the subtitle, its number counts the parts of the book itself. '#1' stays: a first volume whose second one is not here
            if rec and not aud_own and RE_RANGE.fullmatch(str(one.get(w) or '')) and (was_ or any(r['sub'] and k == key(f"{r['t']} {r['sub']}") for r in works[w])): put(w, k, None, f"'{name}' is the title and subtitle of the book itself", by_([w], 'a')); continue
            # ... or lists it without a number and with this book alone, beside the numbered series the book belongs to ('I Had That Same Dream Again' #1 in 'The Yoru Sumino Collection' #3)
            if k == key(t) and any(p and not same(n, name) and (was_ or len(held[key(o)]) >= 2) for n, p in said(w) for o, q in works[w][0]['ser'] if q and same(o, n)) and any(same(n, name) and not p for n, p in said(w)) \
                    and not any(same(n, name) for r in rec for n in r.get('more', ())) and (was_ or any(same(n, name) for r in rec for n in r.get('lone', ()))):  # settled: a list that is not kept any more says nothing
                put(w, k, None, f"'{name}' is the title of the book itself", by_([w], 'a')); continue
        # F1802 ('Esrahaddon' #3 without the 'Riyria Universe' of #1 and #2): an unnumbered '... Universe' that only volumes of ONE series carry, all but one of them (2+), and the publisher's text of the last one names that world.
        # A wider series other books carry as well proves nothing ('Secret Projects' and 'The Cosmere': 'The Frugal Wizard's Handbook' is no Cosmere book). What was added stays while two volumes of its series carry the name: a fourth one or another series of that world is no proof against it
        if len(vols) >= 2 and not any(one.get(w) for w in vols) and (m := RE_WIDE1802.match(name)):
            num = lambda w: {key(n) for r in works[w] for n, q in r['ser'] if q}; own = set.intersection(*map(num, vols)); gave = {w for w, v in works.items() if w not in vols and any(k in (r.get('gave') or ()) for r in v)}
            miss = {w for w in gave if sum(bool(num(w) & num(x)) for x in vols) >= 2}
            if len(own) == 1 and len(new := set(held[next(iter(own))]) - set(vols) - gave) == 1 and f' {key(m[1])} ' in text[w := next(iter(new))]: miss.add(w)
            for w in miss:
                for r in works[w]: out[r['k']] = {'ser': [(name, ''), *(x for x in out.get(r['k'], r)['ser'] if key(x[0]) != k)], 'why': [f"'{name}' like the other volumes"], 'by': []}
        # F1803 ("Young God's Tournament" on 'Young Gods Tournament' and 'Young Gods Tournament 2'): every volume (2+) carries the name in its title, all without the apostrophe, Hardcover's title of one, too; Audible does not know the series
        head = lambda x: re.sub(r'(?i)(?:,? book)?\s+\d+$', '', x or '').replace('’', "'")
        if done and (sure := [w for w in mine if any(head(r.get('ht')) == done for r in works[w])]):  # settled: a third volume may be called otherwise
            for w in mine: put(w, k, done, f"'{name}' is spelled '{done}' in its titles", by_(sure, 't'))
        elif len(vols) >= 2 and k not in merged and "'" in (nm := name.replace('’', "'")) and silent():
            heads = {head(r['t']) for w in vols for r in works[w]}; bare = lambda x: x.replace("'", '')
            if len(heads) == 1 and (t := next(iter(heads))) != nm and "'" not in t and bare(t) == bare(nm) and any(head(r.get('ht')) == t for w in vols for r in works[w]):
                for w in vols: put(w, k, t, f"'{name}' is spelled '{t}' in all its titles", by_(vols, 't'))
    # F1804 ('Dark Screams' in the folder 'Dark Screams/01'): a book without a series whose full title at Hardcover is its own + 'Volume One', the same words in the publisher's text, the same number in its folder
    for w, v in works.items():
        t = v[0]['t']
        for r in v:
            if any(x['ser'] for x in v) or not (m := re.fullmatch(r'(.+?):? volume (\w+)', str(r.get('ht') or ''), re.I)) or key(m[1]) != key(t): continue
            q = _WORDS1804.get(m[2].lower(), m[2]); fo = next((x['fo'] for x in v if x.get('fo')), None)
            if fo and fo[1] == str(q) and key(fo[0]) == key(t) == fo[2] and f" {key(t + ' volume ' + m[2])} " in text[w]:
                for x in v: out[x['k']] = {'ser': [(t, str(q))], 'why': [f"volume {q} at Hardcover, in its text and folder"], 'by': ['t:' + r['k']]}
                break
    return out


def back(ser, e):
    """The listing's series as if the entry had not been made."""
    old = {str(b).lower(): a for a, b in (e.get('ren') or {}).items()}; ser = [(old.get(n.lower(), n), q) for n, q in ser]  # F1782
    was, now = {n.lower(): (n, q) for n, q in e.get('was', ())}, {n.lower(): q for n, q in e.get('now', ())}; here = {n.lower() for n, _ in ser}
    for b, a in old.items():
        if b in now: now[a.lower()] = now[b]
    out = [(n, was[n.lower()][1]) if n.lower() in was and q == now.get(n.lower(), None) else (n, q) for n, q in ser if n.lower() in was or n.lower() not in now]  # a name plan1800 gave is not of the listing
    return out + [x for k, x in was.items() if k not in now and k not in here]


def bare_(n): return re.sub(r'^the\s+', '', str(n or '').strip().lower())


def current(e, names):
    """F2863 ('Stormbringer', 'Elric Saga' #6): F2800 / F2845 rename a whole row ('The Elric Saga'); the entries made before keep the old name, so the number they settled was no longer held. The entry with the names the book has now. names: its series today."""
    here = {str(n).lower() for n in names if n}; to = {}
    for n in {str(x[0]) for f in ('was', 'now') for x in e.get(f, ())} | {str(x) for x in (*e.get('sub', ()), *(e.get('ren') or {}).values())}:
        hit = {x for x in names if x and bare_(x) == bare_(n)}
        if n.lower() not in here and len(hit) == 1: to[n] = next(iter(hit))
    if not to: return e
    return {**e, **{f: [[to.get(n, n), q] for n, q in e[f]] for f in ('was', 'now') if f in e}, **({'sub': [to.get(n, n) for n in e['sub']]} if e.get('sub') else {}), **({'ren': {a: to.get(b, b) for a, b in e['ren'].items()}} if e.get('ren') else {})}


COUNT30 = {}  # key -> {fold(series): number}: the parts with volume numbers of their own, as the last run() of this process saw them


def lists3430(A, E):
    """Audible's kept lists for volume_parts.plan3430, each with the names its series has at Audible."""
    c = A._members_file_cache(); names = collections.defaultdict(set); [names[str(a)].add(str(n)) for n, x in list(A.SERIES_ASINS.items()) for a in x or ()]
    return [(tuple(sorted(names.get(k.rpartition('|')[2], ()))), [(str(y.get('title') or ''), E.num(y.get('num')), A.name_key(str(y.get('author') or '').split(',')[0]), E.lang_of(y.get('language'))) for y in x['members']]) for k, x in (c if isinstance(c, dict) else {}).items() if isinstance(x, dict) and x.get('members')]


def counted3430(A, E, key, old, name, q):
    """The number the part has as a volume of its own in this series, by Audible's kept lists as they are now or the last run(); '' = none."""
    a = next((x.get('name') if isinstance(x, dict) else x for x in old.get('authors') or ()), ''); t = str(old.get('title') or ''); own = {}
    __import__('volume_parts').plan3430([{'k': key, 't': t, 'w': (E.fold(t), A.name_key(a), E.lang_of(old.get('language'))), 'ser': [(name, q)], 'hc': set(), 'a': None}], lists3430(A, E), E.same_series859, E.fold, own=own)
    return (own.get(key) or COUNT30.get(key) or {}).get(E.fold(name), '')


def parts3430(A, E, key, up, old, source, free):
    """F3430: 'Shōgun, Part One' #1.1 does not become #1 again: one place for every step. An entry that turns into another title (the whole book) is none of ours, nor are your values, an undo and the dramas (they have F2810).
    A part the source counts as a volume of its own ('The Sixth Realm, Part 1' #6.1, the list says 6 and 7) gets that number from every step; free: a set that takes the names of these series."""
    if not isinstance(up.get('series'), list) or str(source).startswith((*OWN, SOURCE, 'graphic_audio1970')) or re.search('undo|restore', str(source)): return up
    V = __import__('volume_parts'); a, b = V.part_of(old.get('title')), V.part_of(up.get('title') or old.get('title')); seq = lambda x: str(x.get('sequence') or ''); is_ = lambda x: isinstance(x, dict)
    if not a or not b or a[1] != b[1]: return up
    stay = V.keep(old.get('title'), {x.get('name'): seq(x) for x in old.get('series') or () if is_(x)}, {x.get('name'): seq(x) for x in up['series'] if is_(x)})
    seq_ = {x.get('name'): seq(x) for x in up['series'] if is_(x)}; here_ = {str(x.get('name')).lower(): seq(x) for x in old.get('series') or () if is_(x)}
    for n in [n for n in stay if seq_[n] and seq_[n] == counted3430(A, E, key, old, n, here_[str(n).lower()])]: free.add(str(n).lower()); del stay[n]
    if not stay: return up
    new = [{**x, 'sequence': stay[x['name']]} if is_(x) and x.get('name') in stay else x for x in up['series']]; ent = lambda L: [(x.get('name'), seq(x)) for x in L or () if is_(x)]
    return {y: z for y, z in up.items() if y != 'series'} if ent(new) == ent(old.get('series')) else {**up, 'series': new}


def guard(A, key, up, old, source=''):
    """What run() settled is not written back by a source; your own values (OWN) always count. -> updates"""
    E = __import__('ebook_meta')
    if E.A is None: E.A = A  # F3386: same_series859 / num below as well
    if not str(source).startswith((*OWN, SOURCE)): up = __import__('series_places').guard2862(A, E, key, up, old)
    free = set(); up = parts3430(A, E, key, up, old, source, free)
    e = STATE.get(key)
    if e and free and 'now' in e: e = {**e, **{f: [x for x in e.get(f, ()) if str(x[0]).lower() not in free] for f in ('was', 'now')}}
    if not e or str(source).startswith((*OWN, SOURCE)): return up
    from ebook_meta import fold, num, same_series859
    if fold(up.get('title') or old.get('title') or e['t']) != e['t']: return up  # another book in this entry now
    if isinstance(up.get('series'), list) and 'now' in e:
        e = current(e, [x.get('name') for x in old.get('series') or () if isinstance(x, dict)] or [x.get('name') for x in up['series'] if isinstance(x, dict)])
        # a source that still writes the row without its article ('Elric Saga' #2) means the same row
        have = {bare_(n): n for n, _ in e['now']}; own_ = {n.lower() for n, _ in (*e['now'], *e['was'])}; up_ = [{**{y: z for y, z in x.items() if y != 'id'}, 'name': have[bare_(x.get('name'))]} if isinstance(x, dict) and str(x.get('name') or '').lower() not in own_ and bare_(x.get('name')) in have else x for x in up['series']]
        if up_ != up['series']: up = {**up, 'series': up_}
        low = lambda x: str(x.get('name') or '').lower(); seq = lambda x: plain(num, x.get('sequence')); ren = {str(a).lower(): b for a, b in (e.get('ren') or {}).items()}; ent = lambda L: sorted((low(x), seq(x)) for x in L or [] if isinstance(x, dict)); s = []
        now = {n.lower(): q for n, q in e['now']}; gone = [n for n, _ in e['was'] if n.lower() not in now]; nr = {n.lower(): q for n, q in e['was'] if now.get(n.lower(), q) != q}
        for x in up['series']:
            if isinstance(x, dict) and low(x) in ren: x = {**{y: z for y, z in x.items() if y != 'id'}, 'name': ren[low(x)]}  # F1782
            if ren and isinstance(x, dict) and any(low(x) == low(y) for y in s if isinstance(y, dict)): continue
            if isinstance(x, dict) and low(x) not in now and any(low(x) == n.lower() or same_series859(x.get('name'), n) for n in gone): continue
            s.append({**x, 'sequence': now[low(x)] or None} if isinstance(x, dict) and low(x) in nr and (seq(x) in ('', nr[low(x)]) or range_from(now[low(x)], seq(x))) else x)
        old_names = {n.lower() for n, _ in e['was']}  # F1800-F1804: the name (or the wider series) that came with the entry stays, a source's list without it does not take it off
        add = [{'name': n, 'sequence': q or None} for n, q in e['now'] if n.lower() not in old_names and not any(isinstance(x, dict) and (low(x) == n.lower() or same_series859(x.get('name'), n)) for x in s)]
        s = [x for x in add if x['name'] not in e.get('sub', ())] + s + [x for x in add if x['name'] in e.get('sub', ())]
        if ent(s) != ent(up['series']):
            up = {**up, 'series': s}
            if ent(s) == ent(old.get('series')): up.pop('series')
    if isinstance(up.get('authors'), list) and e.get('noau'):
        nm = lambda x: str((x.get('name') if isinstance(x, dict) else x) or ''); au = [x for x in up['authors'] if A.name_key(nm(x)) not in e['noau']]
        if au and len(au) != len(up['authors']):
            up = {**up, 'authors': au}
            if [nm(x) for x in au] == [nm(x) for x in old.get('authors') or []]: up.pop('authors')
    return up


def plain(num, q): return '' if not q else re.sub(r'\s*[-–]\s*', '-', str(q)) if RE_RANGE.fullmatch(str(q)) else num(q)


def load(A):
    d = A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), track=False); two = lambda v: isinstance(v, list) and all(isinstance(x, list) and len(x) == 2 and all(isinstance(y, str) for y in x) for x in v)
    STATE.clear(); STATE.update({k: e for k, e in (d.items() if isinstance(d, dict) else ()) if isinstance(e, dict) and isinstance(e.get('t'), str) and two(e.get('was', [])) and two(e.get('now', [])) and isinstance(e.get('noau', []), list) and isinstance(e.get('by', []), list) and isinstance(e.get('ren', {}), dict) and all(isinstance(b, str) and b.strip() for b in e.get('ren', {}).values())})
    aliases1782(A)


def aliases1782(A):
    """F1782: every comparison with Audible's list (missing volumes, numbers, labels) knows the old name as another word for the new one, as after a merge."""
    for k, e in STATE.items():
        for a, b in (e.get('ren') or {}).items():
            if isinstance(t := A.SERIES_ALIASES.setdefault(k.split('_', 1)[0], {}), dict): t.setdefault(str(a), str(b))


def rows_of(A, E, books, aud, fw=None):
    """The listing with the stored answers -> rows of plan(); what was settled before stands in them as it was."""
    label = re.compile(r'(?i)\s-\s.*\b(?:editor|herausgeber)'); raws = lambda k: [str(x) for x in ((A.SOURCE_STATE.get(k) or {}).get('aud') or {}).get('authors_raw') or []]
    edits = {A.name_key(re.split(r'\s-\s', x)[0]) for b in books for x in raws(b[0]) if label.search(x)}  # who edits any book here
    lists = A._members_file_cache(); lists = lists if isinstance(lists, dict) else {}
    rows, folder = [], {}  # an e-book beside its audiobook is the same work, whatever it is called ('The Best Horror of the Year' in the folder of 'The Best Horror of the Year, Volume 4')
    for k, l_, it, m, ser in books:
        e = STATE.get(k) or {}; e = e if e.get('t') == E.fold(m.get('title')) else {}
        au = [A.name_key(x) for x in E.author_list732(m.get('authorName'))]; au += [x for x in e.get('noau', ()) if x not in au]
        h = A.hc_facts(k); sp = h.get('sp'); hc = set()
        if isinstance(sp, (list, tuple)) and len(sp) > 1 and sp[0]: hc.add((str(sp[0]), plain(E.num, sp[1]) if sp[1] is not None else ''))
        for t in (str((((A.RESULTS.get(k) or {}).get('compare') or {}).get('Reihe') or ['', '', ''])[-1]), str(((E.answer_get855(E.key863(h['id'])) or {}).get('b') or ['', ''])[-1]) if h.get('id') else ''): hc |= set(E.source_series859(t))
        a = (A.SOURCE_STATE.get(k) or {}).get('aud') or {} if k in aud else {}; rec = None
        ok_ = (st_ := (A.RESULTS.get(k) or {}).get('status')) == 'ok' or st_ == 'no_ratings_yet' and E.fold(str(a.get('title_raw')).replace('’', "'")) == E.fold(str(m.get('title')).replace('’', "'"))  # a new book without ratings: the same ASIN and title
        if ok_ and a.get('asin') and a.get('asin') == m.get('asin') and 'series' in (a.get('meta_raw') or {}):  # without the field: no answer, not 'names no series'
            raw = raws(k); s_ = a['meta_raw']['series'] or []; d_ = str(m.get('description') or '')
            # proven to be only a writer: the text names him, it speaks of no editor, he edits nothing here and Audible has another writer between him and the editor (a second editor stands beside the first one)
            wr = [A.name_key(x) for i, x in enumerate(raw) if ' - ' not in x and x in d_ and not re.search(r'(?i)\bedit(?:ed|or|ors)\b|\bherausgegeben', d_) and A.name_key(x) not in edits and any(' - ' not in y for y in raw[:i])]
            rec = {'said': f"{a.get('title_raw') or ''} / {a.get('subtitle_raw') or ''}", 'ser': [(str(x.get('name') or ''), str(x.get('part') or '')) for x in (s_ if isinstance(s_, list) else [s_]) if isinstance(x, dict) and x.get('name')],
                   'ed': [A.name_key(re.split(r'\s-\s', x)[0]) for x in raw if label.search(x)], 'co': [A.name_key(x) for x in raw if ' - ' not in x], 'wr': wr}
        w = (E.fold(m.get('title')), au[0] if au else '', E.lang_of(m.get('language'))); fk = (E.folder_key739(it.get('path')), *w[1:])
        if fk[0]: w = folder.setdefault(fk, w) if k in aud else folder.get(fk, w)
        p_ = str(it.get('path') or '').rstrip('/').split('/'); fk_ = E.folder_key739(it.get('path')) or (); fn_ = E.folder_number858(it); lone, more = [], []
        for x in (rec and a['meta_raw']['series'] or ()):  # Audible's kept list of a series (no request) that holds this book alone, also as another recording
            if isinstance(x, dict) and x.get('asin') and (c := lists.get(f"v2|api.{str(a.get('domain') or 'www.audible.com').replace('www.', '')}|{x['asin']}")) and (mem := c.get('members')): (lone if all(y.get('asin') == a['asin'] or y.get('title') and E.fold(y['title']) == E.fold(a.get('title_raw')) for y in mem) else more).append(str(x.get('name')))
        names_ = lambda f, g: {E.fold(n) for n, _ in e.get(f, ())} - {E.fold(n) for n, _ in e.get(g, ())}
        l24 = (E.answer_get855(E.key1161(h['id'])) or {}).get('b') if h.get('id') else None; mem_ = collections.defaultdict(dict)  # F2410: Hardcover's whole list of the book's series; F2413: Audible's kept list of the series, also of volumes that are not out yet
        for x in (rec and a['meta_raw']['series'] or ()):
            for y in ((lists.get(f"v2|api.{str(a.get('domain') or 'www.audible.com').replace('www.', '')}|{x['asin']}") or {}).get('members') or ()) if isinstance(x, dict) and x.get('asin') else ():
                if y.get('title') and re.fullmatch(r'\d+', q_ := str(y.get('num') or '')):
                    for t_ in {str(y['title']), str(y['title']).partition(': ')[0]}: mem_[E.fold(x.get('name'))].setdefault(E.fold(t_), set()).add(q_)
        rows.append({'l': [(str(n), E.num(q)) for n, q in l24[1]] if l24 and len(l24) > 1 else [], 'mem': {n: {t: next(iter(q)) for t, q in d.items() if len(q) == 1} for n, d in mem_.items()}, 'isa': k in aud, 'tx': A.strip_rating_block(str(m.get('description') or '')) or '', 'ht': str(h.get('t') or (((E.answer_get855(E.key863(h['id'])) or {}).get('b') or [''])[0] if h.get('id') else '') or ''), 'lone': lone, 'more': more, 'gone': names_('was', 'now') if e.get('undo') else set(), 'gave': names_('now', 'was') if not e.get('ren') else set(), 'ren1800': e.get('ren') or {},
                     'fo': (p_[-2].replace('_ ', ': '), fn_, E.fold(E.folder_title854(it))) if len(fk_) == 3 and fn_ is not None else None, 'k': k, 'w': w, 't': str(m.get('title') or ''), 'sub': str(m.get('subtitle') or ''), 'd': str(m.get('description') or ''), 'nf': bool(A.library_nonfiction1103(l_)), 'au': au, 'ser': back(ser, e), 'hc': hc, 'a': rec, 'y': str(m.get('publishedYear') or ''), 'ren': e.get('ren') or {}, 'turn': {E.fold(n) for n, q in e.get('was', ()) for n2, q2 in e.get('now', ()) if n == n2 and q != q2 and q.isdigit() and q2.isdigit()}, 'fw': (fw or {}).get(k) or []})
    return rows


def ask2410(A, E, rows, only, dry):
    """F2410: Hardcover's whole list of a book's series is asked for only where Audible names a sub-series beside the main one, once per book and kept (one question per 100 books); a new e-book without an audiobook: when its series has such books here."""
    P24, Q_ = __import__('series_places'), __import__('abs_series').franchise_series692
    if not A.HARDCOVER_ENABLED or A.HC_STATE.get('disabled'): return
    main = lambda r: [n for n, q in r['ser'] if q]; subs = {E.fold(n) for r in rows.values() if (STATE.get(r['k']) or {}).get('sub') for n in main(r)}; ids = {}
    def said(r):
        return [(a, b, E.num(p)) for x, p in [*(r['a'] or {}).get('ser', ()), *P24.labels(r)] if re.fullmatch(r'\d+', E.num(p)) and not any(P24.alike(x, n) or E.same_series859(x, n) or P24.alike(P24.last(x)[1], n) for n, _ in r['ser']) for a, b in [P24.last(x)] if a] if len(r['ser']) < 3 and not any(Q_(n) for n, _ in r['ser']) else []
    apart = {E.fold(n) for r in rows.values() for n, q in r['ser'] if re.fullmatch(r'\d+', q) and any(p != q for _, _, p in said(r))}  # a sub-series counts otherwise than its main series, else it is only another name
    for k, r in rows.items():
        if only is not None and k.partition('_')[2] not in only or r['l'] or not str(h := A.hc_facts(k).get('id') or '').isdigit() or E.answer_get855(E.key1161(int(h))) is not None: continue
        if any(E.fold(n) in apart for n in main(r)) and said(r) or not r['a'] and any(E.fold(n) in subs | apart for n in main(r)): ids[k] = int(h)
    if not ids: return
    got = E.hc_lists1161(sorted(set(ids.values()))[:300])
    for k, h in ids.items():
        if h in got: rows[k]['l'] = [(str(n), E.num(q)) for n, q in got[h][1]]


def pages2861(A, E, books, aud, rows, p):
    """F2861: the e-books whose own first pages count them otherwise than the row here ('Book Sixth of the Elric Saga'), and Audible's kept list has this title of this author with that number. No request. Only for them the kept pages are opened. -> {book: (series, number)}"""
    P24, C = __import__('series_places'), __import__('ebook_content'); said, held, out = collections.defaultdict(set), collections.defaultdict(set), {}
    for r in rows.values(): r['pg'] = None
    lists = A._members_file_cache()
    for c in lists.values() if isinstance(lists, dict) else ():
        for m in (c.get('members') if isinstance(c, dict) else None) or ():
            if m.get('title') and m.get('author') and (q := E.num(m.get('num'))): said[(E.fold(m['title']), A.name_key(str(m['author']).split(',')[0]), E.lang_of(m.get('language')))].add(q)
    if not said: return out
    for k, *_ in books:
        if k not in aud:
            for n, q in (p.get(k) or rows[k])['ser']: held[(E.fold(n), q)].add(rows[k]['w'])
    kept = None
    for k, l_, it, m, _ in books:
        r = rows[k]; ser = [(n, q) for n, q in (p.get(k) or r)['ser']]
        if k in aud or len(ser) != 1 or not r['au'] or E.left_alone915(k): continue
        (n, q), = ser; on = said.get((r['w'][0], r['au'][0], r['w'][2])); hc = {b for a, b in r['hc'] if b and E.same_series859(a, n)}
        if not on: continue  # Audible's list is not here now: a proof that was written stays
        if len(on) != 1 or len(hc) > 1 or not P24.page2861(q, *on, on, next(iter(hc), ''), lambda z: bool(held[(E.fold(n), z)] - {r['w']})): r['pg'] = 'other'; continue  # they say otherwise now: the entry goes
        if kept is None: kept = (A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {}
        if not (dg := (kept.get(k) or {}).get('dg')): continue
        try: d = C.unpack(dg); own, _ = C.inside_numbers({**d, 'inside': {}}, {'ser': [(n, None)], 't': r['t'], 'sub': r['sub'], 'au': E.author_list732(m.get('authorName'))}) if d else (None, '')
        except Exception as e: logging.warning(f"   📚 '{r['t']}': its kept pages are not readable ({type(e).__name__}: {e})"); continue
        if own is not None and E.num(f'{own:g}') in on: out[k] = (n, next(iter(on)))
        r['pg'] = out.get(k) or 'other'
    return out


def run(A, E, ebooks, audio, dry, st, only=None):
    """All of it over the listing [(library id, item)]. only: the item ids of a quick run (nothing else is written)."""
    Q = __import__('abs_series'); MF = __import__('main_fields'); md = lambda it: (it.get('media') or {}).get('metadata') or {}; A.journal_last('', 'series')
    books = [(f"{l_}_{it['id']}", l_, it, md(it), [(n, plain(E.num, q)) for n, q in A.split_series_name(md(it).get('seriesName') or '', E.lib_series_names732(l_)) if n]) for l_, it in [*audio, *ebooks]]
    aud = {f"{l_}_{it['id']}" for l_, it in audio}; lead = {A.name_key(x) for *_, m, _ in books for x in E.author_list732(m.get('authorName'))[:1]}
    for k, *_, ser in books:
        if k in STATE: STATE[k] = current(STATE[k], [n for n, _ in ser])  # F2863
    rows = {r['k']: r for r in rows_of(A, E, books, aud, helpers1783(A, E, [(k, it, m) for k, _, it, m, _ in books if k not in aud], lead))}
    p = plan(list(rows.values()), E.same_series859, E.fold, Q.umbrella_series692)
    heard = sorted({str(x['name']) for a in list(A.SOURCE_STATE.values()) if isinstance(a, dict) and isinstance(a.get('aud'), dict) and isinstance(z := (a['aud'].get('meta_raw') or {}).get('series'), list) for x in z if isinstance(x, dict) and x.get('name')})
    kept = {E.fold(v) for d in A.SERIES_ALIASES.values() if isinstance(d, dict) for v in d.values()}
    for k, x in plan1800(list(rows.values()), E.same_series859, E.fold, Q.umbrella_series692, kept, heard).items():
        o = p.get(k)
        if o and o['ser'] == rows[k]['ser']: x = {**o, **x, 'by': sorted({*o['by'], *x['by']}), 'why': [*o['why'], *x['why']]}  # only authors go there
        elif o: x = {**o, 'ser': [(x.get('ren', {}).get(n, n), q) for n, q in o['ser']], 'ren': {**o.get('ren', {}), **x.get('ren', {})}, 'by': sorted({*o['by'], *x['by']})}
        p[k] = x
    P24 = __import__('series_places'); ask2410(A, E, rows, only, dry)
    item = {k: it for k, _, it, _, _ in books}
    cur24 = {b[0]: b[4] for b in books}  # F3500: as listed, with the sub-series given before
    more, lines = P24.plan2410([{**r_, 'ser': p.get(k, r_)['ser'], 'lock': MF.held_(A, Q, k, item[k], 'series') or bool((A.OVERRIDES.get(k) or {}).get('ignore')), 'own': E.left_alone915(k), 'named': (STATE.get(k) or {}).get('sub'), 'now': cur24[k]} for k, r_ in rows.items()], E.same_series859, E.fold, lambda n: bool(Q.franchise_series692(n)), lambda k, n: A.without_user_dropped_series(k, [{'name': n, 'sequence': None}], []) == [])  # F2410-F2414 see what the rules above have made
    alone = {k: p.get(k) for k in more}  # what the other rules say, when the place has to wait
    for k, x in more.items(): o = p.get(k) or {}; p[k] = {**o, **x, 'by': sorted({*o.get('by', ()), *x['by']}), 'why': [*o.get('why', ()), *x['why']]}
    for t in lines if only is None else (): logging.info(f"   📚 {t}")  # F2414: for you to decide, nothing is written
    for k, (n_, q_) in pages2861(A, E, books, aud, rows, p).items(): o = p.get(k) or {}; p[k] = {**o, 'ser': [(a, q_ if a == n_ else b) for a, b in (o or rows[k])['ser']], 'by': sorted({*o.get('by', ()), 'p:' + k}), 'why': [*o.get('why', ()), f"'{n_}' #{q_}: the book's own page and Audible's list of the series"]}
    now3 = {k: {**r_, 'ser': (p.get(k) or r_)['ser']} for k, r_ in rows.items()}; far3 = {k: x for k, x in P24.offset3417([r_ for k, r_ in now3.items()], E.same_series859).items() if not Q.franchise_series692(x[0])}
    here3 = {}
    for r_ in now3.values():
        for n_, q_ in r_['ser']: here3.setdefault(P24.core(n_), {}).setdefault(n_, set()).add((q_, r_['w'], tuple(r_['au'][:1])))
    for k, r_ in now3.items():  # F3417-F3419
        if E.left_alone915(k) or not r_['au']: continue
        au3 = E.author_list732((item[k].get('media') or {}).get('metadata', {}).get('authorName')); why = 'its own row'
        if not (s_ := P24.own3419(r_['t'], au3, r_['ser'])) and (k in far3 or not r_['ser'] and not rows[k]['ser']):  # a row that a proof above has just taken off ('The Harlequin Tea Set', 'Hercule Poirot' #46) does not come back
            if x_ := far3.get(k): why = "the sub-series' number, carried over like its other volumes"
            elif x_ := P24.row3418(r_['t'], au3): why = 'the publisher names it a volume of this row'
            else: continue
            own_ = {n: v for n, v in here3.get(P24.core(x_[0]), {}).items() if any(a == tuple(r_['au'][:1]) for _, _, a in v)}
            if x_[1] and any(q == x_[1] and w != r_['w'] and w[2] == r_['w'][2] for v in own_.values() for q, w, _ in v): continue  # another book of the author stands there
            s_ = [(max(sorted(own_), key=lambda n: len(own_[n])) if own_ else x_[0], x_[1])]
            if A.without_user_dropped_series(k, z_ := [{'name': n, 'sequence': q or None} for n, q in s_], []) != z_: continue
        if s_ and s_ != list(r_['ser']): o = p.get(k) or {}; p[k] = {**o, 'ser': s_, 'by': o.get('by', []), 'why': [*o.get('why', ()), why]}
    W47 = __import__('series_watch')
    for k, r_ in rows.items():  # F2475: an empty number of a Very Short Introduction, from the fixed list
        if (s_ := W47.fill2475(r_, (p.get(k) or r_)['ser'], E.fold)) and not E.left_alone915(k): o = p.get(k) or {}; p[k] = {**o, 'ser': s_, 'by': o.get('by', []), 'why': [*o.get('why', ()), 'the number on the spine of the Very Short Introductions']}
    for k, r_ in rows.items():  # F2862, after all others: the owner decided this row, what stood there was ours ('manual:series-fix')
        if (s_ := P24.whole2862(r_, (p.get(k) or r_)['ser'])) and s_ != list((p.get(k) or r_)['ser']): o = p.get(k) or {}; more.pop(k, None); p[k] = {**o, 'ser': s_, 'by': o.get('by', []), 'why': [*o.get('why', ()), f"'{s_[0][0]}' counts all its parts"], 'whole': True}
    V30 = __import__('volume_parts'); cur30 = {b[0]: b[4] for b in books}; COUNT30.clear()  # F3430, after all others: they reckon with the number of the volume
    parts = V30.plan3430([{**r_, 'ser': (p.get(k) or r_)['ser'], 'cur': cur30[k], 'asked': r_['a'] is not None or k in aud and (A.RESULTS.get(k) or {}).get('status') == 'not_found'} for k, r_ in rows.items()], lists3430(A, E), E.same_series859, E.fold, P24.labels, COUNT30)
    for k, x in parts.items(): o = p.get(k) or {}; p[k] = {**o, 'ser': x['ser'], 'by': o.get('by', []), 'why': [*o.get('why', ()), *x['why']], **({'back': True} if x.get('back') else {})}
    if only is not None: only = {*only, *(j.partition('_')[2] for k, x in parts.items() if k.partition('_')[2] in only for j in x['with'])}  # the first part was here alone
    lost = lambda x: (r := rows.get(str(x)[2:])) and not r[{'a': 'a', 'h': 'hc', 't': 'ht', 'b': 'fw', 'l': 'l', 'm': 'mem', 'p': 'pg'}.get(str(x)[0], 'nf')]  # the answer is missing now
    new = {k: e for k, e in STATE.items() if k not in rows or k in p or e.get('t') == E.fold(rows[k]['t']) and any(map(lost, e.get('by', ())))}  # a book that is not listed keeps its entry
    for k, l_, it, m, ser in books:  # F1801: a second volume turned up - the first one gets the series back that was taken off
        e = STATE.get(k) or {}
        if k in p or k in new or not e.get('undo') or e.get('t') != E.fold(m.get('title')) or sorted(ser) != sorted(tuple(y) for y in e['now']): continue
        p[k] = {'ser': [*ser, *(tuple(y) for y in e['was'] if y not in e['now'])], 'why': ['the proof is gone, the series is back'], 'by': [], 'back': True}; new[k] = e  # until it is written
    if only is not None: only = {*only, *(j.partition('_')[2] for k, x in more.items() if k.partition('_')[2] in only for j in x.get('with', ()))}  # review of F2411: a new book takes the number of one that is here: both at once
    # a day's portion (review of F2410): 90 books at once would stop the brake, which then drops the rest for a month
    units = P24.units2410(more, rows); of = {k: n for n, u in enumerate(units) for k in u}; now_ = {b[0]: sorted(b[4]) for b in books}; done, stay, rest = set(), {}, set(); B = A.BR; new_ = B._new
    day_ = (B._now() - __import__('datetime').timedelta(hours=B.WINDOW_H)).isoformat(timespec='seconds'); done |= {k for k, e in STATE.items() if str(e.get('at') or '') >= day_}  # a missing number that is filled in counts here, the brake lets it pass
    today = lambda: done | {k for k, t in list((B.RUN.seen.get(f'{SOURCE}|series') or {}).items()) if t >= B._now().timestamp() - B.WINDOW_H * 3600}
    free = lambda k: new_(k) and not more[k].get('with')  # a new book does not wait for its older edition
    def waits(n):
        if n not in stay:
            due = {k for k in units[n] if (only is None or k.partition('_')[2] in only) and now_[k] != sorted(p[k]['ser'])}; old = {k for k in due if not new_(k)} - today(); young = any(map(new_, units[n]))
            stay[n] = bool(B.ON and old) and (len(today() | old) > P24.DAY2410 - (0 if young else P24.LATER2410) or not young and any(stay.values()))  # a new book alone costs nothing
            if stay[n]: rest.update(k for k in due if not free(k))
        return stay[n]
    for k, l_, it, m, ser in sorted(books, key=lambda b: of.get(b[0], -1)):  # what the other rules of this source write comes first and counts
        if k not in p or only is not None and it['id'] not in only: continue
        try:
            if k in of and waits(of[k]) and not free(k):
                if k in STATE or not alone[k]: continue
                p[k] = alone[k]
            x = p[k]; up = {}; e = {'t': E.fold(m.get('title')), 'by': x['by'], **({'undo': True} if x.get('undo') else {})}
            if x.get('back'): up['series'] = [{'name': n, 'sequence': q or None} for n, q in x['ser']]
            elif x['ser'] != rows[k]['ser']:
                e.update(was=sorted(list(y) for y in rows[k]['ser']), now=sorted(list(y) for y in x['ser']))
                if x.get('ren'): e['ren'] = x['ren']
                if x.get('sub'): e.update(sub=x['sub'], **({'own': True} if E.left_alone915(k) else {}))  # F2410: they stand behind the main series; 'own': that one is yours, also after this write
                if sorted(ser) != sorted(x['ser']): up['series'] = [{'name': n, 'sequence': q or None} for n, q in x['ser']]
            if k in of and (t_ := (STATE.get(k) or {}).get('at')): e['at'] = t_
            if x.get('noau'):
                e['noau'] = x['noau']; names = E.author_list732(m.get('authorName')); au = [n for n in names if A.name_key(n) not in x['noau']]
                if au and au != names: up['authors'] = [{'name': n} for n in au]
            only_sub = x.get('sub') and all(y in x['ser'] for y in ser)  # F2410: the series you set by hand stay as they are, the sub-series goes behind them
            if x.get('sub') and any(y[0] in x['sub'] and (not up or 'series' in up) and P24.label_of(m.get('subtitle'), y, next((q for n, q in x['ser'] if n not in x['sub']), '')) for y in x['ser']): up['subtitle'] = ''
            if 'subtitle' in up and MF.held_(A, Q, k, it, 'subtitle'): up.pop('subtitle')
            if 'series' in up and E.left_alone915(k) and not only_sub and not (x.get('whole') and not P24.held2862(A, E, k)) or any(MF.held_(A, Q, k, it, f) for f in up): new.pop(k, None); continue  # your value
            if up:
                f_ = E.full(it['id']); em = f_['media']['metadata']; tags = f_['media'].get('tags')
                if em.get('title') != m.get('title') or 'series' in up and sorted((s.get('name'), plain(E.num, s.get('sequence'))) for s in em.get('series') or []) != sorted(ser): continue  # changed since the listing
                if 'subtitle' in up and (tag := A.file_tag_subtitle(f_)) and E.fold(tag) == E.fold(em.get('subtitle')) and not A.embed_clears_subtitle(k, f_, em.get('asin')):  # F2643 (owner): it goes although the file has it as tag; when a scan has put it back it stays (F973: no write in every run)
                    j_ = A.journal_last(k, 'subtitle') or {}
                    if j_.get('source') == SOURCE and not j_.get('new') and E.fold(j_.get('old')) == E.fold(tag): up.pop('subtitle')
                if not up: new[k] = {**(STATE.get(k) or {}), **e}; continue
                if any(MF.held_(A, Q, k, it, f, tags) or A.listing_value(f, v) in A._UNDONE_VAL.get((k, f), ()) for f, v in up.items()): new.pop(k, None); continue
                if not (dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), up, em, SOURCE)): continue
                mine_ = 'series' in up and not new_(k); done.update([k] if mine_ else []); e.update({'at': B._now().isoformat(timespec='seconds')} if mine_ and k in of else {}); st['series_proofs'] = st.get('series_proofs', 0) + 1; logging.info(f"   📚 '{em.get('title')}': {', '.join(sorted(up))} corrected ({'; '.join(x['why'])})")
            if x.get('back'): new.pop(k, None)
            else: new[k] = e
        except Exception as e_: logging.warning(f"   📚 Series proofs of '{m.get('title')}' failed ({type(e_).__name__}: {e_})")
    if rest: logging.info(f"   📚 {len(rest)} books get their place in the series on one of the next days: at most {P24.DAY2410 - P24.LATER2410} a day")
    if new != STATE:
        STATE.clear(); STATE.update(new); aliases1782(A)
        if not dry and not A.DRY_RUN: A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), STATE)
    return st
