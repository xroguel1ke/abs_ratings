"""Evaluate an offline corpus replay (tools/corpus_run.sh): final metadata per book = the fake import (chunk_NNN.json) + the last
planned value of every field (reports/planned_changes_*.jsonl), checked with the shared plausibility rules (tools/plaus_rules.py) and a
few corpus checks, findings CLUSTERED by rule + normalised pattern (count + 3 sample books each).

Usage (inside the abs_ratings image, repo at /src, corpus at /corpus):
  python -I tools/corpus_eval.py /corpus/full/runs/<run> [--json out.json] [--sample 300 --seed 1 --sample-out sample.txt]
         [--compare <previous out.json>] [--golden-out golden.json --golden-en 1000 --golden-de 500] [--golden golden.json]
  --json        all books (before / after / findings) + clusters, for later diffs
  --sample N    N random books (seeded) with the full before -> after metadata as a compact table (manual review: target <= 1 error / 300)
  --compare F   per book every final field that changed since run F: 'fixed' (a finding went away), 'new finding' (got worse),
                'changed without finding' (needs a look)
  --golden-out  a FIXED subset (ASIN hash order, salt 'corpus-golden-v1': the same books for every run of the same corpus) with its
                current final metadata = the accepted state after a manual review. --golden F compares a run with it (exit 1 on any
                deviation). Planned use in tools/regress.sh (NOT wired yet): build the golden chunk once
                  tools/corpus_run.sh /mnt/dl_cache/abs_corpus/full train golden_<date> 500 4   (or a corpus file with only the golden ASINs)
                then in regress.sh: run the same corpus_run.sh with a fresh run name and
                  python -I tools/corpus_eval.py <run> --golden tests/private/corpus_golden.json   (exit code joins 'fail')
Final values: a FAKE_WRITE=1 run (patches.jsonl = what was written into the fake ABS, per-book step + library task) is preferred;
a DRY_RUN run only has the planned values of each step (the library task never sees the per-book changes: e.g. 'Audiobook' stays).
Rare-genre rule: genre counts of tests/private/abs_snapshot.json (--lib-snapshot) + the corpus books' own final genres."""
import argparse, collections, glob, hashlib, json, os, random, re, sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
sys.path.insert(0, os.path.join(ROOT, 'tools'))
import plaus_rules as PL

FIELDS = ('title', 'subtitle', 'authors', 'narrators', 'series', 'genres', 'publishedYear', 'language', 'asin', 'publisher', 'cover')


def names(xs): return [x.get('name') if isinstance(x, dict) else str(x) for x in xs or [] if x]
def sers(xs): return [(x.get('name'), str(x.get('sequence')) if x.get('sequence') not in (None, '') else None) for x in xs or [] if isinstance(x, dict) and x.get('name')]


def flat(md, cover):
    return {'title': md.get('title'), 'subtitle': md.get('subtitle') or None, 'authors': names(md.get('authors')), 'narrators': names(md.get('narrators')),
            'series': [list(s) for s in sers(md.get('series'))], 'genres': list(md.get('genres') or []), 'publishedYear': md.get('publishedYear'),
            'language': md.get('language'), 'asin': md.get('asin'), 'publisher': md.get('publisher'), 'cover': cover}


def load_run(run):
    books = {}
    for cf in sorted(glob.glob(os.path.join(run, 'chunk_[0-9][0-9][0-9].json'))):
        c = os.path.splitext(os.path.basename(cf))[0]; ch = json.load(open(cf, encoding='utf-8')); lib = ch['library']
        planned = collections.defaultdict(dict)
        pp = os.path.join(run, c, 'patches.jsonl')
        if os.path.exists(pp) and os.path.getsize(pp):
            # FAKE_WRITE=1 run: what was really written into the fake ABS, in order (per-book step AND library task)
            for l in open(pp, encoding='utf-8'):
                if not l.strip(): continue
                e = json.loads(l); key = f"{lib}_{e.get('item')}"
                if e.get('kind') == 'media': planned[key].update((e.get('body') or {}).get('metadata') or {})
                elif e.get('kind') == 'cover': planned[key]['cover'] = (e.get('body') or {}).get('url') or (e.get('body') or {}).get('file')
                elif e.get('kind') == 'cover_delete': planned[key]['cover'] = None
        else:  # DRY_RUN: the planned values (the library task never sees the per-book changes there)
            for pf in sorted(glob.glob(os.path.join(run, c, 'reports', 'planned_changes_*.jsonl'))):
                for l in open(pf, encoding='utf-8'):
                    if l.strip(): e = json.loads(l); planned[e['key']][e['field']] = e.get('new')
        res = {}
        rp = os.path.join(run, c, 'results.json')
        if os.path.exists(rp): res = json.load(open(rp, encoding='utf-8'))
        for iid, it in ch['items'].items():
            key = f"{lib}_{iid}"; md = it['media']['metadata']; pl = planned.get(key, {})
            after_md = dict(md)
            for f, v in pl.items():
                if f in ('title', 'subtitle', 'authors', 'narrators', 'series', 'genres', 'publishedYear', 'language', 'asin', 'publisher'): after_md[f] = v
            r = res.get(key) or {}
            books[key] = {'asin': md.get('asin'), 'chunk': c, 'folder': it.get('relPath'), 'before': flat(md, None), 'after': flat(after_md, pl.get('cover')),
                          'planned_fields': sorted(pl), 'status': r.get('status') or 'no result', 'reason': (r.get('reason') or '')[:120]}
    return books


def corpus_checks(b, prod):
    """Checks beyond the plausibility rules (offline corpus: we know the true Audible product)."""
    a, out = b['after'], []
    if b['status'] not in ('ok', 'no_ratings_yet'): out.append(('corpus: abs_ratings status not ok', f" | {b['status']} {b['reason']}", b['status']))
    if a['asin'] != b['asin']: out.append(('corpus: ASIN changed (another product?)', f" | {b['asin']} -> {a['asin']}", 'changed' if a['asin'] else 'removed'))
    if 'Audiobook' in a['genres'] and a['genres'] != ['Audiobook']: out.append(('corpus: placeholder genre kept next to real ones', f" | {a['genres']}", 'Audiobook kept'))
    if not a['genres']: out.append(('corpus: no genres', '', ''))
    for s, q in a['series']:
        if not q: out.append(('corpus: series without number', f" | {s}", 'no number'))
    if not a['cover']: out.append(('corpus: no cover chosen', '', ''))
    elif prod is not None:
        img_id = lambda u: re.sub(r'\._[A-Z]{2}\d+_(?=\.[a-z]+$)', '', str(u))  # '..._SL1215_.jpg' = the same image
        imgs = {img_id(v) for v in (prod.get('product_images') or {}).values()}
        if img_id(a['cover']) not in imgs:
            host = re.sub(r'^https?://([^/]+)/.*', r'\1', str(a['cover']))
            out.append(('corpus: cover is not an image of the book\'s product', f" | {a['cover']}", host))
    if prod is not None and a['title'] != prod.get('title'):
        out.append(('corpus: final title differs from Audible title', f" | Audible {prod.get('title')!r}", 'differs'))
    return out


def known_genres(corpus):
    """F643: every step name of the English (.com) Audible ladders in the corpus - real category names, never a 'rare' junk genre.
    Audible.de's German names are not included: an untranslated German genre stays a finding."""
    return {x.get('name') for v in (corpus or {}).values() if v.get('store') == 'com'
            for l in ((v.get('product') or {}).get('category_ladders') or []) for x in l.get('ladder') or [] if x.get('name')}


def evaluate(books, corpus, lib_genres):
    kg = known_genres(corpus)
    for key, b in books.items():
        a = b['after']; prod = (corpus.get(b['asin']) or {}).get('product') if corpus else None
        f = PL.check(a['title'] or '', a['subtitle'], a['authors'], [tuple(s) for s in a['series']], a['genres'], a['publishedYear'], lib_genres=lib_genres,
                     known_genres=kg)
        f += corpus_checks(b, prod)
        b['findings'] = [[r, p, s] for r, s, p in f]
        b['store'] = (corpus.get(b['asin']) or {}).get('store') if corpus else None
        b['leaf_path'] = (corpus.get(b['asin']) or {}).get('leaf_path') if corpus else None


def label(b):
    a = b['after']; ser = '; '.join(f"{s} #{q}" if q else s for s, q in a['series'])
    return (f"{a['title']}" + (f" / {a['subtitle']}" if a['subtitle'] else '') + (f" | {ser}" if ser else '')
            + f" | {', '.join(a['genres'][:4])} [{b['asin']} {b.get('store') or ''}]")


def clusters(books):
    cl = collections.defaultdict(lambda: collections.defaultdict(list))
    for key, b in books.items():
        for r, p, s in b['findings']: cl[r][p].append((key, s))
    return cl


def print_report(books, cl):
    n = len(books); hit = sum(1 for b in books.values() if b['findings'])
    print(f"books {n}; with any finding {hit}; status: {dict(collections.Counter(b['status'] for b in books.values()))}")
    for r, pats in sorted(cl.items(), key=lambda x: -sum(len(v) for v in x[1].values())):
        tot = sum(len(v) for v in pats.values())
        print(f"\n== {r}: {tot} ({100 * tot / max(1, n):.1f} %)")
        for p, lst in sorted(pats.items(), key=lambda x: -len(x[1]))[:25]:
            print(f"   [{len(lst):4d}] {p or '-'}")
            for key, s in lst[:3]: print(f"          {label(books[key])[:170]}{s[:90] if r.startswith('corpus: cover') or r.startswith('corpus: ASIN') else ''}")
        if len(pats) > 25: print(f"   ... {len(pats) - 25} more patterns")


def fmt(v):
    if isinstance(v, list): return '; '.join(' #'.join(str(y) for y in x if y) if isinstance(x, list) else str(x) for x in v)
    return '' if v is None else str(v)


def sample(books, n, seed, path):
    keys = sorted(books); random.Random(seed).shuffle(keys)
    lines = [f"# sample of {min(n, len(keys))} books (seed {seed}); '=' unchanged, 'before -> after' changed; [F] = plausibility finding", '']
    for i, k in enumerate(keys[:n], 1):
        b = books[k]
        lines.append(f"{i:3d}. {b['asin']} {b.get('store') or ''} {b.get('leaf_path') or ''}   folder: {b['folder']}"
                     + (f"   [F] {', '.join(sorted({f[0] for f in b['findings']}))}" if b['findings'] else ''))
        for f in FIELDS:
            bf, af = fmt(b['before'][f]), fmt(b['after'][f])
            lines.append(f"       {f:13} {'= ' + af if bf == af else bf + '  ->  ' + af}"[:260])
    open(path, 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
    print(f"\nsample: {min(n, len(keys))} books -> {path}")


def compare(books, prev_path):
    prev = json.load(open(prev_path, encoding='utf-8'))['books']
    groups = collections.defaultdict(list)
    for k, b in books.items():
        if k not in prev: continue
        p = prev[k]; ch = [f for f in FIELDS if b['after'][f] != p['after'].get(f)]
        old_f = {(x[0], x[1]) for x in p.get('findings') or []}; new_f = {(x[0], x[1]) for x in b['findings']}
        if new_f - old_f: groups['new finding'].append((k, ch, sorted(new_f - old_f)))
        if old_f - new_f: groups['fixed'].append((k, ch, sorted(old_f - new_f)))
        if ch and old_f == new_f: groups['changed without finding'].append((k, ch, []))
    print(f"\n== compare with {prev_path}: {len(set(books) & set(prev))} common books; only now {len(set(books) - set(prev))}, only before {len(set(prev) - set(books))}")
    for g in ('new finding', 'fixed', 'changed without finding'):
        print(f"\n-- {g}: {len(groups[g])}")
        for k, ch, fs in groups[g][:200]:
            print(f"   {label(books[k])[:120]}")
            for f in ch: print(f"        {f}: {fmt(prev[k]['after'].get(f))[:90]!r} -> {fmt(books[k]['after'][f])[:90]!r}")
            for r, p in fs: print(f"        {'+' if g == 'new finding' else '-'} {r} [{p}]")
    return groups


def golden_pick(books, n_en, n_de):
    rank = lambda b: hashlib.sha1(('corpus-golden-v1:' + b['asin']).encode()).hexdigest()
    out = {}
    for store, n in (('com', n_en), ('de', n_de)):
        ks = sorted((k for k, b in books.items() if b.get('store') == store), key=lambda k: rank(books[k]))[:n]
        out.update({k: {'asin': books[k]['asin'], 'after': books[k]['after']} for k in ks})
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('run'); ap.add_argument('--corpus', default='', help='corpus_<split>.json (default: guessed from <run>/../../corpus_*.json)')
    ap.add_argument('--json', default=''); ap.add_argument('--sample', type=int, default=0); ap.add_argument('--seed', type=int, default=1)
    ap.add_argument('--sample-out', default=''); ap.add_argument('--compare', default='')
    ap.add_argument('--golden-out', default=''); ap.add_argument('--golden-en', type=int, default=1000); ap.add_argument('--golden-de', type=int, default=500)
    ap.add_argument('--golden', default=''); ap.add_argument('--lib-snapshot', default=os.path.join(ROOT, 'tests', 'private', 'abs_snapshot.json'))
    a = ap.parse_args()
    books = load_run(a.run)
    # 2026-12-11: the split the run was made from (corpus_run.sh writes <run>/split; default train) - the old glob guess picked holdout
    sp_ = (open(os.path.join(a.run, 'split')).read().strip() if os.path.isfile(os.path.join(a.run, 'split')) else 'train') or 'train'
    cp = a.corpus or os.path.join(a.run, '..', '..', f'corpus_{sp_}.json')
    corpus = json.load(open(cp, encoding='utf-8')) if cp and os.path.exists(cp) else {}
    lib_genres = None
    if a.lib_snapshot and os.path.exists(a.lib_snapshot):
        snap = json.load(open(a.lib_snapshot, encoding='utf-8'))
        lib_genres = collections.Counter(g for it in snap['items'].values() for g in set((it['media']['metadata'].get('genres') or [])))
    if lib_genres is not None:  # + the corpus' own final genres: a genre many corpus books share is no typo / foreign leftover
        lib_genres.update(g for b in books.values() for g in set(b['after']['genres']))
    evaluate(books, corpus, lib_genres)
    cl = clusters(books)
    print_report(books, cl)
    if a.json:
        json.dump({'run': os.path.abspath(a.run), 'books': books, 'clusters': {r: {p: [k for k, _ in v] for p, v in pats.items()} for r, pats in cl.items()}},
                  open(a.json, 'w', encoding='utf-8'), ensure_ascii=False)
        print(f"\njson -> {a.json}")
    if a.sample: sample(books, a.sample, a.seed, a.sample_out or os.path.join(a.run, f'sample_{a.sample}_s{a.seed}.txt'))
    if a.compare: compare(books, a.compare)
    if a.golden_out:
        g = golden_pick(books, a.golden_en, a.golden_de)
        json.dump({'corpus': cp, 'books': g}, open(a.golden_out, 'w', encoding='utf-8'), ensure_ascii=False, indent=0)
        print(f"golden: {len(g)} books -> {a.golden_out} (review them before accepting)")
    if a.golden:
        g = json.load(open(a.golden, encoding='utf-8'))['books']; bad = 0
        for k, v in g.items():
            if k not in books: print(f"  GOLDEN MISSING {k}"); bad += 1; continue
            d = [f for f in FIELDS if books[k]['after'][f] != v['after'].get(f)]
            if d:
                bad += 1; print(f"  GOLDEN DEVIATION {label(books[k])[:100]}: " + '; '.join(f"{f} {fmt(v['after'].get(f))[:50]!r} -> {fmt(books[k]['after'][f])[:50]!r}" for f in d))
        print(f"golden: {len(g) - bad}/{len(g)} unchanged")
        sys.exit(1 if bad else 0)


if __name__ == '__main__': main()
