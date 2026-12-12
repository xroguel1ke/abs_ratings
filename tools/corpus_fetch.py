"""Collect REAL Audible catalog books (audible.de + audible.com) for the offline metadata-cleanliness test (tools/corpus_run.sh,
tools/corpus_eval.py). Stratified by Audible category: every LEAF of the category tree of each store gets a minimum number of books
(small leaves too: Hörspiele, classics, poetry, kids ...), the rest of the target is filled in proportion to the leaf's size
(total_results of its first page). Bestseller order inside a leaf (what people really import).

Network: ONE process, strictly sequential, >= --interval seconds between requests, only api.audible.de / api.audible.com
(GET /1.0/catalog/categories once per store, then GET /1.0/catalog/products?category_id=..&num_results=50). Stops at --max-requests
(per invocation) and on repeated HTTP 429 / 5xx. Resumable: state.json + pool.jsonl in --out; a page already fetched is never asked again.

Split: every ASIN belongs to exactly ONE set by a fixed hash (split_of(): sha1('abs-corpus-split-v1:' + ASIN), --train-frac 0.667 =
2:1 train/holdout). The pool keeps every valid product of every fetched page (both sets); the targets --n-en / --n-de count books of
the chosen --split only, so a later '--split holdout' run reuses the pages the train run already fetched.

Outputs in --out:
  pool.jsonl                 every valid catalog product seen (store, leaf, split, product)
  state.json                 categories, pages fetched per leaf, request count
  corpus_<split>.json        the selected books ({asin: {store, lang, leaf, leaf_path, product}}) - input of tools/corpus_run.sh
  recordings/<sha1>.json     recorder.py replay files: GET https://api.audible.<tld>/1.0/catalog/products/<ASIN> with exactly the
                             params abs_ratings sends in replay mode (response_groups = AUDIBLE_API_GROUPS read from abs_ratings.py,
                             image_sizes 500,1215), body {"product": ...} built from the search answer (same response groups).
Skips books of the user's library (tests/private/abs_snapshot.json: ASIN, or same title + first author), podcasts, placeholders,
products without title/author, other-language products of a store.

Usage (inside the abs_ratings image, repo at /src):
  python -I tools/corpus_fetch.py --out /mnt/dl_cache/abs_corpus/full --split train --n-en 13300 --n-de 6700 --max-requests 4000
  python -I tools/corpus_fetch.py --out ... --select-only        (no network: rebuild corpus_<split>.json + recordings from the pool)
  python -I tools/corpus_fetch.py --out ... --select-only --split any --exclude corpus_train.json corpus_holdout.json --name fresh1
         --n-en 2000 --n-de 1000 --min-per-leaf 1   (no network: a FRESH set of pooled books in none of the excluded corpus files, same stratified
         selection, library re-checked against the current snapshot -> corpus_fresh1.json; corpus_run.sh <corpus> fresh1 <run>;
         min-per-leaf 1 for a small set: 747 .com leaves x 4 would use the whole target and drop the proportional part)
  python -I tools/corpus_fetch.py --out ... --fill-misses <out>/runs/<run> --max-requests N   (what a replay missed: series lists ...)
"""
import argparse, collections, hashlib, json, math, os, random, re, sys, time, unicodedata, urllib.parse

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
sys.path.insert(0, ROOT)
HOSTS = {'de': 'api.audible.de', 'com': 'api.audible.com'}
LANG = {'de': 'german', 'com': 'english'}
UA = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36',
      'Accept': 'application/json'}
SPLIT_SALT = 'abs-corpus-split-v1:'


def api_groups():
    """AUDIBLE_API_GROUPS as abs_ratings sends it in record/replay mode (the '+product_extended_attrs' line is skipped there)."""
    src = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read()
    m = re.search(r'^AUDIBLE_API_GROUPS = "([^"]+)"', src, re.M)
    if not m: sys.exit('AUDIBLE_API_GROUPS not found in abs_ratings.py')
    if not re.search(r'if not \(recorder\.RECORD_DIR or recorder\.REPLAY_DIR\):[^\n]*\n\s+AUDIBLE_API_GROUPS \+=', src):
        sys.exit('abs_ratings.py: the replay-mode AUDIBLE_API_GROUPS rule changed - check corpus_fetch.api_groups()')
    if 'params={"response_groups": AUDIBLE_API_GROUPS, "image_sizes": "500,1215"}' not in src:
        sys.exit('abs_ratings.py: get_audible_api params changed - check corpus_fetch.product_params()')
    return m.group(1)


GROUPS = api_groups()
def product_params(): return {"response_groups": GROUPS, "image_sizes": "500,1215"}


def rec_key(method, url, params, body=None):
    from recorder import _key  # the replay key of recorder.py itself (no copy that could drift)
    return _key(method, url, params, body)


def split_of(asin, train_frac):
    h = int(hashlib.sha1((SPLIT_SALT + asin).encode()).hexdigest()[:8], 16) % 1000
    return 'train' if h < round(train_frac * 1000) else 'holdout'


def norm(s): return re.sub(r'[^a-z0-9]+', ' ', unicodedata.normalize('NFKD', s or '').encode('ascii', 'ignore').decode().lower()).strip()


def leaves_of(tree):
    out, seen = [], set()
    def walk(c, path):
        ch = c.get('children') or []
        if not ch and c.get('id') not in seen: seen.add(c['id']); out.append({'id': c['id'], 'root': path[0] if path else c['name'], 'path': ' > '.join(path + [c['name']])})
        for x in ch: walk(x, path + [c['name']])
    for c in tree.get('categories') or []: walk(c, [])
    return out


def interleave(leaves, seed):
    """Round robin over the root categories (each root's leaves shuffled with a fixed seed): the first N requests cover N roots."""
    by_root = collections.OrderedDict()
    for l in leaves: by_root.setdefault(l['root'], []).append(l)
    rng = random.Random(seed)
    for v in by_root.values(): rng.shuffle(v)
    out, i = [], 0
    while any(by_root.values()):
        for r in list(by_root):
            if by_root[r]: out.append(by_root[r].pop(0))
    return out


class Net:
    def __init__(self, interval, max_requests, state):
        import requests
        self.s, self.interval, self.max, self.state, self.last, self.n = requests.Session(), max(0.6, interval), max_requests, state, 0.0, 0
        self.bad = 0

    def get(self, host, path, params):
        if self.n >= self.max: raise StopIteration('max requests')
        w = self.interval - (time.monotonic() - self.last)
        if w > 0: time.sleep(w)
        self.last = time.monotonic(); self.n += 1; self.state['requests'] = self.state.get('requests', 0) + 1
        try: r = self.s.get(f'https://{host}{path}', params=params, headers=UA, timeout=30)
        except Exception as e: print(f'  request failed: {type(e).__name__}: {e}'); self.bad += 1; r = None
        if r is not None and (r.status_code == 429 or r.status_code >= 500):
            print(f'  HTTP {r.status_code} - waiting 60 s'); self.bad += 1; time.sleep(60); r = None
        elif r is not None: self.bad = 0
        if self.bad >= 3: raise StopIteration('3 failed requests in a row (429/5xx/network) - stopped')
        return r


def load_library():
    p = os.path.join(ROOT, 'tests', 'private', 'abs_snapshot.json')
    asins, ta = set(), set()
    if not os.path.exists(p): print('no tests/private/abs_snapshot.json - library books are NOT skipped'); return asins, ta
    for d in json.load(open(p, encoding='utf-8'))['items'].values():
        md = d['media']['metadata']; asins.add(md.get('asin'))
        a0 = ((md.get('authors') or [{}])[0] or {}).get('name')
        ta.add((norm(md.get('title')), norm(a0)))
    return asins, ta


def valid(p, store, lib_asins, lib_ta):
    """'' if the product is a usable book of this store, else the reason (counted per page for the log)."""
    t, au = p.get('title'), [x.get('name') for x in p.get('authors') or [] if x.get('name')]
    if not (p.get('asin') and t and au): return 'no title/author'
    if str(p.get('language') or '').lower() != LANG[store]: return 'language ' + str(p.get('language') or '-').lower()
    if 'podcast' in str(p.get('content_delivery_type') or '').lower() or str(p.get('content_type') or '').lower() == 'podcast': return 'podcast'
    if 'placeholder' in str(p.get('publisher_name') or '').lower() or str(p.get('sku') or p.get('sku_lite') or '').startswith('PL_HLDR') \
            or str(p.get('release_date') or '')[:4] >= '2100': return 'placeholder'
    if (p.get('runtime_length_min') or 0) < 10: return 'runtime < 10 min'
    if p['asin'] in lib_asins or (norm(t), norm(au[0])) in lib_ta: return 'in library'
    return ''


def select(pool, state, store, split, n, min_leaf, spare=None, spread=False):
    """Deterministic pick from the pool: min_leaf per leaf (leaf order), the rest in proportion to the leaf sizes.
    spread (fresh sets, --exclude): the spare fill for exhausted leaves' quotas is spread in proportion to the leaf sizes over all
    leaves with spare books (the old fill - kept for train/holdout, so their rebuild stays identical - takes all from the first one).
    -> (picked list of pool entries, per-leaf deficit {leaf_id: books still wanted from that leaf})"""
    order = [l['id'] for l in state['leaf_order'][store]]
    by_leaf = collections.defaultdict(list)
    for e in pool:
        if e['store'] == store and (split == 'any' or e['split'] == split): by_leaf[e['leaf']].append(e)
    picked, taken, need = [], collections.Counter(), {}
    for lid in order:
        if len(picked) >= n: break
        got = by_leaf.get(lid, [])[:min_leaf]
        got = got[:n - len(picked)]
        picked += got; taken[lid] += len(got)
        if len(got) < min_leaf: need[lid] = min_leaf - len(got)
    rest = n - len(picked)
    if rest > 0:
        info = state['leaves'][store]
        w = {lid: info[lid]['total'] for lid in order if info.get(lid, {}).get('total')}
        tot = sum(w.values()) or 1
        quota = {lid: max(0, math.floor((n - min_leaf * len(order)) * w[lid] / tot)) if n > min_leaf * len(order) else 0 for lid in w}
        # leftover after flooring goes to the biggest leaves
        left = max(0, n - min_leaf * len(order)) - sum(quota.values())
        for lid in sorted(w, key=lambda x: -w[x])[:left]: quota[lid] += 1
        for lid in order:
            if rest <= 0: break
            want = quota.get(lid, 0)
            if not want: continue
            avail = by_leaf.get(lid, [])[taken[lid]:taken[lid] + min(want, rest)]
            picked += avail; taken[lid] += len(avail); rest -= len(avail)
            if len(avail) < want: need[lid] = need.get(lid, 0) + want - len(avail)
        info_ = state['leaves'][store]
        if spare is None: spare = all(v['pages'] or v['done'] for v in info_.values())  # every leaf asked once: no stratum left to fetch
        while rest > 0 and spare and spread:  # proportional passes over the leaves that still have books
            have = {lid: info[lid].get('total') or 1 for lid in order if len(by_leaf.get(lid, [])) > taken[lid]}
            if not have: break
            tot_, r0 = sum(have.values()), rest
            for lid in sorted(have, key=lambda x: -have[x]):
                if rest <= 0: break
                k = min(rest, max(1, math.floor(r0 * have[lid] / tot_)))
                avail = by_leaf[lid][taken[lid]:taken[lid] + k]
                picked += avail; taken[lid] += len(avail); rest -= len(avail)
        if rest > 0 and spare:  # quotas of exhausted leaves: fill from any leaf with spare books (leaf order)
            for lid in order:
                if rest <= 0: break
                avail = by_leaf.get(lid, [])[taken[lid]:taken[lid] + rest]
                picked += avail; taken[lid] += len(avail); rest -= len(avail)
    return picked, need


def write_outputs(out, pool, state, split, targets, min_leaf, name='', sel_pool=None):
    """name: output corpus_<name>.json (default the split); sel_pool: the pool entries the selection may pick (default all)."""
    corpus, recdir = {}, os.path.join(out, 'recordings')
    name = name or split
    os.makedirs(recdir, exist_ok=True)
    if not os.path.exists(os.path.join(recdir, '_misses.jsonl')): open(os.path.join(recdir, '_misses.jsonl'), 'w').close()
    for store, n in targets.items():
        picked, _ = select(pool if sel_pool is None else sel_pool, state, store, split, n, min_leaf, spare=True, spread=sel_pool is not None)
        if len(picked) < n: print(f"  {store}: only {len(picked)} of {n} books available")
        for e in picked: corpus[e['asin']] = {'store': store, 'lang': 'German' if store == 'de' else 'English', 'leaf': e['leaf'], 'leaf_path': e['leaf_path'], 'product': e['product']}
    n_new = 0
    for e in pool:  # recordings for EVERY pooled product (holdout runs need them too); cheap, offline
        host = HOSTS[e['store']]; url = f"https://{host}/1.0/catalog/products/{e['asin']}"; prm = product_params()
        path = os.path.join(recdir, rec_key('GET', url, prm) + '.json')
        if os.path.exists(path): continue
        body = json.dumps({'product': e['product'], 'response_groups': GROUPS.split(',')}, ensure_ascii=False)
        tmp = path + '.tmp'
        json.dump({'method': 'GET', 'url': url + '?' + urllib.parse.urlencode(prm), 'params': prm, 'status': 200, 'content_type': 'application/json',
                   'body': body, 'corpus': True}, open(tmp, 'w', encoding='utf-8'), ensure_ascii=False)
        os.replace(tmp, path); n_new += 1
    tmp = os.path.join(out, f'corpus_{name}.json.tmp')
    json.dump(corpus, open(tmp, 'w', encoding='utf-8'), ensure_ascii=False)
    os.replace(tmp, os.path.join(out, f'corpus_{name}.json'))
    by = collections.Counter(v['store'] for v in corpus.values())
    print(f"corpus_{name}.json: {len(corpus)} books ({', '.join(f'{k} {v}' for k, v in sorted(by.items()))}); pool {len(pool)}; new recordings {n_new}")
    return corpus


def write_rec(recdir, method, url, params, status, body):
    path = os.path.join(recdir, rec_key(method, url, params) + '.json')
    tmp = path + '.tmp'
    json.dump({'method': method, 'url': url + ('?' + urllib.parse.urlencode(params) if params else ''), 'params': params, 'status': status,
               'content_type': 'application/json', 'body': body, 'corpus': True}, open(tmp, 'w', encoding='utf-8'), ensure_ascii=False)
    os.replace(tmp, path)
    return path


def fill_misses(out, run_dir, net, state, save):
    """Second step after a replay run: the requests abs_ratings missed (each chunk's _misses.jsonl) are fetched live - only
    api.audible.de / api.audible.com, sequential - and stored as recordings, so the next replay of the same corpus has them.
    Single-product GETs (/catalog/products/<ASIN>) with the same params are fetched 50 at a time as one bulk request
    (/catalog/products?asins=..., same response_groups) and stored as single answers. Bulk requests of the full product groups
    (abs_ratings' prefetch; it falls back to the single products, which are recorded) are skipped. Other hosts are only counted."""
    recdir = os.path.join(out, 'recordings')
    miss, other = collections.OrderedDict(), collections.Counter()
    for root, _, files in os.walk(run_dir):
        if '_misses.jsonl' not in files: continue
        for l in open(os.path.join(root, '_misses.jsonl'), encoding='utf-8'):
            try: d = json.loads(l)
            except ValueError: continue
            u = urllib.parse.urlparse(d['url']); prm = d.get('params') or {}
            if u.netloc not in HOSTS.values() or d.get('method', 'GET').upper() != 'GET': other[u.netloc] += 1; continue
            if u.query: prm = {**dict(urllib.parse.parse_qsl(u.query)), **prm}
            url = d['url'].split('?')[0]
            if os.path.exists(os.path.join(recdir, rec_key('GET', url, d.get('params'), None) + '.json')): continue
            if prm.get('asins') and prm.get('response_groups') == GROUPS: other['(bulk prefetch, skipped)'] += 1; continue
            miss[(url, json.dumps(d.get('params'), sort_keys=True))] = (url, d.get('params'))
    single = collections.defaultdict(list)  # (host, params) -> asins
    rest = []
    for url, prm in miss.values():
        m = re.fullmatch(r'https://([^/]+)/1\.0/catalog/products/([A-Z0-9]{10})', url)
        if m and prm and set(prm) <= {'response_groups', 'image_sizes'}: single[(m.group(1), json.dumps(prm, sort_keys=True))].append(m.group(2))
        else: rest.append((url, prm))
    print(f"fill: {len(miss)} distinct missed Audible requests ({sum(len(v) for v in single.values())} single products in {len(single)} group(s), "
          f"{len(rest)} other); not fetched: {dict(other) or 'none'}")
    done = 0
    try:
        for (host, pj), asins in single.items():
            prm = json.loads(pj)
            for i in range(0, len(asins), 50):
                part = asins[i:i + 50]
                r = net.get(host, '/1.0/catalog/products', {'asins': ','.join(part), **prm}); save()
                if r is None or r.status_code != 200: continue
                try: prods = {p_.get('asin'): p_ for p_ in r.json().get('products') or []}
                except ValueError: continue
                for a_ in part:
                    if a_ in prods:
                        write_rec(recdir, 'GET', f'https://{host}/1.0/catalog/products/{a_}', prm, 200,
                                  json.dumps({'product': prods[a_], 'response_groups': prm.get('response_groups', '').split(',')}, ensure_ascii=False)); done += 1
                print(f"  [{state['requests']:5d}] {host} bulk {prm.get('response_groups')}: {len(part)} asked, {sum(a_ in prods for a_ in part)} answered", flush=True)
        for url, prm in rest:
            u = urllib.parse.urlparse(url)
            r = net.get(u.netloc, u.path, prm); save()
            if r is None or r.status_code == 429 or r.status_code >= 500: continue
            write_rec(recdir, 'GET', url, prm, r.status_code, r.text); done += 1
            print(f"  [{state['requests']:5d}] {u.path} {str(prm)[:80]}: HTTP {r.status_code}", flush=True)
    except StopIteration as e: print(f"fill stopped: {e}")
    print(f"fill: {done} recordings written")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--out', required=True)
    ap.add_argument('--split', choices=['train', 'holdout', 'any'], default='train', help="'any' (only with --select-only): both hash splits")
    ap.add_argument('--n-en', type=int, default=150); ap.add_argument('--n-de', type=int, default=0)
    ap.add_argument('--train-frac', type=float, default=0.667); ap.add_argument('--min-per-leaf', type=int, default=4)
    ap.add_argument('--max-pages', type=int, default=10, help='pages per leaf at most'); ap.add_argument('--max-requests', type=int, default=40)
    ap.add_argument('--interval', type=float, default=0.8); ap.add_argument('--seed', type=int, default=1)
    ap.add_argument('--select-only', action='store_true', help='no network: selection + recordings from the pool')
    ap.add_argument('--fill-misses', default='', help='run dir of tools/corpus_run.sh: fetch the Audible requests the replay missed (then stop)')
    ap.add_argument('--name', default='', help='--select-only: write corpus_<name>.json instead of corpus_<split>.json')
    ap.add_argument('--exclude', nargs='*', default=[], help='--select-only: corpus files (relative to --out or absolute) whose books are never picked')
    ap.add_argument('--sort', default='BestSellers', help="products_sort_by for the category pages (e.g. -ReleaseDate): another order reaches books past Audible's page limit; own state_<sort>.json, same pool")
    a = ap.parse_args()
    if a.interval < 0.6: sys.exit('--interval must be >= 0.6 s')
    if (a.name or a.exclude or a.split == 'any') and not a.select_only: sys.exit('--name / --exclude / --split any only with --select-only')
    if a.name and not re.fullmatch(r'[A-Za-z0-9_]+', a.name): sys.exit('--name: letters, digits, _ only')
    if a.name in ('train', 'holdout') and (a.exclude or a.split == 'any'): sys.exit(f'--name {a.name} would overwrite the {a.name} corpus')
    os.makedirs(a.out, exist_ok=True)
    sp, pp = os.path.join(a.out, 'state.json' if a.sort == 'BestSellers' else 'state_' + re.sub(r'\W', '_', a.sort) + '.json'), os.path.join(a.out, 'pool.jsonl')
    state = json.load(open(sp, encoding='utf-8')) if os.path.exists(sp) else {'requests': 0, 'leaves': {}, 'leaf_order': {}, 'train_frac': a.train_frac}
    if abs(state.get('train_frac', a.train_frac) - a.train_frac) > 1e-9: sys.exit(f"--train-frac differs from this corpus ({state['train_frac']}) - the sets would overlap")
    pool = [json.loads(l) for l in open(pp, encoding='utf-8')] if os.path.exists(pp) else []
    seen = {e['asin'] for e in pool}
    targets = {k: v for k, v in (('com', a.n_en), ('de', a.n_de)) if v > 0}
    def save():
        tmp = sp + '.tmp'; json.dump(state, open(tmp, 'w', encoding='utf-8'), ensure_ascii=False); os.replace(tmp, sp)
    net = Net(a.interval, 0 if a.select_only else a.max_requests, state)
    if a.fill_misses:
        fill_misses(a.out, a.fill_misses, net, state, save)
        print(f"requests this call {net.n} (all calls {state['requests']})"); return
    lib_asins, lib_ta = load_library()
    t0, stop = time.time(), ''
    try:
        for store in targets:  # category tree (cached; one request per store)
            cp = os.path.join(a.out, f'categories_{store}.json')
            if not os.path.exists(cp):
                r = net.get(HOSTS[store], '/1.0/catalog/categories', {'categories_num_levels': 3})
                if r is None or r.status_code != 200: sys.exit(f'category tree of {store} not loadable')
                open(cp, 'w', encoding='utf-8').write(r.text)
            if store not in state['leaf_order']:
                state['leaf_order'][store] = interleave(leaves_of(json.load(open(cp, encoding='utf-8'))), a.seed)
                state['leaves'][store] = {l['id']: {'path': l['path'], 'pages': [], 'total': None, 'done': False} for l in state['leaf_order'][store]}
                save()
        poolf = open(pp, 'a', encoding='utf-8')
        while not a.select_only:
            # next page: the store furthest from its target; inside it the first leaf (phase order) that still wants books
            todo = []
            for store, n in targets.items():
                picked, need = select(pool, state, store, a.split, n, a.min_per_leaf)
                if len(picked) >= n: continue
                info = state['leaves'][store]
                cand = [lid for lid in [l['id'] for l in state['leaf_order'][store]] if not info[lid]['done'] and (not info[lid]['pages'] or lid in need)]
                if cand: todo.append((len(picked) / n, store, cand[0]))
            if not todo: stop = 'targets reached (or every leaf exhausted)'; break
            _, store, lid = min(todo)
            li = state['leaves'][store][lid]; page = (max(li['pages']) + 1) if li['pages'] else 1
            prm = {'category_id': lid, 'num_results': 50, 'page': page, 'products_sort_by': a.sort, **product_params()}
            r = net.get(HOSTS[store], '/1.0/catalog/products', prm)
            prods = None
            if r is not None and r.status_code == 200:
                try: d = r.json(); prods = d.get('products') or []; li['total'] = li['total'] or d.get('total_results')
                except ValueError: prods = None
            if r is not None and r.status_code != 200 and r.status_code < 500 and r.status_code != 429: prods = []  # e.g. page past the end
            if prods is None: continue  # transient: asked again (Net stops after 3 failures)
            li['pages'].append(page)
            new, why = 0, collections.Counter()
            for p in prods:
                if p.get('asin') in seen: why['seen'] += 1; continue
                if (w_ := valid(p, store, lib_asins, lib_ta)): why[w_] += 1; continue
                e = {'asin': p['asin'], 'store': store, 'leaf': lid, 'leaf_path': li['path'], 'split': split_of(p['asin'], a.train_frac), 'product': p}
                pool.append(e); seen.add(p['asin']); poolf.write(json.dumps(e, ensure_ascii=False) + '\n'); new += 1
            poolf.flush()
            li.setdefault('empty', 0); li['empty'] = 0 if new else li['empty'] + 1
            # a leaf whose pages bring nothing usable twice in a row (other-language products, library books) is given up
            if len(prods) < 50 or page >= a.max_pages or page * 50 >= (li['total'] or 0) or li['empty'] >= 2: li['done'] = True
            save()
            print(f"  [{state['requests']:5d}] {store} p{page} {li['path'][:70]}: {len(prods)} products, {new} new valid (total {li['total']})"
                  + (f"; skipped: {', '.join(f'{k} {v}' for k, v in why.most_common(3))}" if why else ''), flush=True)
    except StopIteration as e: stop = str(e)
    save()
    print(f"stopped: {stop or 'select only'}; requests this call {net.n} (all calls {state['requests']}), {time.time() - t0:.0f} s")
    sel_pool = None
    if a.exclude or a.name:  # fresh set: not in the excluded corpora, library re-checked (the snapshot may be newer than the pool)
        excl, why = set(), collections.Counter()
        for f in a.exclude:
            excl |= set(json.load(open(f if os.path.isabs(f) else os.path.join(a.out, f), encoding='utf-8')))
        sel_pool = []
        for e in pool:
            if e['asin'] in excl: why['excluded corpus'] += 1; continue
            if (w_ := valid(e['product'], e['store'], lib_asins, lib_ta)): why[w_] += 1; continue
            sel_pool.append(e)
        print(f"selection pool: {len(sel_pool)} of {len(pool)} ({', '.join(f'{k} {v}' for k, v in why.most_common())}); excluded ASINs {len(excl)}")
    write_outputs(a.out, pool, state, a.split, targets, a.min_per_leaf, a.name, sel_pool)


if __name__ == '__main__': main()
