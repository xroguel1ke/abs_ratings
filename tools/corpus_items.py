"""Turn a corpus (tools/corpus_fetch.py: corpus_<split>.json) into fake ABS items that look like fresh audiobook-chain imports, in
chunks for tools/corpus_run.sh. Offline, no network.

Per book (as ABS shows a chain import before abs_ratings ran):
  folder   'Author/Series/NN - Title {Narrator}' (Audible series with a number) or 'Author/Title {Narrator}'
  metadata title / subtitle = Audible's title / subtitle as the shop writes them (file tags), authors, narrators, Audible series +
           number (tags), publisher, year, language, ASIN set; genres ['Audiobook'] (placeholder); no description, no cover
  file     one .m4b, duration = Audible runtime, metaTags = the same values (tagTitle, tagSubtitle, tagAlbum, tagArtist ...), no chapters
  addedAt  one hour ago (new-book rules apply: NEW_BOOK_DAYS; the fresh data dir has no history)
Writes <out>/chunk_NNN.json ({library, items, list} = fake_abs.py --extra format) + chunk_NNN_keys.txt, and copies the two source-check
canary products from tests/private/recordings into the corpus recordings (if recorded there).
Usage: python -I tools/corpus_items.py --corpus /corpus/pilot/corpus_train.json --out /corpus/pilot/runs/r1 --chunk 500 [--limit N]"""
import argparse, hashlib, json, os, re, shutil, sys, time

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
sys.path.insert(0, ROOT)


def seq_str(q):
    q = str(q or '').strip()
    if re.fullmatch(r'\d+', q): return f"{int(q):02d}"
    if re.fullmatch(r'\d+\.\d+', q): a, b = q.split('.'); return f"{int(a):02d}.{b}"
    return q


def clean(s): return re.sub(r'\s+', ' ', str(s or '').replace('/', '-').replace('\\', '-')).strip()


def make_item(asin, e, lib, folder_id, now_ms):
    p = e['product']
    title, sub = p.get('title'), p.get('subtitle') or None
    # 2026-12-11: real chain imports carry a subtitle tag rarely (live logs since 12-05: 4 tag subtitles vs 40 empty) - 1 in 10 keeps it
    if int(hashlib.sha1(('sub' + asin).encode()).hexdigest()[:8], 16) % 10: sub = None
    authors = [x['name'] for x in p.get('authors') or [] if x.get('name')]
    narr = [x['name'] for x in p.get('narrators') or [] if x.get('name')]
    ser = next((s for s in p.get('series') or [] if s.get('title') and s.get('sequence')), None)
    ntag = f" {{{', '.join(narr[:3])}}}" if narr else ''
    folder = (f"{clean(authors[0])}/{clean(ser['title'])}/{seq_str(ser['sequence'])} - {clean(title)}{ntag}" if ser
              else f"{clean(authors[0])}/{clean(title)}{ntag}")
    year = str(p.get('release_date') or p.get('issue_date') or '')[:4] or None
    dur = float((p.get('runtime_length_min') or 0) * 60)
    iid = f"corpus-{asin}"
    series = [{'id': f"ser-{ser['asin'] if ser.get('asin') else ser['title']}", 'name': ser['title'], 'sequence': str(ser['sequence'])}] if ser else []
    md = {'title': title, 'subtitle': sub, 'authors': [{'id': f"au-{a}", 'name': a} for a in authors], 'narrators': narr, 'series': series,
          'genres': ['Audiobook'], 'publishedYear': year, 'publishedDate': None, 'publisher': p.get('publisher_name'), 'description': None,
          'isbn': None, 'asin': asin, 'language': e['lang'], 'explicit': bool(p.get('is_adult_product')), 'abridged': False}
    names = lambda xs: ', '.join(xs)
    tags = {'tagTitle': title, 'tagSubtitle': sub, 'tagAlbum': title, 'tagArtist': names(authors), 'tagAlbumArtist': names(authors),
            'tagComposer': names(narr), 'tagGenre': 'Audiobook', 'tagSeries': ser['title'] if ser else None, 'tagSeriesPart': str(ser['sequence']) if ser else None,
            'tagASIN': asin, 'tagDate': year, 'tagPublisher': p.get('publisher_name'), 'tagLanguage': e['lang']}
    tags = {k: v for k, v in tags.items() if v}
    path = f"/data/media/books/audiobooks/{folder}"
    fname = f"{clean(title)[:60]}.m4b"
    af = {'index': 1, 'ino': str(int(hashlib.sha1(asin.encode()).hexdigest()[:15], 16)), 'metadata': {'filename': fname, 'ext': '.m4b', 'path': f"{path}/{fname}", 'relPath': fname,
          'size': int(dur * 8000), 'mtimeMs': now_ms, 'ctimeMs': now_ms, 'birthtimeMs': 0}, 'addedAt': now_ms, 'updatedAt': now_ms,
          'format': 'QuickTime / MOV', 'duration': dur, 'bitRate': 64000, 'language': 'deu' if e['lang'] == 'German' else 'eng', 'codec': 'aac',
          'chapters': [], 'metaTags': tags, 'exclude': False, 'error': None}
    media = {'id': f"m-{iid}", 'metadata': md, 'coverPath': None, 'tags': [], 'audioFiles': [af], 'chapters': [], 'duration': dur,
             'size': int(dur * 8000), 'numTracks': 1, 'numAudioFiles': 1, 'numChapters': 0, 'libraryItemId': iid}
    item = {'id': iid, 'ino': str(int(hashlib.sha1(('d' + asin).encode()).hexdigest()[:15], 16)), 'libraryId': lib, 'folderId': folder_id, 'path': path, 'relPath': folder,
            'isFile': False, 'mtimeMs': now_ms, 'ctimeMs': now_ms, 'birthtimeMs': 0, 'addedAt': now_ms, 'updatedAt': now_ms,
            'isMissing': False, 'isInvalid': False, 'mediaType': 'book', 'media': media, 'tags': []}
    lmd = dict(md, authorName=names(authors), narratorName=names(narr),
               seriesName=', '.join(f"{s['name']} #{s['sequence']}" for s in series), titleIgnorePrefix=title)
    lmd.pop('authors'); lmd.pop('narrators'); lmd.pop('series')
    listing = dict(item, media={k: v for k, v in media.items() if k not in ('audioFiles', 'chapters')} | {'metadata': lmd})
    return iid, item, listing


def copy_canaries(rec_dir):
    """The source-check products (source_health.AUDIBLE_CANARIES) from the regular recordings, so a breaker check in replay finds them."""
    from recorder import _key
    import source_health as SH
    src = re.search(r'^AUDIBLE_API_GROUPS = "([^"]+)"', open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read(), re.M).group(1)
    n = 0
    for asin, dom in SH.AUDIBLE_CANARIES:
        url = f"https://{dom.replace('www.', 'api.')}/1.0/catalog/products/{asin}"
        k = _key('GET', url, {"response_groups": src, "image_sizes": "500,1215"}, None) + '.json'
        s, d = os.path.join(ROOT, 'tests', 'private', 'recordings', k), os.path.join(rec_dir, k)
        if os.path.exists(s) and not os.path.exists(d): shutil.copyfile(s, d); n += 1
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--corpus', required=True); ap.add_argument('--out', required=True); ap.add_argument('--chunk', type=int, default=500)
    ap.add_argument('--limit', type=int, default=0); ap.add_argument('--snapshot', default=os.path.join(ROOT, 'tests', 'private', 'abs_snapshot.json'))
    ap.add_argument('--recordings', default='', help='corpus recordings dir (default: <corpus dir>/recordings)')
    a = ap.parse_args()
    corpus = json.load(open(a.corpus, encoding='utf-8'))
    snap = json.load(open(a.snapshot, encoding='utf-8'))
    lib = snap['libraries']['libraries'][0]['id'] if isinstance(snap['libraries'], dict) else snap['libraries'][0]['id']
    folder_id = ((snap['libraries']['libraries'][0] if isinstance(snap['libraries'], dict) else snap['libraries'][0]).get('folders') or [{}])[0].get('id')
    now_ms = int(time.time() * 1000) - 3600_000
    asins = sorted(corpus)
    if a.limit: asins = asins[:a.limit]
    os.makedirs(a.out, exist_ok=True)
    n_chunks = 0
    for c in range(0, len(asins), a.chunk):
        items, lst, keys = {}, [], []
        for asin in asins[c:c + a.chunk]:
            iid, it, li = make_item(asin, corpus[asin], lib, folder_id, now_ms)
            items[iid] = it; lst.append(li); keys.append(f"{lib}_{iid}")
        name = f"chunk_{c // a.chunk:03d}"
        json.dump({'library': lib, 'items': items, 'list': lst}, open(os.path.join(a.out, name + '.json'), 'w', encoding='utf-8'), ensure_ascii=False)
        open(os.path.join(a.out, name + '_keys.txt'), 'w').write('\n'.join(keys) + '\n')
        n_chunks += 1
    rec = a.recordings or os.path.join(os.path.dirname(os.path.abspath(a.corpus)), 'recordings')
    print(f"{len(asins)} books -> {n_chunks} chunk(s) in {a.out} (library {lib}); canary recordings copied: {copy_canaries(rec)}")


if __name__ == '__main__': main()
