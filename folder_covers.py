"""F1741: covers of e-books that lie in the book folder on the hard disks. ABS takes a picture it finds beside the book (cover.jpg, left there by the program the library came from) and shows it from there: every look
at the shelf in a size it has not kept yet wakes a disk. The very same picture is uploaded once through ABS's cover upload (abs_ratings.cover_to_metadata, as for the audiobooks since 2026-11-19); ABS keeps it in
/metadata/items/<id>/ on the SSD. Nothing in the book folder is touched, and ABS does not go back: it looks for a picture in the folder only while a book has none (64 audiobooks moved since November, 0 came back).
Read is only what lies on the SSD cache (a new import), everything else between 02:00 and 04:00 (chapter_audio.AUDIO_WINDOW): a run in that time, or the web UI's night job (open_work)."""
import logging, os, time

FILE = 'folder_covers1741.json'  # {'n': still on the disks, 'full': the day all of them were tried, 'b': {item: [tries, time]}}
PER_RUN, SECONDS, TRIES, AGAIN, REST = 100, 180, 2, 30 * 86400, 20 * 3600  # REST: one try a night, else an ABS that is away for half an hour used up both


def open_work(st):
    """For the web UI: is there a cover to be copied tonight?"""
    st = st if isinstance(st, dict) else {}
    return (st.get('n') or 0) > 0 and st.get('full') != time.strftime('%Y-%m-%d')


def in_folder(it):
    p = str((it.get('media') or {}).get('coverPath') or '')
    return bool(p) and not p.startswith('/metadata/')


def run(A, E, rows, state, dry, st, only=None):
    """rows: [(library, item)] of a listing. only: the new books of a quick run. -> how many were copied"""
    import chapter_audio as CA
    if not A.COVERS_TO_METADATA or getattr(A, 'ONLY_ITEMS', None): return 0
    path = os.path.join(A.SCRIPT_DIR, FILE); d = A.rw_json(path, track=False) if os.path.exists(path) else {}; d = d if isinstance(d, dict) else {}; old = repr(d)
    tried, now, t0 = dict(d.get('b') or {}), int(time.time()), time.monotonic(); listed = E.cover_list1121(); night = CA.audio_window_open()
    # a WRONG cover is replaced by another step, which asks whether a cover was written since the complaint; two tries, then a month's rest (ABS keeps its covers in the book folder, or went back to it)
    rest = [(l, i) for l, i in rows if in_folder(i) and not i.get('isMissing') and (listed.get(f"{l}_{i['id']}") or {}).get('code') != 'WRONG' and not ((e := tried.get(i['id']) or [0, 0])[0] >= TRIES and now - e[1] < AGAIN)]
    ssd = {i['id'] for _, i in rest if CA.cache_path(i['media']['coverPath'])}
    todo = sorted((x for x in rest if (only is None or x[1]['id'] in only) and (night or x[1]['id'] in ssd) and x[1]['id'] not in A.COVERS_SET and now - (tried.get(x[1]['id']) or [0, 0])[1] >= REST and not A.cover_undone(f"{x[0]}_{x[1]['id']}")), key=lambda x: (x[1]['id'] not in ssd, str(x[1].get('path'))))
    n = bad = 0; seen = set()
    for l, i in todo:
        if len(seen) >= PER_RUN or bad >= 3 or time.monotonic() - t0 > SECONDS or seen and len(seen) % 10 == 0 and E.audio_waiting799() or not (CA.audio_window_open() or i['id'] in ssd): break
        k = f"{l}_{i['id']}"; seen.add(i['id'])
        if dry and not A.DRY_RUN: n += 1; continue
        ok = A.cover_to_metadata(i['id'], k, (i['media'].get('metadata') or {}).get('title'), i['media']['coverPath'])
        n, bad = n + bool(ok), 0 if ok else bad + 1
        if A.DRY_RUN: continue
        tried[i['id']] = [(tried.get(i['id']) or [0])[0] + 1, now]
        if ok:
            i['media']['coverPath'] = f"/metadata/items/{i['id']}/"; s = (state or {}).get(i['id']) or {}
            if s.get('t', 0) >= (i.get('updatedAt') or 0): s['t'] = int(time.time() * 1000) + 5000  # the write alone does not make the book due again (F803)
    left = sum(in_folder(i) for _, i in rest)
    if n: st['folder_covers'] = st.get('folder_covers', 0) + n; logging.info(f"   🖼️ {n} covers copied from the book folders to ABS's metadata folder, {left if not (dry or A.DRY_RUN) else left - n} more lie there (read at night)")
    if not dry and not A.DRY_RUN:
        here = {i['id'] for _, i in rows}; new = {'n': left, 'b': {k: v for k, v in tried.items() if k in here or only is not None}}
        if full := (d.get('full') if not night or only is not None or len(seen) < len(todo) else time.strftime('%Y-%m-%d')): new['full'] = full
        if repr(new) != old and (new['n'] or new['b'] or d): A.rw_json(path, new)
    return n


def night(A, E, rows, dry):
    """The web UI's night job: with the state of the e-books, so that the copied covers make no book due."""
    path = os.path.join(A.SCRIPT_DIR, 'ebook_state.json'); state = A.rw_json(path, track=False) if os.path.exists(path) else {}
    n = run(A, E, rows, state if isinstance(state, dict) else {}, dry, {})
    if n and state and not dry and not A.DRY_RUN: A.rw_json(path, state)
    return n
