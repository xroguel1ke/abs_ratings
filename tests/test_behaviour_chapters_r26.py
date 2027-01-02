"""Review round 26: names-only branch of chapter_audio.decide_lists - the file's first mark holds Audible's short 'Opening Credits'
AND chapter one (Mavericks, The Ibarra Sanction, The Remaining: Allegiance): it must be named after chapter one, not after the credits.
Run: python runner.py r26_chapters_test.py  (CA_PATH = the chapter_audio.py to test; REAL_DIR = abs_scripts mount for the real-data test)"""
import importlib.util, json, os, random, sys

CA_PATH = os.environ.get('CA_PATH', os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'chapter_audio.py'))
sys.path.insert(0, os.path.dirname(CA_PATH))
_spec = importlib.util.spec_from_file_location('chapter_audio_r26', CA_PATH)
CA = importlib.util.module_from_spec(_spec); _spec.loader.exec_module(CA)


def _book(front, n=24, seed=3):
    """Audible list: front matter [(title, seconds)] then n chapters ~25 min; pauses: 3.4 s breaks at every start + sentence pauses."""
    rnd = random.Random(seed)
    chs, t = [], 0.0
    for title, l in front: chs.append((t, l, title)); t += l
    for i in range(n):
        l = 1500.0 * rnd.uniform(0.6, 1.4)
        chs.append((t, l, f"Chapter {i + 1}: The {['Road', 'Fire', 'Sea', 'Wall'][i % 4]}")); t += l
    sil, x = [], 5.0
    while x < t:
        d = rnd.uniform(0.6, 1.6); sil.append((x, x + d)); x += d + rnd.uniform(3, 12)
    for s, _, _ in chs[1:]: sil.append((s - 2.6, s + 0.8))
    return chs, t, sorted(sil)


def _own(starts, dur):
    """The file's own numbered marks ('01', '02' ...) at the given starts."""
    return [{'start': s, 'end': (starts[i + 1] if i + 1 < len(starts) else dur), 'title': f"{i + 1:02d}"} for i, s in enumerate(starts)]


def test_first_mark_with_credits_takes_chapter_one():
    chs, dur, sil = _book([('Opening Credits', 18.0)])
    own = _own([0.0] + [c[0] for c in chs[2:]], dur)  # mark 0 = credits + chapter 1
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    assert new and 'names only' in why, why
    titles = [c['title'] for c in new]
    assert titles == [c[2] for c in chs[1:]], titles[:3]  # 'Chapter 1: ...', 'Chapter 2: ...' - nothing shifted, nothing lost
    assert [c['start'] for c in new] == [c['start'] for c in own]  # the file's own times are kept


def test_first_mark_with_credits_and_dedication_takes_the_chapter_that_fills_it():
    chs, dur, sil = _book([('Opening Credits', 15.0), ('Dedication', 11.0)])  # The Quantum Magician
    own = _own([0.0] + [c[0] for c in chs[3:]], dur)
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    assert new and 'names only' in why, why
    assert new[0]['title'] == 'Chapter 1: The Road' and new[1]['title'] == 'Chapter 2: The Fire', [c['title'] for c in new[:3]]


def test_separate_credits_mark_unchanged():
    chs, dur, sil = _book([('Opening Credits', 18.0)])
    own = _own([c[0] for c in chs], dur)  # the file has its own credits mark
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    assert new and 'names only' in why, why
    assert [c['title'] for c in new] == [c[2] for c in chs]


def test_long_intro_keeps_its_name():
    chs, dur, sil = _book([('Introduction', 300.0)])  # not a short credits chapter: the nearest name stays
    own = _own([0.0] + [c[0] for c in chs[2:]], dur)
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    assert new and 'names only' in why, why
    assert [c['title'] for c in new[:3]] == ['Introduction', 'Chapter 1: The Road', 'Chapter 2: The Fire'] and abs(new[1]['start'] - 300) < 5   # F3649: and the chapter behind it gets a mark


def test_inner_short_header_unchanged():
    # an inner mark holding a short 'Part Two' header + chapter 13 keeps its nearest name (the fix touches only the first mark)
    chs, dur, sil = _book([('Opening Credits', 18.0)])
    t13 = chs[13][0]
    chs = chs[:13] + [(t13, 40.0, 'Part Two')] + [(t13 + 40.0, chs[13][1] - 40.0, chs[13][2])] + chs[14:]
    sil = sorted(sil + [(t13 + 40.0 - 2.6, t13 + 40.0 + 0.8)])
    own = _own([c[0] for c in chs if c[2] != chs[14][2]], dur)  # credits mark, no mark at chapter 13's own start
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    assert new and 'names only' in why, why
    assert new[0]['title'] == 'Opening Credits' and new[13]['title'] == 'Part Two', [c['title'] for c in new[12:15]]


REAL = os.environ.get('REAL_DIR', '/d')
CASES = {  # item -> (journal run, Audible ASIN, silence cache file, first two names expected)
    'a9aa64cd-5a00-455b-9c06-31e9232bd607': ('20261128-235238', '1772306932', '089d8f2f4c5fd2534e329330fec83c925a5adcb1.json', ['Chapter One', 'Chapter Two']),
    '424a57c5-cd51-41ea-bae1-4ec01dbed4e4': ('20261129-013026', 'B0774Z1KTV', 'c80d4ed6bd873aa38c6e58a90ada0a1587b95d10.json', ['Chapter 1', 'Chapter 2']),
    'd239266f-a855-4324-aadd-bb10a3286ed1': ('20261128-193157', 'B00Q7A8GNU', '24763b546d2bbfa0b844d789b9ea8ab07cf8456f.json', ['Chapter One: Lines', 'Chapter Two: Killer']),
}


def test_real_books_mavericks_ibarra_remaining():
    """Real data (read only): the journaled own marks of the 3 books, Audible's cached list, the cached pauses. Skipped without the mount."""
    if not os.path.exists(os.path.join(REAL, 'changes.jsonl')): print('   (skipped: no', REAL, ')'); return
    aud = json.load(open(os.path.join(REAL, 'cache', 'audible_chapters.json')))
    old = {}
    with open(os.path.join(REAL, 'changes.jsonl'), encoding='utf-8') as f:
        for line in f:
            if '"audible_chapters_audio"' not in line or '"chapters"' not in line: continue
            d = json.loads(line)
            if d['item'] in CASES and d['run'] == CASES[d['item']][0]: old[d['item']] = d
    assert len(old) == 3, sorted(old)
    for item, (run, asin, sf, want) in CASES.items():
        d = old[item]; own = d['old']; dur = float(own[-1]['end'])
        sil = [tuple(x) for x in json.load(open(os.path.join(REAL, 'cache', 'silences', sf)))]
        new, why = CA.decide(own, dur, aud[asin]['aud'], sil)
        assert new and 'names only' in why, (d['title'], why)
        titles = [c['title'] for c in new]
        assert titles[:2] == want, (d['title'], titles[:3])
        assert titles[1:] == [c['title'] for c in d['new']][1:], d['title']  # every other mark keeps the journaled name
        assert len(set(titles)) == len(titles) and 'Opening Credits' not in titles, d['title']


def test_first_mark_skips_long_front_matter():
    """pre-deploy reviews: credits + 'The Story So Far' (208 s) / 'Acknowledgments' (159 s) + chapter 1 in mark 0 - the name is chapter 1
    (B0FBMNTKGW, B00ARJR6MY); with credits + chapters 1 AND 2 in mark 0 it is chapter 1, not the longer chapter 2 (B08GGD1BH1)"""
    for fm in (('The Story So Far..', 208.0), ('Acknowledgments', 159.0), ('Recap', 568.0), ('Dramatis Personae', 218.0)):
        chs, dur, sil = _book([('Opening Credits', 18.0), fm], n=30)
        own = _own([0.0] + [c[0] for c in chs[3:]], dur)
        new, why = CA.decide(own, dur, (chs, None, None), sil)
        assert new and new[0]['title'] == 'Chapter 1: The Road', (fm, [c['title'] for c in new[:2]], why)
    chs, dur, sil = _book([('Opening Credits', 18.0)], n=30, seed=5)
    chs[1] = (chs[1][0], 600.0, chs[1][2])
    own = _own([0.0] + [c[0] for c in chs[3:]], dur)  # mark 0 = credits + chapter 1 + chapter 2
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    if new and 'names only' in why: assert new[0]['title'] == 'Chapter 1: The Road', [c['title'] for c in new[:2]]


def test_front_matter_pattern():
    for t in ('Dedication', 'Epigraph', 'Foreword', "Author's Note", 'Acknowledgements', 'The Story So Far..', 'Previously in The Expanse',
              'What Has Gone Before', 'A Brief Refresher', 'Content Warning', 'Dramatis Personae', 'Characters', 'Introduction by Jim Butcher',
              'Foreword: A Fox for All Seasons', 'Summary of Book 1', 'Synopsis of Shadowmarch', 'Book 2 Recap', 'Recap of Book 2', 'Character Profiles',
              'Preface and Acknowledgements', 'A Note on Pronunciation'):
        assert CA.RE_FRONT_MATTER.match(t), t
    for t in ('Prologue', 'Chapter 1: The Road', 'One', 'Part One: The Fall', 'Part 1', 'Part One', 'Book Two', 'Mapping the Stars', 'Introduction to Chaos', 'Summary Judgment'):
        assert not CA.RE_FRONT_MATTER.match(t), t
