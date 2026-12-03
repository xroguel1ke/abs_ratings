"""Review round 28: F384 - an Audible list of only numbered chapters plus credits ('Opening Credits, Chapter 1..N, End Credits') or
spelled-out numbers ('Chapter One') has no names either - the file's own names stay; F385 - long Opening Credits (>= 60 s) merged into
the file's first mark: mark 0 takes chapter one's name"""
import importlib.util, os, random, sys
os.environ.setdefault('CONFIG_DIR', __import__('tempfile').mkdtemp())
CA_PATH = os.path.join(os.path.dirname(__file__), '..', 'chapter_audio.py')
_spec = importlib.util.spec_from_file_location('chapter_audio_r28', CA_PATH)
CA = importlib.util.module_from_spec(_spec); _spec.loader.exec_module(CA)
WORDS = ['One', 'Two', 'Three', 'Four', 'Five', 'Six', 'Seven', 'Eight', 'Nine', 'Ten', 'Eleven', 'Twelve', 'Thirteen', 'Fourteen', 'Fifteen',
         'Sixteen', 'Seventeen', 'Eighteen', 'Nineteen', 'Twenty']


def _book(front, n, name, back=(), seed=7):
    rnd = random.Random(seed); chs, t = [], 0.0
    for title, l in front: chs.append((t, l, title)); t += l
    for i in range(n):
        l = 1500.0 * rnd.uniform(0.6, 1.4); chs.append((t, l, name(i))); t += l
    for title, l in back: chs.append((t, l, title)); t += l
    sil, x = [], 5.0
    while x < t:
        d = rnd.uniform(0.6, 1.6); sil.append((x, x + d)); x += d + rnd.uniform(3, 12)
    for s, _, _ in chs[1:]: sil.append((s - 2.6, s + 0.8))
    return chs, t, sorted(sil)


def _own_named(starts, dur, off=0.0):
    names = ['Wolves', 'Fire', 'Sea', 'Wall', 'Road']
    return [{'start': max(0.0, s + (off if i else 0)), 'end': (starts[i + 1] + off if i + 1 < len(starts) else dur), 'title': f"Chapter {i + 1}: {names[i % 5]}"}
            for i, s in enumerate(starts)]


def test_patterns():
    for t in ('Opening Credits', 'End Credits', 'Vorspann'): assert CA.RE_CREDITS.match(t), t
    for t in ('Chapter One', 'Chapter Twenty-Three', 'Kapitel Zwei' if False else 'Chapter Nineteen'): assert CA.RE_WORD_NUMBER.match(t), t
    for t in ('Credits Roll In', 'Chapter One: Wolves', 'One Last Time'): assert not (CA.RE_CREDITS.match(t) or CA.RE_WORD_NUMBER.match(t)), t


def test_credits_numbered_list_keeps_own_names():
    chs, dur, sil = _book([('Opening Credits', 20.0)], 20, lambda i: f"Chapter {i + 1}", back=[('End Credits', 40.0)])
    own = _own_named([0.0] + [c[0] for c in chs[2:-1]], dur)  # the file's 20 named chapters (credits inside its first / last)
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    titles = [c['title'] for c in new] if new else []
    assert new is None or any(t.startswith('Chapter 1: Wolves') for t in titles), (titles[:3], why)
    assert not titles or not any(t == 'Chapter 2' for t in titles), (titles[:3], why)


def test_word_number_list_keeps_own_names():
    chs, dur, sil = _book([], 20, lambda i: f"Chapter {WORDS[i]}")
    own = _own_named([c[0] for c in chs], dur)
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    titles = [c['title'] for c in new] if new else []
    assert not titles or titles[0] == 'Chapter 1: Wolves', (titles[:3], why)


def test_long_opening_credits_merged_into_mark0():
    for cl in (75.0, 110.0):
        chs, dur, sil = _book([('Opening Credits', cl)], 24, lambda i: f"Chapter {i + 1}: The {['Road', 'Fire', 'Sea', 'Wall'][i % 4]}")
        own = [{'start': s, 'end': (e if False else 0), 'title': f"{i + 1:02d}"} for i, (s, e) in enumerate([(0.0, 0)] + [(c[0], 0) for c in chs[2:]])]
        for i in range(len(own)): own[i]['end'] = own[i + 1]['start'] if i + 1 < len(own) else dur
        new, why = CA.decide(own, dur, (chs, None, None), sil)
        assert new and new[0]['title'] == 'Chapter 1: The Road', (cl, [c['title'] for c in new[:2]] if new else None, why)


def test_r28_author_guards_in_source():
    """F386: the new-book cleanup never drops an ABS author Audible names plainly on this product (Stephen King on Faithful - a role name
    elsewhere); F387: a co-author with own books takes the 'Lucifer's Hammer' rule (co_close_) too"""
    src = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()
    assert "and not any(any(match_author([a_], b_) for b_ in aud_auth_r_) and not any(match_author([a_], b_) for b_ in aud_auth)" in src and "(SERIES_AUTHOR_N.get((lib_id, sk3_, name_key(a_)), 0) - 1) * 2 > nb_ - 1" in src
    i = src.index("co_close_ = bool("); j = src.index("or co_ser_ok(co_) or co_close_)")
    assert i < j


def test_names_mapped_onto_audible_times_with_offset():
    """pre-deploy review: a file 30 s off Audible (marks off the pauses) - the names go onto Audible's times (mark 0 is no drift)"""
    chs, dur, sil = _book([('Opening Credits', 20.0)], 20, lambda i: f"Chapter {i + 1}", back=[('End Credits', 40.0)])
    own = _own_named([0.0] + [c[0] for c in chs[2:-1]], dur, off=30.0)
    new, why = CA.decide(own, dur, (chs, None, None), sil)
    assert new, why
    titles = [c['title'] for c in new]
    assert 'Chapter 1: Wolves' in titles and 'Chapter 2: Fire' in titles and 'Opening Credits' in titles, (titles[:4], why)


def test_hundred_with_a_name_is_named():
    assert not CA.RE_WORD_NUMBER.match('Chapter One Hundred One: Close Enough to Touch')
    assert CA.RE_WORD_NUMBER.match('Chapter One Hundred and Five')
