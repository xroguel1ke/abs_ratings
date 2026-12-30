"""F1251 ('How to Train Your Dragon': an English recording with 'Kapitel 1' ... 'Kapitel 20'): numbers get the word of the book's language; no time moves."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(__file__))
import abs_ratings as A
import chapter_check as CC, ebook_meta as E
import test_behaviour_r74 as R
from test_f1250_proven_editions import run, KEY  # noqa: F401 (the fixture: a real book step)

W = A.other_words1251
L = lambda ts: [{'id': i, 'start': i * 100.0, 'end': (i + 1) * 100.0, 'title': t} for i, t in enumerate(ts)]
AUD = {'asin': 'B0TEST0001', 'narrators_raw': ['Ann Reader'], 'runtime_sec': 300, 'meta_raw': {'language': 'english'}}


def item(ts, lang='English', nar=('Ann Reader',), **k): return {'id': 'w', 'path': '/b/w', 'media': {'duration': 100.0 * len(ts), 'chapters': L(ts), 'metadata': {'title': 'A Book', 'asin': 'B0TEST0001', 'language': lang, 'narrators': list(nar), 'authors': [{'name': 'B. Writer'}], **k}}}


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    for n in ('CH_BOOK1251', 'NARR_LANG801'): monkeypatch.setattr(A, n, {})
    monkeypatch.setattr(A, 'CH_WRITTEN1251', set()); monkeypatch.setattr(A, 'FILLED_NARR', set()); monkeypatch.setattr(A.SN, 'read', lambda a: {}); monkeypatch.setattr(A, 'journal_last', lambda *a: None)


def test_words():
    assert W(['Kapitel 1', 'KAPITEL 02', '3. Kapitel', 'Kapitel 4 - Teil 2', 'Teil 5'], 'English') == ['Chapter 1', 'Chapter 02', 'Chapter 3', 'Chapter 4 - Part 2', 'Part 5']
    assert W(['Chapter 1', 'Part 2', 'Chapter 3: Part 1'], 'German') == ['Kapitel 1', 'Teil 2', 'Kapitel 3 - Teil 1']
    for ts, l in ((['Prologue', 'Chapter 1', 'Opening Credits', '12', 'Track 3'], 'English'), (['Vorspann', 'Kapitel 1', 'Teil 2'], 'German')): assert W(ts, l) == ts
    assert W(['The Wolf', 'Kapitel 2', 'Track 3'], 'English') == ['The Wolf', 'Chapter 2', 'Track 3']  # names stay


def test_a_name_with_text_in_the_other_language_is_a_doubt():
    for ts in (['Kapitel 1', 'Kapitel 2: Der Wald', 'Kapitel 3'], ['Kapitel 1', 'Wie der alte Mann und das Kind in den Wald gehen und nicht mehr aus ihm kommen']): assert W(ts, 'English') == ts
    assert W(['Chapter 1', 'Chapter 2: The Wood'], 'German') == ['Chapter 1', 'Chapter 2: The Wood']


def lang(it, aud=AUD): A.chapter_book1251('L_w', it, aud); return A.CH_BOOK1251['L_w'][0]


def test_the_language_has_to_be_proven(monkeypatch):
    it = item(['Kapitel 1'] * 3); assert lang(it) == 'English' and lang(it, None) is None and lang(item(['x'], lang=None)) is None and lang(item(['x'], lang='French')) is None
    assert lang(it, {**AUD, 'meta_raw': {'language': 'german'}}) is None and lang(it, {**AUD, 'narrators_raw': ['Bob Other']}) is None and lang(it, {**AUD, 'related_edition': True}) is None and lang(it, {**AUD, 'asin': 'B0OTHER001'}) is None
    monkeypatch.setattr(A, 'FILLED_NARR', {'L_w'}); assert lang(it) == 'English' and lang(it, {**AUD, 'runtime_sec': 900}) is None  # the narrator was copied from Audible
    monkeypatch.setattr(A, 'NARR_LANG801', {A.name_key('Ann Reader'): {'English': 2}}); assert lang(it, None) is None; monkeypatch.setattr(A, 'FILLED_NARR', set()); assert lang(it, None) == 'English'  # a copied name says nothing about the file
    monkeypatch.setattr(A, 'NARR_LANG801', {A.name_key('Ann Reader'): {'English': 5, 'German': 1}}); assert lang(it, None) is None
    monkeypatch.setattr(A.SN, 'read', lambda a: {'w': {'path': '/b/w', 'language': 'en', 'duration': 300}}); assert lang(it, None) == 'English'
    monkeypatch.setattr(A.SN, 'read', lambda a: {'w': {'path': '/b/w', 'language': 'de', 'duration': 300}}); assert lang(it) is None  # heard: German


def test_written_once_with_the_same_times(monkeypatch):
    out = []; monkeypatch.setattr(A, 'journal_change', lambda *a, **k: out.append(a)); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, 'DRY_RUN', True)
    it = item([f'Kapitel {i}' for i in (1, 2, 3)]); lang(it); old = it['media']['chapters']; new = A.clean_chapters1251('w', 'L_w', 'A Book', old)
    assert [c['title'] for c in new] == ['Chapter 1', 'Chapter 2', 'Chapter 3'] and [(c['start'], c['end']) for c in new] == [(c['start'], c['end']) for c in old] and len(out) == 1 and out[0][-1] == A.CH_NAMES1251 or out[0][6] == A.CH_NAMES1251
    assert A.clean_chapters1251('w', 'L_w', 'A Book', new) is new and len(out) == 1
    assert A.abs_set_chapters('w', 'L_w', 'A Book', old, new, 'audible_chapters') is None and len(out) == 1  # the same list from elsewhere: nothing to write
    assert A.abs_set_chapters('w', 'L_w', 'A Book', old, new, 'manual') and out[-1][5][0]['title'] == 'Kapitel 1'  # yours stays


def test_the_chapter_check_does_it(monkeypatch, tmp_path):
    got = {}; real = CC.main
    def main():
        monkeypatch.setattr(A, 'clean_chapters1251', lambda iid, key, t, c: got.setdefault(key, A.chapter_names1251(key, c))); monkeypatch.setattr(A, 'chapter_lang1251', lambda *a, **k: 'English'); return real()
    monkeypatch.setattr(CC, 'main', main); ts = [f'Kapitel {i + 1}' for i in range(5)]
    b = R._book('w', L(ts), asin='B0TEST'); n = R._book('n', L(ts), asin=None); k = R._book('k', L(ts), asin='B0TEST', tags=['lock_chapters']); R._run(monkeypatch, [b, n, k], decide=(None, "Audible's chapters do not line up"))
    assert {i: c[0]['title'] for i, c in got.items()} == {'L_w': 'Chapter 1', 'L_n': 'Chapter 1'}


def test_the_book_step_does_it_too(run, monkeypatch):  # noqa: F811
    out = []; real = A.abs_set_chapters; monkeypatch.setattr(A, 'abs_set_chapters', lambda iid, key, t, new, old, src: (out.append((src, [c['title'] for c in new])), real(iid, key, t, new, old, src))[1])
    monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A.SN, 'read', lambda a: {})
    run.item['media']['chapters'] = [{'start': i * 3912.0, 'end': (i + 1) * 3912.0, 'title': f'Kapitel {i + 1}'} for i in range(5)]
    run(dry=True); assert out == []  # nothing proves the language: no ASIN
    run.put(); run(dry=True); assert out == [(A.CH_NAMES1251, [f'Chapter {i + 1}' for i in range(5)])]
    run.item['media']['tags'] = ['lock_chapters']; run(dry=True); assert len(out) == 1


def test_cleaned_names_do_not_hide_whose_list_it_is(monkeypatch):
    """The scan leaves the list from the e-book's text / of the chapter check alone (its source in the journal); a list you set stays yours for text_chapters.hand_set."""
    import text_chapters as TC
    out = []; monkeypatch.setattr(A, 'journal_change', lambda *a, **k: out.append((a, k))); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, 'DRY_RUN', True)
    it = item([f'Kapitel {i}' for i in range(1, 6)]); lang(it); old = it['media']['chapters']
    def clean(last): out.clear(); A.CH_WRITTEN1251.clear(); monkeypatch.setattr(A, 'journal_last', lambda *a: last); new = A.clean_chapters1251('w', 'L_w', 'A Book', old); e = {'source': out[0][0][6], 'old': old, 'new': new, **out[0][1]['extra']}; monkeypatch.setattr(A, 'journal_last', lambda *a: e); return new, e
    for src in ('text_chapters', 'chapter_check'):
        new, e = clean({'source': src, 'new': old}); assert A.chapter_source1251('L_w') == src and A.text_list1150('L_w', new) == (src == 'text_chapters') and not TC.hand_set(it, new, e)
    for last in (None, {'source': 'text_chapters', 'new': L(['x'] * 5)}):  # no list of ours before
        new, e = clean(last); assert A.chapter_source1251('L_w') == '' and not A.text_list1150('L_w', new) and TC.hand_set(it, new, e)
    it['media']['audioFiles'] = [{'index': 1, 'duration': 500.0, 'chapters': old}]; assert not TC.hand_set(it, new, e)  # the file's own marks


def test_an_undone_list_stays_undone_under_the_new_names(monkeypatch):
    it = item([f'Kapitel {i}' for i in (1, 2, 3)]); lang(it); raw = it['media']['chapters']; other = [dict(c, start=c['start'] + 9) for c in raw[1:]]
    monkeypatch.setattr(A, '_UNDONE_VAL', {('L_w', 'chapters_v'): {A._undo_sig('chapters', raw)}}); monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None); monkeypatch.setattr(A, 'DRY_RUN', True)
    assert A.abs_set_chapters('w', 'L_w', 'A Book', raw, other, 'audible_chapters') is None and A.abs_set_chapters('w', 'L_w', 'A Book', other, raw, 'audible_chapters')


def test_the_chapter_check_knows_the_narrators_languages(monkeypatch):
    seen = []; monkeypatch.setattr(A, 'chapter_lang1251', lambda *a, **k: seen.append({k_: dict(v) for k_, v in A.NARR_LANG801.items()}))
    b = R._book('w', L(['Kapitel 1'] * 3), asin='B0TEST'); b['media']['metadata'].update(narratorName='Ann Reader', language='English'); R._run(monkeypatch, [b], decide=(None, 'x'))
    assert seen and seen[0] == {A.name_key('Ann Reader'): {'English': 1}}


# ------------------------------------------------------------------------------------------------ F3405: every book in a full run, the proof from the recording or its edition
def names(it, aud=AUD, now=None, **k):
    NOW[:] = [now or json.loads(json.dumps(it))]; A.CH_WRITTEN1251.clear(); return A.names3405('L_w', it, aud, **k), [c['title'] for c in it['media']['chapters']]


@pytest.fixture
def dry(monkeypatch): out = []; monkeypatch.setattr(A, 'journal_change', lambda *a, **k: out.append(a)); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'MATCH_CHAPTERS', True); monkeypatch.setattr(E, 'full', lambda iid: NOW[0] if isinstance(NOW[0], dict) else 1 / 0); return out


NOW = [None]  # what ABS holds when the list is written


def test_what_was_changed_since_the_listing_stays(dry):
    """The series task listed the book long ago, and the whole list is written, times included."""
    K = [f'Kapitel {i}' for i in (1, 2, 3)]
    def now(f): it = item(K); f(it['media']); return it
    for f in (lambda m: m['chapters'][1].update(start=130.0), lambda m: m['chapters'][2].update(end=290.0), lambda m: m['chapters'][0].update(title='Kapitel Eins'), lambda m: m['chapters'].pop(), lambda m: m.update(duration=290.0), lambda m: m.update(tags=['lock_chapters'])): assert names(item(K), now=now(f)) == (False, K)
    old, new = (dict(item(K), media={**item(K)['media'], 'size': 5, 'audioFiles': [{'metadata': {'mtimeMs': t}}]}) for t in (1000, 9000)); assert names(old, now=new) == (False, K)  # another file
    assert names(item(K), now='gone') == (False, K) and not dry and names(item(K))[0] is True and len(dry) == 1


def test_the_old_stock(dry, monkeypatch):
    K, C, F = ([f'{w} {i}' for i in (1, 2, 3)] for w in ('Kapitel', 'Chapter', 'Chapitre')); it = item(K); t = [(c['start'], c['end']) for c in it['media']['chapters']]
    assert names(it) == (True, C) and [(c['start'], c['end']) for c in it['media']['chapters']] == t and names(it) == (False, C) and len(dry) == 1  # the second run: nothing
    assert names(item(F)) == (True, C) and names(item(C, lang='German'), {**AUD, 'meta_raw': {'language': 'german'}}) == (True, K) and names(item(C)) == (False, C) and names(item(K, lang='German')) == (False, K) and names(item(F, lang='French')) == (False, F)


def test_the_field_in_abs_and_the_other_books_of_a_reader_prove_nothing(dry, monkeypatch):
    K = [f'Kapitel {i}' for i in (1, 2, 3)]; monkeypatch.setattr(A, 'NARR_LANG801', {A.name_key('Ann Reader'): {'English': 9}})
    assert names(item(K), None) == (None, K) and names(item(K), {**AUD, 'meta_raw': {'language': 'german'}}) == (None, K) and names(item(K), {**AUD, 'asin': 'B0OTHER001'}) == (None, K) and not dry
    monkeypatch.setattr(A.SN, 'read', lambda a: {'w': {'path': '/b/w', 'language': 'de', 'duration': 300}}); assert names(item(K)) == (None, K) == names(item(K), None, proven=True) and not dry  # a German reading with a wrong 'English'
    monkeypatch.setattr(A.SN, 'read', lambda a: {'w': {'path': '/b/w', 'language': 'en', 'duration': 300}}); assert names(item(K), None)[0] is True


def test_yours_and_locked_lists_stay(dry, monkeypatch):
    K = [f'Kapitel {i}' for i in (1, 2, 3)]; it = item(K); it['media']['tags'] = ['lock_chapters']; assert names(it) == (False, K)
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {'L_w': {'chapters': 1}}); assert names(item(K)) == (False, K); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'undone_before', lambda *a: True); assert names(item(K)) == (False, K) and not dry


@pytest.mark.parametrize('hit, ok', [({'kind': 'other', 'aud': [{'language': 'english'}]}, True), ({'kind': 'ga', 'aud': [], 'pages': [{}]}, True), ({'kind': 'other', 'aud': [{'language': 'german'}]}, None), ({'kind': 'other', 'aud': []}, None), ({'kind': 'none'}, None), ({}, None)])
def test_a_drama_by_its_production(dry, hit, ok):
    import graphic_audio as GA; it = item([f'Kapitel {i}' for i in (1, 2, 3)], nar=('Full Cast',)); NOW[:] = [json.loads(json.dumps(it))]; A.CH_WRITTEN1251.clear(); assert GA.names3405(A, 'L_w', it, {'hit': hit}) is ok
