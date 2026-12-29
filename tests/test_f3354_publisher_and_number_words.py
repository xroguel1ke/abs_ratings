"""F3354: the record's publisher is asked for before it is written in the place of another edition's. F3355: the kind of an edition ('Dramatized Adaptation') is no number, from no source and in no library. No network."""
import os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A
import graphic_audio as G
from test_f1280_spoken_check import lab  # noqa: F401
from test_f957_spoken_narrators import lib  # noqa: F401


# ---- F3354
@pytest.mark.parametrize('names, stood, want', [
    ('Hodder & Stoughton', 'Hodderscape', 'Hodder & Stoughton'), ({'name': 'HarperAudio'}, 'Hodderscape', 'HarperAudio'),
    ('Becky Chambers', 'Hodderscape', ''), ('Becky A. Chambers', 'Hodderscape', ''), ('Editorial Planeta', 'Hodderscape', ''), ('', 'Hodderscape', ''), (None, 'Hodderscape', ''),  # its author, the Spanish house on an English reading, none
    ('Seven Seas Entertainment, Seven Seas Siren', 'Seven Seas Entertainment', None), ('Seven Seas Entertainment', 'Seven Seas Entertainment, Seven Seas Siren', None), ('Harper Audio', 'Harper', None)])                                                                                            # the same house: what stands there stays
def test_the_publisher_of_the_record(lab, monkeypatch, names, stood, want):  # 'The Long Way to a Small, Angry Planet'
    import recording_isbns as RI
    monkeypatch.setattr(RI, 'kept', lambda A_: {})
    k = lab.book('l', 'The Long Way to a Small, Angry Planet', 'Becky Chambers', ['Rachel Dulude'], asin='B00W8DCTJ2', publisher=stood, language='English'); A.SOURCE_STATE[k]['aud']['meta_raw'] = {'publisher': names}
    lab.book('o', 'Other', 'Some Writer', ['Some Reader']); lab.say('o', 'Other by Some Writer, read by Some Reader. Chapter one.', '', ['Some Reader'])
    A._JOURNAL_LAST[(k, 'asin_swap3346')] = {'ts': '2026-11-10T07:47', 'old': '0062969536', 'new': 'B00W8DCTJ2', 'run': 'r1'}; A._JOURNAL_LAST[(k, 'narr_run3346')] = {'run': 'r1', 'old': ['Patricia Rodriguez']}
    assert lab.run() == ({} if want is None else {('l', 'publisher'): want})


# ---- F3355
@pytest.mark.parametrize('said, number', [('Dramatized Adaptation', ''), ('Dramatised', ''), ('[Dramatized Adaptation]', ''), ('Full-Cast Edition', ''), ('Unabridged', ''), ('3.5 Dramatized Adaptation', '3.5'), ('1.6, Dramatized Adaptation', '1.6'),
                                         ('Book 2 [Dramatized Adaptation] Part 2', '2'), ('1-3, Dramatized Adaptation', '1-3'), ('3 - Part 1', '3 - Part 1'), ('5.5', '5.5'), ('1-3', '1-3'), ('IV', 'IV'), ('', ''), (None, None)])
def test_the_number_in_it(said, number): assert A.seq_words3355(said) == number


def _write(monkeypatch, new, old, src):
    sent = []; monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A, 'brake922', lambda k, t, ch, s: sent.append({f: n for f, (_, n) in ch.items()}) or True); rows = lambda v: [{'name': n, 'sequence': q} for n, q in v]
    A.abs_update('i', 'l_i', 'The Stone Wolves', {'series': rows(new)}, {'title': 'The Stone Wolves', 'language': 'English', 'series': rows(old)}, src); return [[(x['name'], x['sequence'] or None) for x in c['series']] for c in sent]


F = 'Galactic Football League'


@pytest.mark.parametrize('src', ['audible_meta', 'graphic_audio1970', 'series_task', 'hc_series', 'ebook_hc725'])
def test_no_step_writes_a_word_as_the_number(monkeypatch, src):
    assert _write(monkeypatch, [(F, 'Dramatized Adaptation')], [], src) == [[(F, None)]] and _write(monkeypatch, [(F, '3.5 Dramatized Adaptation')], [], src) == [[(F, '3.5')]]
    assert _write(monkeypatch, [(F, 'Dramatized Adaptation')], [(F, None)], src) == []            # nothing left to change: no write, no swing
    assert _write(monkeypatch, [(F, '5.5')], [(F, None)], src) == [[(F, '5.5')]]
    assert _write(monkeypatch, [(F, 'Dramatized Adaptation')], [(F, '5.5')], src) == []           # the number that stands there stays
    assert _write(monkeypatch, [('Other', None), (F, 'Dramatized Adaptation')], [(F, '5.5')], src) == [[('Other', None), (F, '5.5')]]


@pytest.mark.parametrize('src', ['manual', 'applied:book-1', 'applied:manual-1', 'applied:review-1', 'series_page', 'undo:r1', 'restore'])
def test_your_own_and_an_undo_stay(monkeypatch, src): assert _write(monkeypatch, [(F, 'Dramatized Adaptation')], [], src) == [[(F, 'Dramatized Adaptation')]]


def test_the_graphic_audio_step_takes_only_a_number():
    h = lambda q: {'aud': [{'series': [{'title': F, 'sequence': q}]}]}
    assert G.numbered(h('Dramatized Adaptation')) == [] and G.numbered(h('3.4 Dramatized Adaptation')) == [(F, '3.4')] and G.numbered(h(None)) == []


# ---- F3357
@pytest.mark.parametrize('title, sub, want', [('Arabian Nights: Volume 2: An Audible Original Drama', 'An Audible Original Drama', 'Arabian Nights: Volume 2'), ('Arabian Nights: Volume 2: The Lamp', 'An Audible Original Drama', 'The Lamp'),
                                              ('Arabian Nights 2: Ghosts in the Machine', 'Ghosts in the Machine', 'Ghosts in the Machine')])
def test_a_subtitle_is_no_title(title, sub, want):
    import abs_series as S
    b = {'title': title, 'series': [('Arabian Nights', '2')], 'authors': ['Marty Ross'], 'folder': '02 - Arabian Nights {Full Cast}', 'path': 'Marty Ross/Arabian Nights - An Audible Original Drama Series/02 - Arabian Nights {Full Cast}', 'album': title}
    assert G.drama_of(A, S, b, {'title': title.replace(': ' + sub, ''), 'subtitle': sub, 'series': [{'title': 'Arabian Nights', 'sequence': '2'}]})[0] == want
