"""F3560: an e-book keeps its number when the audiobook of this name counts other books. F3561: a part of the folder's volume keeps its number."""
import os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, ebook_meta as E
E.A = A

ELRIC = ['Elric of Melniboné', 'The Sailor on the Seas of Fate', 'The Weird of the White Wolf', 'The Vanishing Tower', 'The Bane of the Black Sword', 'Stormbringer']


def item(i, t, q, lib, **k):
    return {'id': i, 'size': 1, 'mtimeMs': 2, 'path': f'/data/{lib}/Michael Moorcock/Elric Saga/{t}', 'media': {'duration': k.get('d'), 'metadata': {'title': t, 'authorName': 'Michael Moorcock', 'language': 'English', 'seriesName': 'The Elric Saga' + (f' #{q}' if q else '')}}}


@pytest.fixture
def shelf(monkeypatch):
    S = {'rows': [item(f'e{n}', t, n, 'ebooks') for n, t in enumerate(ELRIC, 1)], 'text': {'v': 'right', 'nw': 72031, 's': [1, 2]}, 'audio': item('a', 'Stormbringer', 2, 'audiobooks', d=100208.7)}
    monkeypatch.setattr(E, 'items', lambda l: S['rows'] if l == 'EB' else [S['audio']]); monkeypatch.setattr(E, 'lib_series_names732', lambda l: frozenset()); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['EB']); monkeypatch.setattr(A, 'LIBRARY_IDS', ['AU'])
    old = A.rw_json; monkeypatch.setattr(A, 'rw_json', lambda p, *a, **k: {'books': {'EB_e6': S['text']}} if str(p).endswith('ebook_content.json') else old(p, *a, **k))
    S['ask'] = lambda: (E.ebook_updates(E.twin_md886(('EB', S['rows'][5])), E.twin_md886(('AU', S['audio'])), 'AU_a', {}, 'EB', S['audio'], S['rows'][5], S['audio'])[0].get('series') or [{'sequence': '6'}])[0]['sequence']
    return S


def test_the_recording_holds_several_of_the_novels(shelf): assert shelf['ask']() == '6'


def test_f3566_a_changed_file_is_judged_by_the_text_read_before(shelf): shelf['text']['s'] = [9, 9]; assert shelf['ask']() == '6'


@pytest.mark.parametrize('case', ['the same length', 'a gap', 'two books on one number', 'text not judged', 'several in the file', 'a part of the book', 'no length'])
def test_one_proof_alone_is_not_enough(shelf, case):
    S = shelf
    if case == 'the same length': S['audio']['media']['duration'] = 7.7 * 3600
    if case == 'a gap': S['rows'][3]['media']['metadata']['seriesName'] = 'The Elric Saga'
    if case == 'two books on one number': S['rows'][3]['media']['metadata']['seriesName'] = 'The Elric Saga #3'
    if case == 'text not judged': S['text']['v'] = 'unclear'
    if case == 'several in the file': S['text']['many'] = 1
    if case == 'a part of the book': S['text']['part'] = 'only a part of this book'
    if case == 'no length': S['audio']['media']['duration'] = None
    assert S['ask']() == '2'


def test_the_series_step_sees_the_same(shelf):
    it, tw = shelf['rows'][5], shelf['audio']; f = lambda ab: E.own_numbers3560('EB', it, [('The Elric Saga', '6')], ab, tw)
    assert f([('The Elric Saga', '2'), ('Other', '4')]) == [('The Elric Saga', '6'), ('Other', '4')] and f([('The Elric Saga', '6')]) == [('The Elric Saga', '6')]
    assert E.own_numbers3560('EB', it, [('The Elric Saga', '')], [('The Elric Saga', '2')], tw) == [('The Elric Saga', '2')]  # nothing of its own to keep


@pytest.mark.parametrize('title, q, stays', [('Shōgun, Part One', '1.1', True), ('Shōgun, Part Two', '1.2', True), ('Shogun, Teil 2', '1.2', True), ('Shōgun, Part Two', '1.1', False), ('Shōgun', '1.5', False), ('Shōgun, Part One', '3', False), ('Shōgun, Part I', '1.1', True), ('Shōgun, Pt. 1', '1.1', True), ('Shōgun Part II', '1.2', True), ('Shōgun, Part Six', '1.6', True), ('Shōgun, Teil Sechs', '1.6', True), ('Shōgun, Part III', '1.1', False), ('Shōgun, Part 12', '1.1', False)])
def test_f3561_a_part_of_the_folders_volume(title, q, stays):
    """'01 - Shōgun': #1.1 became #1 and came back from the audiobook in every run."""
    it = {'id': 'x', 'libraryId': 'EB', 'path': '/data/media/books/ebooks/James Clavell/The Asian Saga/01 - ' + title, 'media': {'metadata': {}}}
    up, _ = E.polish736(title, '1975', [('The Asian Saga', q)], it, ('James Clavell', title)); assert ('series' not in up) is stays and (stays or up['series'] == [('The Asian Saga', '1')])
