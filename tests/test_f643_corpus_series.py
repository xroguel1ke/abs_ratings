"""F643 (corpus test 2026-12-11, 20,000 real Audible books replayed as new imports): series edition notes, publisher lines as series,
bare main-genre roots, no placeholder genre from the series, plausibility rules (shared with the hourly import check)."""
import os
import sys

import abs_ratings as A
import abs_series as S

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, 'tools'))
import plaus_rules as PL  # noqa: E402


# 1 - Audible.de's marketplace edition note is no part of a series name
def test_series_edition_note_stripped():
    for raw, want in (('Gabriel Allon (German Edition)', 'Gabriel Allon'), ('Quantum[German Edition]', 'Quantum'),
                      ('True Crime International [ German Edition ]', 'True Crime International'), ('Hearts On Ice ( German Edition )', 'Hearts On Ice'),
                      ('Blueberry Lodge [German edition]', 'Blueberry Lodge'), ('Gereon Rath (Danish Edition)', 'Gereon Rath'),
                      ('They Both Die at the End(German Edition)', 'They Both Die at the End')):
        assert S.strip_series_format(raw) == want, raw
    for keep in ('Perry Rhodan Silber Edition. Der 1. Zyklus. Die Dritte Macht', 'Die große Miss-Marple-Edition', 'Amelia Bedelia Special Edition Holiday',
                 'The Witcher (Full-Cast Editions)', 'Baby Sleep Sound Edition'):
        assert S.strip_series_format(keep) == keep, keep
    assert S.strip_series_format('The Sword of Shannara (Unabridged)') == 'The Sword of Shannara'  # unchanged older rule


def _prod(series=None, ladders=(), publisher='Pub'):
    return {'asin': 'B000000001', 'title': 'T', 'authors': [{'name': 'Jane Doe'}], 'publisher_name': publisher,
            'series': series or [], 'category_ladders': [{'ladder': [{'name': n} for n in lad]} for lad in ladders]}


def test_audible_result_strips_series_edition():
    r = A.audible_result(_prod([{'title': 'Slow Horses (German Edition)', 'sequence': '2', 'asin': 'X'}]), 'B000000001', 'www.audible.de')
    assert r['meta_raw']['series'][0]['name'] == 'Slow Horses'


# 2 - unnumbered publisher lines are no series
def test_publisher_line():
    pl = A.publisher_line643
    assert pl('The Great Courses: Professional', None, 'The Great Courses', ['Steven Novella', 'The Great Courses'])
    assert pl('Greek Innovative Language Learning', '', 'Innovative Language Learning, LLC', ['Innovative Language Learning'])
    assert pl('The Audible Dickens Collection', None, 'Audible Studios', ['Charles Dickens'])
    assert pl('Compact Lernkrimis - Englisch', None, 'Compact Verlag GmbH', ['Barry Hamilton'])
    assert pl('A Random House Audiobook Original', None, 'Random House Audio', ['X Y'])
    assert pl("BBC Children's Classics", None, 'BBC Digital Audio', ['Lewis Carroll'])  # imprint word (F640 list)
    assert pl('Captivating History [German]', None, 'Captivating History', ['Captivating History'])  # the author IS the publisher
    # never: a number, a person author carrying the publisher word, a series that does not start with the publisher
    assert not pl('Jan Tenner Classics', '10', 'Europa', ['Horst Hoffmann'])
    assert not pl('The Great Courses: Professional', '3', 'The Great Courses', [])
    assert not pl('Davidsons Audiobooks: College & Graduate Test Prep', None, 'Davidson Publishing', ['Samuel Davidson'])
    assert not pl('Star Wars Adventures: Audible Originals', None, 'Audible Originals', ['Cavan Scott'])
    assert not pl('Big Ideas Simply Explained', None, 'DK', ['DK'])  # publisher too short / not in the name
    assert not pl('The Cosmere', None, 'Dragonsteel Entertainment', ['Brandon Sanderson'])
    assert not pl('Gabriel Allon', None, 'HarperCollins', ['Daniel Silva'])
    assert not pl('Riyria Revelations', None, 'Riyria Enterprises,LLC', ['Michael J. Sullivan'])  # no: 'riyria enterprises' is the whole core
    assert not pl('', None, 'Pub', [])
    src = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read()
    assert "publisher_line643(s_name, s_seq, (md_raw.get('publisher') or {}).get('name') or meta.get('publisher'), authors)" in src


# 3 - a bare root that is a main genre stays when no other ladder names one
def test_bare_main_root_kept_when_nothing_else():
    r = A.audible_result(_prod(ladders=[['Literature & Fiction', 'Genre Fiction', 'Coming of Age'], ['Literature & Fiction', "Women's Fiction"], ['Romance']]),
                         'B000000001', 'www.audible.com')
    assert ['Romance'] in r['meta_raw']['ladders']
    assert 'Romance' in S.rebuild_genres(['Audiobook'], r['meta_raw']['ladders'], 6, set())
    # F646: next to another FICTION ladder the bare main-genre root stays too (it was skipped: 'Satire' / 'Sports' only on romances)
    r = A.audible_result(_prod(ladders=[['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Romance']]), 'B000000001', 'www.audible.com')
    assert ['Romance'] in r['meta_raw']['ladders']
    # ... but not next to non-fiction ladders only
    r = A.audible_result(_prod(ladders=[['Business & Careers', 'Marketing & Sales', 'Marketing'], ['Romance']]), 'B000000001', 'www.audible.com')
    assert ['Romance'] not in r['meta_raw']['ladders']
    # a bare root that is no main genre stays out
    r = A.audible_result(_prod(ladders=[['Literature & Fiction', "Women's Fiction"], ['Literature & Fiction']]), 'B000000001', 'www.audible.com')
    assert all(len(l_) >= 2 for l_ in r['meta_raw']['ladders'])


# 4 - the series fill never adds a placeholder genre
def test_series_fill_no_placeholder():
    recs = []
    for i, g in enumerate((['Literary Fiction'], ['Audiobook'], ['Audiobook'], ['Audiobook'])):
        recs.append({'lib': 'L', 'id': f'i{i}', 'title': f'B{i}', 'series': [{'name': 'Some Collection', 'sequence': None}], 'genres': list(g),
                     'tags': set(), 'year': '1860'})
    seen = []
    ctx = {'abs_update': lambda *a, **k: seen.append(a) or True, 'dry_run': True, 'genre_max': 6, 'genre_ladders': {}}
    S.series_genre_fill(ctx, recs)
    assert recs[0]['genres'] == ['Literary Fiction']
    assert 'audiobook' in S.PLACEHOLDER_GENRES643


# 5 - plausibility rules (shared with tests/private/import_check/imp3.py)
def _rules(**kw):
    base = dict(title='T', subtitle=None, authors=['A B'], series=[], genres=['Fantasy'], year='2020')
    base.update(kw)
    return {r for r, _, _ in PL.check(base.pop('title'), base.pop('subtitle'), base.pop('authors'), base.pop('series'), base.pop('genres'), base.pop('year'), **base)}


def test_plaus_series_publisher_line():
    odd = 'plaus: series name looks like a publisher line'
    assert odd in _rules(series=[('Slow Horses (German Edition)', '2')])
    assert odd in _rules(series=[('Marvel Classics Comics', '23')])
    assert odd in _rules(series=[("BBC Children's Classics", None)])
    assert odd in _rules(series=[('Some Omnibus', None)])
    for ok in (('Jan Tenner Classics', '10'), ("Mr. Lemoncello's Library", '4'), ('Christian Biographies for Young Readers', None),
               ('A Jack Ryan Novel (chronological order)', '2'), ('Pern Novels [publication order]', '3'), ('Perry Rhodan Silber Edition. Der 1. Zyklus', '3'),
               ('Die große Miss-Marple-Edition', '1'), ('The Superheroine Collection Series', '1')):
        assert odd not in _rules(series=[ok]), ok


def test_plaus_rare_genre_known_names():
    from collections import Counter
    lib = Counter({'Fantasy': 500})
    rare = 'plaus: genre almost no other book has'
    assert rare in _rules(genres=['Geology'], lib_genres=lib)
    assert rare not in _rules(genres=['Geology'], lib_genres=lib, known_genres={'Geology'})
    assert rare in _rules(genres=['Radfahren'], lib_genres=lib, known_genres={'Geology'})
    assert rare not in _rules(genres=['Geology'])  # no library counts: rule off (imp3 signature unchanged)


# 6 - consequences of the cleaner series names
def test_placeholder_goes_when_series_fills():
    recs = [{'lib': 'L', 'id': 'c', 'title': 'Capri 2.5', 'series': [{'name': 'S', 'sequence': '2.5'}], 'genres': ['Audiobook'], 'tags': set(), 'year': '2025'}]
    for i in range(3):
        recs.append({'lib': 'L', 'id': f'o{i}', 'title': f'O{i}', 'series': [{'name': 'S', 'sequence': str(i + 1)}], 'genres': ['Romance', 'Contemporary Romance'],
                     'tags': set(), 'year': '2025'})
    S.series_genre_fill({'abs_update': lambda *a, **k: True, 'dry_run': True, 'genre_max': 6, 'genre_ladders': {}}, recs)
    assert 'Audiobook' not in recs[0]['genres'] and 'Romance' in recs[0]['genres']


def test_new_book_subtitle_drops_own_series_bracket():
    aud = [{'name': 'Acquisition.com $100M Series', 'part': None}]
    assert A.new_book_subtitle('Wie man Geld verdient (Acquisition.com $100M Series)', [], aud, 'German') == 'Wie man Geld verdient'
    assert A.new_book_subtitle('Wie man Geld verdient (Ein Ratgeber)', [], aud, 'German') == 'Wie man Geld verdient (Ein Ratgeber)'


def test_own_prefix_title_keeps_pack_word():
    ser = [{'name': 'Mauika-Tales Trilogie', 'sequence': '1-3'}]
    assert A.own_prefix_title574('Mauika-Tales Trilogie: Sammelband', ser) is None
    assert A.own_prefix_title574('Arcane Kingdom Online: Die Auserwählten', [{'name': 'Arcane Kingdom Online', 'sequence': '1'}]) == 'Die Auserwählten'


def test_bare_root_not_added_to_books_with_real_genres():
    # se1 replay: a bare 'Comedy & Humor' root replaced the topic genres of non-fiction books ('Civics & Citizenship' -> 'Humorous')
    r = A.audible_result(_prod(ladders=[['Politics & Social Sciences', 'Politics & Government', 'Civics & Citizenship'], ['Comedy & Humor']]),
                         'B000000001', 'www.audible.com')
    assert all(len(l_) >= 2 for l_ in r['meta_raw']['ladders'])


def test_new_book_subtitle_label_with_raw_edition_name():
    # se2 replay: ABS's own match holds 'World Conflict: The Great Conflicts [German Edition]', Audible's series is now without the note
    sub = 'Weltenbrand: Die großen Konflikte, Book 2 [World Conflict: The Great Conflicts, Book 2]'
    fs = [{'name': 'World Conflict: The Great Conflicts [German Edition]', 'sequence': '2'}]
    assert A.new_book_subtitle(sub, fs, [{'name': 'World Conflict: The Great Conflicts', 'part': '2'}], 'German', 'Zweiter Weltkrieg') == ''


# 7 - nothing left: the best dropped Audible genre stays (coordinator decision 2026-12-11)
def test_keep_dropped_genre_when_nothing_left():
    lads = [['Literature & Fiction', 'Genre Fiction', 'Coming of Age'], ['Literature & Fiction', "Women's Fiction"]]
    assert S.rebuild_genres(['Audiobook'], lads, 6, set()) == ["Women's Fiction"]
    assert S.rebuild_genres(["Women's Fiction"], lads, 6, set()) == ["Women's Fiction"]  # idempotent
    assert S.rebuild_genres(['Audiobook'], [['Literature & Fiction', 'Genre Fiction', 'Family Life']], 6, set()) == ['Family Life']  # block list: last resort
    assert S.rebuild_genres(['Audiobook'], [['Literature & Fiction', 'Genre Fiction', 'Urban']], 6, set()) == ['Audiobook']  # F423 context: no Urban Fantasy
    # a genre removed on purpose never comes back (F87: Classics on a modern book)
    assert S.rebuild_genres(['Audiobook'], [['Literature & Fiction', 'Classics']], 6, {'classics'}) == ['Literary Fiction']  # F650: the root's genre, never Classics
    # books with a real genre are unchanged
    assert S.rebuild_genres(['Audiobook'], [['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Literature & Fiction', "Women's Fiction"]], 6, set()) \
        == S._rebuild_genres_core(['Audiobook'], [['Science Fiction & Fantasy', 'Fantasy', 'Epic'], ['Literature & Fiction', "Women's Fiction"]], 6, set())
