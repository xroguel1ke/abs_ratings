"""F3356: the year the recording itself names beside an audio house ('was produced in 1994 by Books on Tape Incorporated'), also when Audible's kept answer is another reader's edition. No network."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import audio_year as AY
import spoken_check as SC

ARR = 'This recording of the full-length reading of {} was published by arrangement with {} and was produced in {} by {}, which holds the copyright there, too. This book is read by '
RAT = 'King Rat by James Clavill Copyright 1962 by James Clavill ' + ARR.format('King Rat', 'Leppard Publishing Company Limited,', 1999, 'Books on Tape Incorporated') + 'David Case.'
EARTH = 'Battlefield Earth, Part 1 by L. Ron Hubbard, Copyright, 1982 by L. Ron Hubbard. ' + ARR.format('Battlefield Earth, Part 1,', 'L. Ron Hubbard Library', 1994, 'Books on Tape Incorporated') + 'Michael Rossato.'
AUGUST = 'This unabridged recording was published by Arrangement with Russell M. Volkening, Incorporated, and was produced in 2008 by Blackstone Audio, Incorporated, which holds the copyright.'
WEYRS = 'So Jackson and Ruth turned back to Cove Hold. of side 20. Copyright, 1995. The Publishing Mills, Inc.'
OTHER = {'asin': 'B011SVAZ5Y', 'release': '2015-07-17', 'runtime_sec': 57300, 'narrators_raw': ['Simon Vance']}   # another reader's edition


@pytest.fixture
def year(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path))

    def f(credits, book='1962', rec=None, asin='', heard=57667, intro='', path='/a/b'):
        AY._HEARD2317.clear(); (tmp_path / 'spoken_narrators.json').write_text(json.dumps({'x': {'path': path, 'duration': heard, 'intro': intro, 'credits': credits}}))
        return AY.proof(A, {'id': 'x', 'path': '/a/b', 'media': {'duration': 57667, 'metadata': {'title': 'T', 'asin': asin, 'narrators': ['David Case']}}}, rec, book)[:2]
    return f


@pytest.mark.parametrize('text, book, want', [(RAT, '1962', '1999'), (EARTH, '1982', '1994'), (AUGUST, '1962', '2008'), (WEYRS, '1991', '1995')])
@pytest.mark.parametrize('rec', [None, OTHER])
def test_the_four_books(year, text, book, want, rec):
    assert year(text, book, rec) == (want, 'spoken') and year('', book, rec, intro=text) == (want, 'spoken')


def test_audibles_own_record_goes_first(year):  # F3358: when it is less than two years younger
    assert year(RAT.replace('1999', '2014'), rec={**OTHER, 'narrators_raw': ['David Case']}, asin='B011SVAZ5Y') == ('2015', 'audible')


@pytest.mark.parametrize('text', ['Copyright 1962 by James Clavill.', 'Text Copyright 1999, Recorded Books.', 'Copyright renewed 1990 by James Clavell.', 'Preface copyright 1988 by Barbara W. Tuckman.', 'This play was produced in 1994 by the National Theatre.',
                                  'The film was produced in 1965 by Columbia Pictures.', 'It was produced in 1999 by Bookstone Tapes Incorporated.', 'Books on Tape was founded in 1975.', RAT + ' ' + AUGUST])  # the last: two years
def test_what_is_no_year_of_the_recording(year, text): assert year(text) == year(text, rec=OTHER) == ('', '')


def test_beside_another_edition_only_with_a_house(year):
    t = 'Production Copyright 2003, Harper Collins Publishers Limited.'; assert year(t) == ('2003', 'spoken') and year(t, rec=OTHER) == ('', '')


def test_not_before_the_book_and_not_of_another_recording(year):
    assert year(EARTH, '1995') == ('', '') and year(EARTH, '1982', heard=50000) == ('', '')


def test_an_exchanged_file(year):  # Audible's kept answer fits no more, the transcript is the old file's: another folder, 5 minutes of 16 hours
    assert year(RAT, rec=OTHER, heard=57668) == ('1999', 'spoken') and year(RAT, rec=OTHER, path='/a/c') == year(RAT, rec=OTHER, heard=57367) == ('', '')


def test_the_words():
    assert SC.made3356('Produced in 1999, by the Publishing Mills') == {'1999'} and SC.made3356('recorded in 2001 by Recorded Books, LLC') == {'2001'} and SC.made3356('produced in 1999-2001 by Books on Tape') == set() and SC.made3356(None) == set()
