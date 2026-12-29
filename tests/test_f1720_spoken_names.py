"""F1720 - F1724 (2026-12-25): more from the recordings. F1720 a confirmed spelling, F1721 where a heard name ends, F1722 the author reads his book with guests, F1723 a corrected transcript. The transcripts are the real ones, shortened."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A
import spoken_check as SC
import spoken_narrators as SN
from test_f957_spoken_narrators import lib, AU  # noqa: F401 (the fixture)
from test_f1280_spoken_check import lab  # noqa: F401 (the fixture)

FLOWN = ('The Eagle Has Flown by Jack Higgins Read by George Hagen Colonel Kurt Steiner gunned down during his assassination attempt of Winston Churchill has survived. '
         "This book has 16 chapters and it's read by George Hagan. Preface. At one o'clock on the morning")
HEARD = ['George Hagen Colonel Kurt', 'George Hagan']
KAFKA = 'Die Verwandlung von Franz Kafka Gelesen von Martin Schliederer www.theateraufcd.de Als Gregor Samsa eines Morgens aus unruhigen Träumen erwachte'
VACATION = ('Simon and Schuster Audio presents Assassination Vacation by Sarah Vowell read by the author with guests Brad Bird Eric Bogosian Dave Eggers Daniel Handler Greg Geraldo Catherine Keener Stephen King Tony Kushner, '
            "Conan O'Brien, David Rakoff, and John Stewart. One night last summer, all the killers in my head assembled on a stage",
            "Assassination Vacation was written and read by Sarah Vowell with Conan O'Brien as Robert Todd Lincoln, Eric Bogosian as John Wilkes Booth, Stephen King as Abraham Lincoln, Dave Eggers as Mike Ryan, John Stewart as President "
            "James A. Garfield and David Rakoff as Leon Sholgosh. It was adapted for audio by Sarah Vowell. Also from Simon & Schuster Audio, Sarah Vowels, the partly cloudy patriot, read by the author with guests Conan O'Brien, Seth Green, and Norman Lear.")
FOUR = ['Jon Stewart', "Conan O'Brien", 'Stephen King', 'Dave Eggers']


def flown(lib, **e): k = lib.add('f', 'The Eagle Has Flown', ['Jack Higgins'], series=['Liam Devlin #4']); lib.say('f', FLOWN, '', HEARD, model='small', **e); return k


# ------------------------------------------------------------------------------------------------ F1720
def test_a_confirmed_name_needs_no_catalogue(lib):
    k = flown(lib, confirmed=['George Hagan']); v = lib.add('v', 'Die Verwandlung', ['Franz Kafka'], language='German'); lib.say('v', KAFKA, '', ['Martin Schliederer'], language='de', confirmed=['Martin Schliederer'])
    assert lib.run() == {k: ['George Hagan'], v: ['Martin Schliederer']} and lib.asked == [] and SN.SET[k]['n'] == ['George Hagan'] and k in A.FILLED_NARR and lib.run() == {}


def test_the_confirmed_spelling_is_written_not_the_heard_one(lib):
    k = lib.add('v', 'Die Verwandlung', ['Franz Kafka'], language='German'); lib.say('v', KAFKA, '', [], language='de', confirmed=['Martin Schlieder', 7, 'x', '<b>']); assert lib.run() == {k: ['Martin Schlieder']}


@pytest.mark.parametrize('intro, credits, names', [
    ('', "Coming soon Stephen King's The Shining, read by Campbell Scott.", ['Campbell Scott']),               # an advertisement
    ('Carrie, by Stephen King, with an introduction read by Campbell Scott. It was', '', ['Campbell Scott']),  # a piece of it
    ('The Shining, by Stephen King, read by Campbell Scott. It was', '', ['Campbell Scott']),                  # another book of the library
    ('Carrie, by Stephen King. Campbell Scott went home.', '', ['Campbell Scott']),                            # no credit
    ('Carrie, by Stephen King, read by Sissy Spacek. It was', '', ['Campbell Scott']),                         # somebody else
    ('Carrie, by Stephen King, read by Campbell Scott and Sissy Spacek. It was', '', ['Campbell Scott']),      # the second reader is not confirmed
    ('Carrie, by Stephen King, read by Campbell Scott and a full cast. It was', '', ['Campbell Scott']),
    ('Carrie, by Stephen King, read by Campbell Scott. It was', '', 'Campbell Scott')])                        # no list
def test_confirmed_but_not_for_this_book(lib, intro, credits, names):
    lib.add('s', 'The Shining', ['Stephen King'], ['Somebody Else']); lib.add('c', 'Carrie', ['Stephen King']); lib.say('c', intro, credits, ['Campbell Scott'], confirmed=names); assert lib.run() == {}


@pytest.mark.parametrize('text', ['read by Campbell Scott Smith. It was', 'read by Campbell Scott Kate Hill. It was', 'the letters read by Campbell Scott. It was', 'the opening chapter read by Campbell Scott. It was', 'dedication read by Campbell Scott. It was'])
def test_a_confirmed_name_that_goes_on_or_reads_a_piece(lib, text): lib.add('c', 'Carrie', ['Stephen King']); lib.say('c', 'Carrie, by Stephen King, ' + text, '', [], confirmed=['Campbell Scott']); assert lib.run() == {}


def test_a_known_narrator_was_heard_and_nobody_knows_the_confirmed_one(lib):
    A.SOURCE_STATE[lib.add('o', 'Other', ['X Y'], ['John Lee'])] = {'aud': {'narrators_raw': ['John Lee']}}; lib.add('c', 'Carrie', ['Stephen King']); lib.say('c', 'Carrie, by Stephen King, read by John Lee. It was', '', ['John Lee'], confirmed=['Joan Lee']); assert lib.run() == {}


def test_a_confirmed_name_refutes_nobody(lab):
    lab.book('q', 'The Quiet Harbour', 'Ann Moon', ['George Guidall'], asin='B00000AAAA', file_mins=660); lab.book('o', 'Other', 'X Y', ['Simon Vance']); lab.book('o2', 'Third', 'X Y', ['Simon Vance'])
    lab.say('q', 'The Quiet Harbour. Chapter one.', 'The end of Red Sea by Ann Moon, read by Simon Vance.', ['Simon Vance'], confirmed=['Simon Vance']); assert lab.run() == {}


def test_a_confirmed_name_behind_a_title_nobody_understands(lib):
    k = lib.add('c', 'Carrie', ['Stephen King']); lib.say('c', 'Kerry Ann by Steve and King, read by Campbell Scot. It was', '', [], confirmed=['Campbell Scott']); assert lib.run() == {k: ['Campbell Scott']}


def test_a_narrator_that_is_there_or_a_lock_stays(lib):
    lib.add('a', 'Die Verwandlung', ['Franz Kafka'], ['Sven Görtz']); lib.add('b', 'Die Verwandlung', ['Franz Kafka'], tags=['lock_narrators'])
    for i in 'ab': lib.say(i, KAFKA, '', ['Martin Schliederer'], confirmed=['Martin Schliederer'])
    assert lib.run() == {}


# ------------------------------------------------------------------------------------------------ F1721
@pytest.mark.parametrize('heard, text, names', [
    (HEARD, FLOWN, ['George Hagen', 'George Hagan']),
    (['Kate Redding Preface Writing'], 'read by Kate Redding Preface Writing the final volume', ['Kate Redding']),
    (['Travis Baldry Prologue Information'], 'by Travis Baldry Prologue Information requested', ['Travis Baldry']),
    (['George Hagen Steiner Was', 'George Hagan'], 'read by George Hagen Steiner Was gunned down. Read by George Hagan.', ['George Hagan', 'George Hagen']),
    (['Eric Michael Summerer'], 'read by Eric Michael Summerer.', ['Eric Michael Summerer']),
    (['Eric Michael Summerer', 'Eric Michael'], 'read by Eric Michael Summerer. Eric Michael.', ['Eric Michael Summerer', 'Eric Michael']),  # both end with a full stop
    (['Bryce This'], 'read by Bryce This happened to him.', ['Bryce This']),
    (['Mary Ann Side'], 'read by Mary Ann Side. It was', ['Mary Ann Side']), (['Kate Redding Prologue'], 'read by Kate Redding Prologue. It was', ['Kate Redding'])])
def test_a_heard_name_ends_where_the_next_sentence_begins(heard, text, names):
    assert sorted(SN.hearings(A, {'heard': heard}, [text])[0]) == sorted(names)


def test_two_hearings_are_one_person_and_the_spelling_needs_a_proof(lib):
    k = flown(lib); lib.answer = {'George Hagan': [(['George Hagan'], ['Jack Higgins'])]}
    assert lib.run() == {k: ['George Hagan']} and [n for _, n in lib.asked] == ['George Hagen', 'George Hagan']  # nobody is called Hagen: the other hearing is asked about, too


def test_audible_knows_both_spellings(lib):
    flown(lib); lib.answer = {n: [([n], ['Somebody'])] for n in ('George Hagen', 'George Hagan')}; assert lib.run() == {} and len(lib.asked) == 2 and lib.run() == {} and len(lib.asked) == 2


def test_audible_knows_the_first_spelling_only(lib):
    k = flown(lib); lib.answer = {'George Hagen': [(['George Hagen'], ['Somebody'])]}; assert lib.run() == {k: ['George Hagen']} and len(lib.asked) == 2


def test_two_hearings_without_a_proof_or_with_two(lib):
    flown(lib); assert lib.run() == {}; SN.ASKED.clear(); lib.add('o', 'Other', ['X Y'], ['George Hagen']); lib.add('p', 'Another', ['X Y'], ['George Hagan'])
    A.SOURCE_STATE.update({f'{AU}_o': {'aud': {'narrators_raw': ['George Hagen']}}, f'{AU}_p': {'aud': {'narrators_raw': ['George Hagan']}}}); assert lib.run() == {}


def test_a_credit_the_chain_did_not_mark(lib):
    lib.add('t', 'Watership Down', ['Richard Adams'], ['David Thorpe']); A.SOURCE_STATE[f'{AU}_t'] = {'aud': {'narrators_raw': ['David Thorpe']}}; k = lib.add('w', 'The Willows and Beyond', ['William Horwood'])
    end = "that's the end of The Willows and Beyond by William Horwood{}"; lib.say('w', '', end.format('.'), model='small'); assert lib.run() == {}
    lib.say('w', '', end.format(', read by David Thorpe Then Toad went'), model='small'); assert lib.run() == {} and lib.asked == []  # where the name ends is not known
    lib.say('w', '', end.format(', read by David Thorpe.'), model='small'); assert lib.run() == {k: ['David Thorpe']} and lib.asked == []  # F1723: judged in the very next run


@pytest.mark.parametrize('text, name', [
    ('Simon Vance. It was', 'Simon Vance'), ('Jan de Vries. Kapitel', 'Jan de Vries'), ('Christian von Berg. Es', 'Christian von Berg'), ('J.K. Simmons. The', 'J.K. Simmons'), ('J. K. Simmons. The', 'J. K. Simmons'), ('Dr. Stephen Hill, for', 'Dr. Stephen Hill'),
    ('Élise Hill. It', 'Élise Hill'), ('Simon Vance Mr. Jones went', 'Simon Vance'), ('Simon Vance In the beginning', 'Simon Vance'), ('Hans Peter Hallwachs Als Gregor', 'Hans Peter Hallwachs'), ('Mary Ann Side. It', 'Mary Ann Side'), ('Vance. The', None), ('Simon Vance Marley thesis', None), ('Simon Vance Marley was', None)])
def test_the_end_of_an_unmarked_name(text, name): assert SN.unmarked(A, ['Carrie, read by ' + text]) == ([name] if name else [])


# ------------------------------------------------------------------------------------------------ F1722
def vacation(lab, shown=FOUR, texts=VACATION, asin='B002V8N0VK', **k):
    r = lab.book('v', 'Assassination Vacation', 'Sarah Vowell', list(shown), asin=asin, mins=439, file_mins=442, **k); lab.say('v', *texts, ['Sarah Vowell'], model='small'); return r


def test_the_author_comes_in_front_of_her_guests(lab):
    k = vacation(lab); assert lab.run() == {('v', 'narrators'): ['Sarah Vowell', *FOUR]} and lab.verdict('v') == 'main' and lab.asked == [] and lab.reviews() == []
    assert SN.SET[k]['g'] == 'Sarah Vowell' and k not in A.FILLED_NARR and lab.md('v')['asin'] == 'B002V8N0VK' and lab.run() == {} and lab.run() == {}
    m = {'title': 'Assassination Vacation', 'narrators': ['Sarah Vowell', *FOUR]}; SN.mark(A, k, m, 442 * 60.0); assert type(m['narrators']) is list  # Audible's edition stays proven
    g = lambda ns, s='audible_meta': SN.guard(A, k, {'narrators': ns, 'publisher': 'P'}, m, 'Assassination Vacation', s)
    assert g(FOUR) == g([*FOUR, 'Sarah Vowell']) == g([]) == {'publisher': 'P'} and 'narrators' in g(['Sarah Vowell', *FOUR])


def test_the_author_is_there_already(lab):
    vacation(lab, ['Sarah Vowell', *FOUR]); assert lab.run() == {} and lab.verdict('v') == 'same'


def test_the_author_stands_behind_her_guests(lab):
    vacation(lab, [*FOUR, 'Sarah Vowell']); assert lab.run() == {('v', 'narrators'): ['Sarah Vowell', *FOUR]} and lab.run() == {}


@pytest.mark.parametrize('shown', [['George Guidall'], ['George Guidall', 'Simon Vance', 'Dave Eggers'], ['Full Cast']])
def test_those_shown_are_not_her_guests(lab, shown): vacation(lab, shown); assert lab.run() == {} and lab.verdict('v') == 'unsure'


def test_a_full_cast_is_no_guest(lab):
    vacation(lab, texts=('Assassination Vacation by Sarah Vowell, read by the author and a full cast. One night Conan O\'Brien, Stephen King, Dave Eggers', '')); assert lab.run() == {}


def test_only_the_advertised_book_has_guests(lab):
    vacation(lab, texts=('Assassination Vacation by Sarah Vowell. One night', VACATION[1].partition('Also')[1] + VACATION[1].partition('Also')[2] + " Conan O'Brien, Stephen King, Dave Eggers")); assert lab.run() == {}


def test_a_book_without_a_narrator_gets_the_author(lib):
    k = lib.add('v', 'Assassination Vacation', ['Sarah Vowell']); lib.say('v', *VACATION, ['Sarah Vowell']); assert lib.run() == {k: ['Sarah Vowell']} and SN.SET[k]['g'] == 'Sarah Vowell'
    A.SOURCE_STATE[k] = {'aud': {'narrators_raw': FOUR}}; m = {'title': 'Assassination Vacation', 'narrators': ['Sarah Vowell']}; assert SN.guard(A, k, {'narrators': FOUR}, m, m['title'], 'audible_meta') == {}


BY = 'Dove Audio presents Mostly Harmless by Douglas Adams, read by the author. Anything that happens happens.'


@pytest.mark.parametrize('text, heard, new', [(BY, [], {}), ('New Millennium Audio Presents Mostly Harmless, written and read by Douglas Adams. Chapter 1', ['Douglas Adams'], {('m', 'publisher'): 'New Millennium Audio'})])  # F3350: the empty publisher is the only change
def test_read_by_the_author_alone_never_replaces_a_narrator(lab, text, heard, new):
    lab.book('m', 'Mostly Harmless', 'Douglas Adams', ['Martin Freeman'], asin='B00000AAAA', mins=400, file_mins=349); lab.say('m', text, '', heard)
    assert lab.run() == new and lab.run() == {} and lab.md('m')['narrators'] == ['Martin Freeman'] and lab.verdict('m') == 'unsure' and lab.reviews() == [] and lab.md('m')['asin'] == 'B00000AAAA'


@pytest.mark.parametrize('title, author, intro, heard, got', [
    ("Dirk Gently's Holistic Detective Agency", 'Douglas Adams', "New Millennium Audio Presents Dirk Gently's Holistic Detective Agency, written and read by Douglas Adams Chapter 1 This time there would be no witnesses.", ['Douglas Adams'], True),
    ('A History of the World in 47 Borders', 'Jonn Elledge', 'The history of the world in 47 Borders, the stories behind the lines on our maps. Written and read by John Ellige. Introduction An even briefer history.', ['John Ellige'], True),
    ('Paranormal Payback', 'Jim Butcher', 'Paranormal Payback, with an introduction written and read by Jim Butcher. Dedicated to', ['Jim Butcher'], False),
    ('Paranormal Payback', 'Jim Butcher', 'Paranormal Payback, a new introduction written and read by Jim Butcher. Dedicated to', ['Jim Butcher'], False),
    ('Paranormal Payback', 'Jim Butcher', 'Paranormal Payback, written and read by Christine Vam. Dedicated to', ['Christine Vam'], False),
    ('Paranormal Payback', 'Jim Butcher', 'Paranormal Payback, and Storm Front, written and read by Jim Butcher. Dedicated to', ['Jim Butcher'], False)])
def test_written_and_read_by(lib, title, author, intro, heard, got):
    k = lib.add('b', title, [author]); lib.say('b', intro, '', heard); assert lib.run() == ({k: [author]} if got else {}) and lib.asked == []


def test_read_by_the_author_but_the_file_is_as_long_as_the_edition(lab):
    lab.book('m', 'Mostly Harmless', 'Douglas Adams', ['Martin Freeman'], asin='B00000AAAA', mins=349, file_mins=349); lab.say('m', BY, ''); assert lab.run() == {} and lab.verdict('m') == 'unsure'


# ------------------------------------------------------------------------------------------------ F1723
END = 'That is the end of The Willows and Beyond by William Horwood, read by {}.'


def willows(lib, name):
    for i, n in enumerate(('David Thorpe', 'David Ford')): A.SOURCE_STATE[lib.add(f't{i}', f'Book {i}', ['Richard Adams'], [n])] = {'aud': {'narrators_raw': [n]}}
    k = lib.add('w', 'The Willows and Beyond', ['William Horwood']); lib.say('w', '', END.format(name), [name], model='small'); return k


def test_a_corrected_transcript_corrects_the_narrator_written_from_it(lib):
    k = willows(lib, 'David Ford'); assert lib.run() == {k: ['David Ford']} and lib.run() == {}
    lib.say('w', '', END.format('David Thorpe'), ['David Thorpe'], model='small'); assert lib.run() == {k: ['David Thorpe']} and SN.SET[k]['n'] == ['David Thorpe'] and lib.run() == {}


def test_a_transcript_that_proves_nothing_better_leaves_it(lib):
    k = willows(lib, 'David Ford'); lib.run(); lib.say('w', '', END.format('Quentin Unknown'), ['Quentin Unknown'], model='small'); assert lib.run() == {} and SN.SET[k]['n'] == ['David Ford'] and SN.SET[k]['p'] == SN.said_print(lib.file['w'])
    n = len(lib.asked); assert lib.run() == {} and len(lib.asked) == n


def test_your_narrator_is_not_corrected(lib):
    willows(lib, 'David Ford'); lib.run(); m = lib.its['w']['media']['metadata']; m['narrators'], m['narratorName'] = ['You Yourself'], 'You Yourself'
    lib.say('w', '', END.format('David Thorpe'), ['David Thorpe'], model='small'); assert lib.run() == {}


def test_a_narrator_proven_otherwise_is_not_corrected(lib):
    k = willows(lib, 'David Ford'); lib.run(); lib.its['w']['media']['metadata']['asin'] = 'B00000AAAA'; A.SOURCE_STATE[k] = {'aud': {'asin': 'B00000AAAA', 'narrators_raw': ['David Ford']}}
    lib.say('w', '', END.format('David Thorpe'), ['David Thorpe'], model='small'); assert lib.run() == {} and SN.SET[k]['p'] == SN.said_print(lib.file['w'])


def test_an_entry_from_before_takes_the_present_transcript(lib):
    k = willows(lib, 'David Ford'); lib.run(); SN.SET[k].pop('p'); lib.say('w', '', END.format('David Thorpe'), ['David Thorpe'], model='small'); assert lib.run() == {} and SN.SET[k]['p']


def test_a_corrected_transcript_of_a_book_with_a_narrator(lab):
    k = lab.book('q', 'The Quiet Harbour', 'Ann Moon', ['George Guidall'], asin='B00000AAAA', file_mins=660); lab.book('o', 'Other', 'X Y', ['Simon Vance']); lab.book('o2', 'Third', 'X Y', ['Simon Vance'])
    lab.say('q', 'The Quiet Harbour, by Ann Moon. Chapter one.'); assert lab.run() == {} and lab.verdict('q') == 'none'
    lab.say('q', 'The Quiet Harbour, by Ann Moon, read by Simon Vance. Chapter one.', '', ['Simon Vance']); assert lab.run()[('q', 'narrators')] == ['Simon Vance'] and k in SN.SET


def test_known_like_means_the_confirmed_list_is_not_complete(lib):
    lib.add('p', 'Merle', ['Kai Meyer'], language='German'); t = 'Merle von Kai Meyer. Gelesen von Nina Petri. Kapitel eins'
    lib.say('p', t, '', ['Nina Petri', 'Katharina Talbach'], language='de', confirmed=['Nina Petri'], known_like={'Katharina Talbach': ['Katharina Thalbach']}); assert lib.run() == {}
    k = lib.add('q', 'Sieben', ['Kai Meyer'], language='German'); lib.say('q', t.replace('Merle', 'Sieben'), '', ['Nina Petri'], language='de', confirmed=['Nina Petri'], known_like={}); assert lib.run() == {k: ['Nina Petri']}
