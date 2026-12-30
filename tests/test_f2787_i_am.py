"""F2787: the reader introduces himself ('this is Gene Engene, reading from Jack London's ...') and the recogniser misheard his name. The Call of the Wild: the real transcript of 2026-12-26, shortened; the rest is invented."""
import pytest
import abs_ratings as A
import spoken_check as SC
import spoken_narrators as SN
from test_f957_spoken_narrators import lib  # noqa: F401
from test_f1280_spoken_check import lab  # noqa: F401

WILD = "For books in motion, this is Gene Agony, reading from Jack London's classic tale of the Northland, The Call of the Wild. Chapter 1. Into the Primitive. Buck did not read the newspapers."


def shop(monkeypatch, *prods, code=200):
    asked = []; old = A.requests.get
    def get(url, params=None, **k):
        if 'title' not in (params or {}): return old(url, params=params, **k)
        asked.append(params); return type('R', (), {'status_code': code, 'json': lambda s: {'products': list(prods)}})()
    monkeypatch.setattr(A.requests, 'get', get); return asked


def prod(n='Gene Engene', house='Books in Motion', mins=200, title='The Call of the Wild', author='Jack London', asin='B002V8H8R2'):
    return {'asin': asin, 'title': title, 'authors': [{'name': author}], 'narrators': [{'name': x} for x in n.split(' + ')], 'publisher_name': house, 'runtime_length_min': mins}


def wild(lab, intro=WILD, **k):
    r = lab.book('w', 'The Call of the Wild', 'Jack London', ['Pablo Schreiber'], **{'asin': 'B07DPTMHG6', 'mins': 202, 'file_mins': 200.9, 'publisher': 'Audible Studios', **k}); lab.say('w', intro); return r


def test_the_house_and_the_length_prove_the_misheard_name(lab, monkeypatch):
    asked = shop(monkeypatch, prod()); k = wild(lab); assert lab.run() == {('w', 'narrators'): ['Gene Engene'], ('w', 'asin'): ''} and len(asked) == 1 and asked[0]['narrator'] == 'Gene'
    assert SN.SET[k]['x'] == ['B07DPTMHG6'] and lab.run() == {} and lab.run() == {} and len(asked) == 1 and lab.reviews() == []


@pytest.mark.parametrize('ps', [(), (prod(house='Hill Audio'),), (prod(mins=260),), (prod(n='Eugene Engene'),), (prod(n='Gene Engene + Bea Row'),), (prod(title='White Fang'),), (prod(author='Bo Else'),), (prod(), prod(n='Gene Other', asin='B0OTHER'))])
def test_an_unproven_name_goes_to_the_review_list(lab, monkeypatch, ps):
    asked = shop(monkeypatch, *ps); wild(lab); assert lab.run() == {} and [r[:2] for r in lab.reviews()] == [('narrators', 'Gene Agony')] and lab.run() == {} and len(asked) == (1 if len(ps) == 2 else 2) and len(lab.reviews()) == 1  # F3389: the British shop, too, unless two editions fit already


def test_no_answer_is_asked_again(lab, monkeypatch):
    shop(monkeypatch, code=503); wild(lab); assert lab.run() == {} and lab.verdict('w') is None and not lab.reviews(); shop(monkeypatch, prod()); assert lab.run()[('w', 'narrators')] == ['Gene Engene']


def test_the_shown_reader_introduces_himself(lab, monkeypatch):
    asked = shop(monkeypatch, prod()); wild(lab, WILD.replace('Gene Agony', 'Pablo Shriber')); assert lab.run() == {} and lab.verdict('w') == 'same' and not asked


@pytest.mark.parametrize('text', ["I'm Gene Agony. Reading was all I did. The Call of the Wild was my book.", 'This is Gene Agony, reading from White Fang by Jack London.', 'This is Gene Agony, reading an excerpt from The Call of the Wild by Jack London.', 'This is Gene Agony, reading The Call of the Wild.',
                                  'Also available: this is Gene Agony, reading The Call of the Wild by Jack London.', 'This is Gene Agony, reading the introduction to The Call of the Wild by Jack London.', 'Buck slept. ' * 60 + WILD])
def test_what_is_no_credit(lab, monkeypatch, text):
    asked = shop(monkeypatch, prod()); wild(lab, text); assert lab.run() == {} and not asked and not lab.reviews()


@pytest.mark.parametrize('text', ["I'm Gene Agony, reading The Call of the Wild by Jack London.", 'My name is Gene Agony and I\'ll be reading The Call of the Wild, by Jack London. Chapter 1.', 'Hier ist Gene Agony, ich lese The Call of the Wild von Jack London.'])
def test_other_words_for_it(lab, text):
    assert SN.i_am2787(A, {'intro': text, 'credits': ''}, 'The Call of the Wild', ['Jack London'], []) == ('Gene Agony', 'intro')


@pytest.mark.parametrize('t', ["This is Buck Thornton, reading a review of The Call of the Wild by Jack London.", "This is Anna Bell, reading along with you The Call of the Wild by Jack London.", "This is Anna Bell, reading with Bea Row The Call of the Wild by Jack London.",
                               "This is Anna Bell, reading for the publisher the credits of The Call of the Wild by Jack London.", "I'm Anna Bell, reading the biography of Jack London, author of The Call of the Wild."])
def test_he_reads_something_else_or_not_alone(t): assert SN.i_am2787(A, {'intro': t, 'credits': ''}, 'The Call of the Wild', ['Jack London'], []) is None


# ------------------------------------------------------------------------------------------------ F2788: the author is misheard, opening and closing name one reader
OPEN = 'Avid presents The Three-Body Problem by Sir Xin Liu, narrated by Bruno Rubecek. Part 1 Silent Spring Chapter 1 The Madness Years, China, 1967. The Red Union had been attacking.'
CLOSE = "And sunset for humanity. The End You've been listening to The Three Body Problem by Sir Xin Liu, narrated by Bruno Rubiczek. Thank you."


def body(lab, intro=OPEN, end=CLOSE, heard=('Bruno Rubecek', 'Bruno Rubiczek'), **k):
    r = lab.book('b', 'The Three-Body Problem', 'Cixin Liu', ['Daniel York Loh'], **{'asin': 'B0BVW67D5L', 'mins': 886, 'file_mins': 877.8, 'publisher': 'Head of Zeus', 'series': ["Remembrance of Earth's Past"], **k})
    lab.say('b', intro, end, list(heard), model='small'); return r


def test_a_misheard_author_does_not_hide_the_reader(lab, monkeypatch):
    shop(monkeypatch); body(lab); assert lab.run() == {} and lab.run() == {} and lab.verdict('b') == 'review' and [r[:2] for r in lab.reviews()] == [('narrators', 'Bruno Rubecek, Bruno Rubiczek')] and lab.run() == {} and len(lab.reviews()) == 1


def test_a_known_reader_beside_an_edition_nearly_as_long_as_the_file(lab, monkeypatch):  # F3385: eight minutes apart, heard at the start and at the end: his own words count (until 337 a question for the list)
    shop(monkeypatch); lab.answer['Bruno Roubicek'] = [(['Bruno Roubicek'], ['Cixin Liu'])]; body(lab, OPEN.replace('Rubecek', 'Roubicek'), heard=('Bruno Roubicek', 'Bruno Rubiczek')); got = lab.run(); assert got[('b', 'narrators')] == ['Bruno Roubicek'] and got[('b', 'asin')] == ''


def test_a_known_reader_beside_an_edition_as_long_as_the_file(lab, monkeypatch):  # Audible has another reader for this very length: a question, never 'not certain'
    shop(monkeypatch); lab.answer['Bruno Roubicek'] = [(['Bruno Roubicek'], ['Cixin Liu'])]; body(lab, OPEN.replace('Rubecek', 'Roubicek'), heard=('Bruno Roubicek', 'Bruno Rubiczek'), file_mins=885); assert lab.run() == {} and lab.run() == {} and lab.verdict('b') == 'review' and lab.reviews()[0][1] == 'Bruno Roubicek'


@pytest.mark.parametrize('k', [{'end': 'And sunset for humanity. The End.'}, {'end': CLOSE.replace('Bruno Rubiczek', 'Anna Bell'), 'heard': ('Bruno Rubecek', 'Anna Bell')}, {'intro': OPEN.replace('Sir Xin Liu', 'Walter Hobbs')},
                               {'end': CLOSE.replace("You've been listening to", 'If you liked this, we recommend')}, {'end': CLOSE.replace('Three Body Problem', 'Dark Forest')}, {'intro': OPEN.replace('Rubecek.', 'Rubecek and Anna Bell.')}])
def test_one_proof_less_says_nothing(lab, monkeypatch, k): shop(monkeypatch); body(lab, **k); assert lab.run() == {} and not lab.reviews()


@pytest.mark.parametrize('heard, author, ok', [('Sir Xin Liu', 'Cixin Liu', True), ('Liu Cixing', 'Cixin Liu', True), ('Liu Sixin', 'Liu Cixin', True), ('Lio Tsixin', 'Cixin Liu', True), ('Sarah Morgan', 'Sarah J. Maas', False), ('Sara Mass', 'Sarah J. Maas', True), ('John Nguyen', 'John Gwynne', False),
                                               ('Christopher Rockio', 'Christopher Ruocchio', True), ('Walter Hobbs', 'Cixin Liu', False), ('', 'Cixin Liu', False), ('Sarah Maas', '', False)])
def test_the_surname_has_to_fit_as_well(heard, author, ok): assert SN.near2788(A, heard, author) is ok


def test_the_shown_reader_misheard_twice(lab, monkeypatch):
    shop(monkeypatch); body(lab, OPEN.replace('Bruno Rubecek', 'Daniel York Low'), CLOSE.replace('Bruno Rubiczek', 'Daniel York Lo'), ('Daniel York Low', 'Daniel York Lo')); assert lab.run() == {} and lab.verdict('b') == 'same'
