"""F1260: the cover (and the publisher) of ANOTHER reader's recording. The letterings are the ones read from the real covers."""
import json, os, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, cover_text as CT, ebook_meta as E, main_fields as MF
from test_f1180_cover_text import book
from test_f853_audiobook_cover import world, art, jpg

FIRST = {'charles', 'jamie', 'graham', 'richard', 'stephen', 'paul', 'nick', 'emmy', 'tim', 'matthew', 'derek', 'grover', 'simon'}
SENATE = [['ROBERTA.CARO', 98, 200, 90, 60], ['MASTEROFTHESENATE', 97, 150, 400, 80], ['READ BY STEPHENLANG', 98, 300, 930, 30]]


def says(n, *lines, a='Ann Example', t='The Tall House', **k): return CT.reader1260([[s, c, x, y, h] for s, c, x, y, h in lines], book(t, a, n=n, audio=True, **k), FIRST)


def test_another_reader():
    assert CT.reader1260(SENATE, book('Master of the Senate', 'Robert A. Caro', n=['Grover Gardner'], audio=True), FIRST) == 'STEPHENLANG'
    assert says(['Derek Jacobi'], ('NARRATED BY JAMIEBELL', 96, 200, 800, 30)) == 'JAMIEBELL'
    assert says(['Paul Boehmer'], ('READBY', 97, 400, 800, 25), ('CHARLLS', 93, 380, 830, 30), ('KIATIN', 92, 390, 866, 30)) == 'CHARLLS KIATIN'   # below it, on two rows, misread
    assert says(['Bernadette Dunne'], ('READ BY ELAINA ERIKA DAVIS', 95, 494, 897, 32)) == 'ELAINA ERIKA DAVIS'                                  # no first name the library knows
    assert says(['Paul Michael'], ('UNABRIDGED', 97, 100, 760, 20), ('READ BY RICHARD FERRONE', 97, 100, 800, 25)) == 'RICHARD FERRONE'


def test_ours_or_nobody_sure():
    assert says(['Nick Podehl'], ('PERFORMED BY NICK PO', 97, 200, 800, 30)) is None                      # the corner of the shop hides it
    assert says(['Tim Gerard Reynolds'], ('READ BY TIM GERARD REY', 97, 200, 800, 30)) is None
    assert says(['Simon Vance', 'Emmy Rossum'], ('READ BY SIMON VANCE', 97, 200, 800, 30)) is None        # one of several
    assert says(['Emmanuel Holt'], ('PERFORMED BY EMMY NOMINEE', 97, 200, 800, 30), ('ZACHARY', 97, 200, 840, 30)) is None
    assert says(['Full Cast'], ('READ BY STEPHEN LANG', 97, 200, 800, 30)) is None and says([], ('READ BY STEPHEN LANG', 97, 200, 800, 30)) is None
    assert says(['Joe Holt'], ('NARRATED BY A FULL CAST', 97, 200, 800, 30)) is None
    assert says(['Joe Holt'], ('Introduction', 97, 200, 760, 30), ('READ BY STEPHEN LANG', 97, 200, 800, 30)) is None  # a part of the book
    assert says(['Joe Holt'], ('READ BY STEPHEN LANG', 97, 200, 800, 30), a='Stephen Lang') is None        # the author, perhaps for his foreword
    assert says(['Joe Holt'], ('READ BY STEPHEN LANG', 70, 200, 800, 30)) is None                          # hardly legible
    assert says(['Joe Holt'], ('READ BY', 97, 200, 500, 30), ('STEPHEN LANG', 97, 200, 800, 30)) is None   # not below it
    assert says(['Joe Holt'], ('MUST BE READ BY STEPHEN LANG', 97, 200, 800, 30)) is None
    b = book('Master of the Senate', 'Robert A. Caro', n=['Grover Gardner']); assert CT.reader1260(SENATE, b, FIRST) is None   # an e-book has other rules


@pytest.fixture
def lettered(world, monkeypatch):
    """The world of F853, and what the reader reads on each picture."""
    W, said = world, {}; W['said'] = said
    monkeypatch.setattr(CT, '_S', {'d': None, 'works': {}, 'own': {}, 'new': 0, 'said': False, 'read': 0, 'gone': set(), 'seen': set()}); monkeypatch.setattr(CT, '_REFUSED', {'d': []})
    monkeypatch.setattr(CT, 'able', lambda *a: True); monkeypatch.setattr(CT, 'lettering', lambda d, im=None: {'x': said[CT.md5(d)]} if CT.md5(d) in said else None); monkeypatch.setattr(A, 'HC_CACHE', {})
    monkeypatch.setattr(E, 'ours1061', lambda b, hits: lambda x: True); monkeypatch.setattr(E, 'recording896', lambda b, x: True)
    W['add']('x1', 'Elsewhere', None, author='Stephen Fry, Stephen Gaskin', lib='ebooks')   # people of the library
    return W


TITLE = ['STALINGRAD', 98, 200, 300, 90]
THEIRS, PLAIN = [TITLE, ['READ BY STEPHEN LANG', 98, 300, 930, 30]], [TITLE]


def test_a_book_cover_gives_way_to_the_same_design(lettered):
    W = lettered; p = '/data/{}/Antony Beevor/01 - Stalingrad'
    old, new = jpg(art(510, 680)), jpg(art(340, 510)); W['said'].update({CT.md5(old): THEIRS, CT.md5(new): PLAIN})
    W['add']('m', 'Stalingrad', old, narratorName='Grover Gardner', path=p.format('audiobooks')); W['add']('e', 'Stalingrad', new, lib='ebooks', path=p.format('ebooks'))
    assert W['run']()['set'] == 1 and W['cov']['m'] == E.squared3020(new)  # F3020
    assert not W['run']().get('set') and not W['posts'] and not W['run']().get('set')                     # stable


def test_a_square_one_stays_until_there_is_another(lettered):
    W = lettered; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = THEIRS; W['add']('m', 'Stalingrad', old, narratorName='Grover Gardner')
    a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS           # the shop has the same reader's only
    b = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'][CT.md5(b)] = PLAIN                # a book cover is no gain
    assert W['run']() == {'not found': 1} and W['cov']['m'] == old
    assert W['run']() == {} and not W['asked'] and not W['posts']
    c = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 9)); W['said'][CT.md5(c)] = PLAIN; W['age']('m', 8)
    assert W['run']()['set'] == 1 and W['cov']['m'] == c and W['run']() == {} and not W['posts']


def test_another_readers_cover_is_never_taken(lettered):
    W = lettered; W['add']('m', 'Stalingrad', None, narratorName='Grover Gardner'); a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS
    assert 'set' not in W['run']() and W['cov'].get('m') != a  # F2278
    for _ in range(3): W['run'](); assert not W['posts'] and W['cov'].get('m') != a
    b = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 9)); W['said'][CT.md5(b)] = PLAIN; W['age']('m', 95); W['run']()
    assert W['cov']['m'] == b


def test_the_right_reader_is_offered_with_the_wrong_one(lettered):
    W = lettered; W['add']('m', 'Stalingrad', None, narratorName='Grover Gardner')
    a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS; b = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 9)); W['said'][CT.md5(b)] = PLAIN
    W['run'](); assert W['cov']['m'] == b


def test_publisher_of_the_number():
    from abs_series import spell_key790
    e = lambda who, sec=None: {'asin': 'B00EXAMPLE', 'publisher': {'name': 'Random House Audio'}, 'language': None, 'audio_seconds': sec, 'contributions': [{'contribution': 'Narrator', 'author': {'name': w}} for w in who]}
    get = lambda x, dur=None: MF.hc_audio_house1012([x], 'B00EXAMPLE', None, {spell_key790('Grover Gardner')}, dur, 'English')
    assert get(e([])) and get(e(['Grover Gardner', 'Joe Holt'])) and not get(e(['Stephen Lang']))


# ---- review
def put(W, key, **aud): A.SOURCE_STATE[key] = {'aud': aud}


@pytest.fixture
def states(lettered, monkeypatch):
    monkeypatch.setattr(A, 'SOURCE_STATE', {}); return lettered


def on_list(W): return json.load(open(W['tmp'] / 'ebook_cover_check.json'))


def rec(title, reader, minutes, author='Antony Beevor'):
    return {'title': title, 'authors': [{'name': author}], 'narrators': [{'name': reader}], 'publisher_name': 'Example', 'release_date': '2005-01-01', 'runtime_length_min': minutes, 'language': 'english'}


def add(W, cover, **k):
    W['add']('m', 'Stalingrad', cover, **k); it = W['items'][-1]; it['media']['duration'] = 36000; return it


def test_no_reader_known_then_found(states):
    """'The Eagle Has Landed': no reader, the shop's cover 'Performed by Michael Page' had been taken (since F3558 it is not any more); when the reader is known it is searched again, and stays until there is another square one."""
    W = states; a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS; it = add(W, a); W['run']()
    for _ in range(2): assert not W['run']().get('set') and not W['asked'] and not W['posts']               # nobody is contradicted
    it['media']['metadata']['narratorName'] = 'Grover Gardner'; it['updatedAt'] += 1
    W['run'](); assert W['asked'] and not W['posts'] and W['cov']['m'] == a and on_list(W)['AUD_m']['code'] == 'READER'
    W['run'](); assert not W['asked']                                                                       # not in every run
    b = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 9)); W['said'][CT.md5(b)] = PLAIN; W['age']('m', 8)
    W['run'](); assert W['cov']['m'] == b and not on_list(W)


def test_our_reader_was_wrong_and_is_put_right(states):
    """The cover was right: with the right reader in the book the entry goes and the picture is not replaced."""
    W = states; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = THEIRS; it = add(W, old, narratorName='Grover Gardner')
    W['run'](); why = on_list(W)['AUD_m']['why']; assert 'STEPHEN LANG' in why and 'Grover Gardner' in why and 'ours may be the wrong one' in why
    it['media']['metadata']['narratorName'] = 'Stephen Lang'; it['updatedAt'] += 1
    c = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 9)); W['said'][CT.md5(c)] = PLAIN; W['age']('m', 8)
    W['run'](); assert not W['posts'] and W['cov']['m'] == old and not on_list(W)
    W['run'](); assert not W['posts'] and not W['asked']


def test_the_recording_of_the_reader_on_the_cover_has_our_length(states):
    W = states; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = THEIRS; add(W, old, narratorName='Grover Gardner')
    c = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 9)); W['said'][CT.md5(c)] = PLAIN
    W['audible']['api.audible.com'] = [rec('Stalingrad', 'Stephen Lang', 601)]
    assert W['run']() == {'not found': 1} and W['cov']['m'] == old and on_list(W)                          # ours is probably wrong: the cover stays, the entry too
    W['run'](); assert not W['asked'] and not W['posts']


def test_audible_proves_our_reader(states):
    W = states; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = THEIRS; add(W, old, narratorName='Grover Gardner', asin='B000000001')
    put(W, 'AUD_m', asin='B000000001', narrators_raw=['Grover Gardner'], runtime_sec=36060)
    c = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 9)); W['said'][CT.md5(c)] = PLAIN; W['audible']['api.audible.com'] = [rec('Stalingrad', 'Stephen Lang', 601)]
    assert W['run']()['set'] == 1 and W['cov']['m'] == c
    p = lambda **k: E.reader_proven1260('AUD_m', {'asin': k.get('asin', 'B000000001')}, k.get('n', ['Grover Gardner']), k.get('dur', 36000))
    assert p() and not p(asin='B000000002') and not p(n=['Joe Holt']) and not p(dur=30000) and not p(asin=None)


def test_not_even_instead_of_a_default_picture(states, monkeypatch):
    W = states; real = E.cover_verdict853; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = PLAIN
    monkeypatch.setattr(E, 'cover_verdict853', lambda d, *a: 'default picture' if d == old else real(d, *a))
    add(W, old, narratorName='Grover Gardner'); a = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 7)); W['said'][CT.md5(a)] = THEIRS
    assert 'set' not in W['run']() and W['cov']['m'] == old  # F2278
    for _ in range(3): W['run'](); assert not W['posts']


def test_ebooks_are_not_judged_again(states):
    """The rule is only for audiobooks: a new number for them leaves the looks at 5,264 e-books valid."""
    W = states; CT.begin(A, E, [(l, i) for l, x in (('AUD', W['items']), ('EBK', W['ebooks'])) for i in x]); im = jpg(art(600, 900)); W['said'][CT.md5(im)] = PLAIN
    W['add']('e', 'Stalingrad', im, lib='ebooks'); CT.look([('EBK', W['ebooks'][-1])], {}); sig = CT.store()['i']['e'][0]
    assert sig.split('|')[2] == str(CT.RULES); W['add']('b', 'Stalingrad', im); CT.look([('AUD', W['items'][-1])], {}, audio=True); assert CT.store()['i']['b'][0].split('|')[2] == str(CT.RULES + CT.RULES_AUDIO)


@pytest.mark.parametrize('heard, own, given', [(True, False, True), (False, False, False), (True, True, True)])
def test_f2278_the_book_cover_when_our_reader_is_proven(lettered, monkeypatch, heard, own, given):
    W = lettered; old = jpg(art(1000, 1000)); W['said'][CT.md5(old)] = THEIRS; W['add']('m', 'Stalingrad', old, narratorName='Grover Gardner', asin='B1'); monkeypatch.setattr(E, 'heard2278', lambda k, n: heard)
    if own: A.COVER_STATE['m'] = 'B1@orig'  # F3551: also when Audible itself shows it for our recording
    b = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3)); W['said'][CT.md5(b)] = PLAIN; W['run'](); assert (W['cov']['m'] == E.squared3020(b)) is given and (W['cov']['m'] == old) is not given
