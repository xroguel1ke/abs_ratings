"""F3389: five recordings the chain listened to on 2026-12-30: the crew behind the reader's name, as long as the other edition to the minute, a badly heard name proven by the edition, a drama in a library of readings, the number of the printed book."""
import json, os, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_f1280_spoken_check import lab, lib, quiet, T  # noqa: F401 (fixtures)
import real_audible_3389 as RA
import abs_ratings as A, source_state as SST, spoken_check as SC, spoken_narrators as SN

E_ = lambda intro, credits='', heard=(): {'intro': intro, 'credits': credits, 'heard': list(heard)}


@pytest.mark.parametrize('behind, names', [(', Executive Producers Kristin Lang and Mike Charsuk, Producer Neil Bezik.', [['Richard Higgins']]), (', Senior Producer Kristin Lang and Mike Charsuk.', [['Richard Higgins']]), (', Kristin Lang and Mike Charsuk.', None), (' and Kristin Lang.', None)])
def test_the_crew_is_no_list_of_readers(behind, names):
    assert SN.credits(A, E_('Audible Studios presents The Physician, written by Noah Gordon, performed by Richard Higgins. Part 1.', f'This has been an Audible Studios production of The Physician, written by Noah Gordon, performed by Richard Higgins{behind}', ['Richard Higgins']), 'The Physician', ['Noah Gordon'], []) == names


@pytest.mark.parametrize('credits, houses, name', [
    ('This has been a Penguin Audio production of X by Y.', ['Dreamscape Media'], 'Penguin Audio'), ('This has been a Penguin Audio production of X by Y.', ['Random House Audio'], ''),
    ('This has been a Penguin Audio production of X. Produced by Dreamscape Media.', ['Dreamscape Media'], ''), ('This has been a Hachat Audio production of X.', ['Hachette Audio'], ''), ('This has been a Hachat Audio production of X.', ['Dreamscape Media'], ''),
    ('This has been a production of X.', ['Dreamscape Media'], ''), ('Nothing.', ['Dreamscape Media'], ''), ('This has been a Penguin Audio production of X by Y.', [None, ''], ''), ('This has been a Penguin Audio production of X by Y.', [], '')])  # no house is known: 'another house' is not proven
def test_the_house_that_closes_the_recording(monkeypatch, credits, houses, name):
    monkeypatch.setattr(SC, 'MAKERS3340', {('penguin', 'audio'), ('hachette', 'audio')}); assert SC.named3389(E_('The Quiet Harbour.', credits), houses) == name


def shop(monkeypatch, answer):
    """Audible's page of the book's own ASIN; the stored record is the real one of source_state.json: it never has a publisher. answer: a house, '' (a page without one), None (no answer), 'missing' (not sold there), or {store: answer}."""
    asked = []; real = {p['publisher_name']: a for a, p in RA.PRODUCTS.items()}; one = lambda h: h if h in (None, 'missing') else RA.product(real[h]) if h in real else RA.product('B0053ZUL9C', publisher_name=h)
    monkeypatch.setattr(A, 'USE_AUDIBLE_API', True); monkeypatch.setattr(A, 'get_audible_api', lambda a, d: asked.append((a, d)) or one(answer[d] if isinstance(answer, dict) else answer)); monkeypatch.setattr(SN, 'MAX_ASK', 9); monkeypatch.setitem(SN.ASKS, 0, 0) if isinstance(SN.ASKS, dict) else SN.ASKS.__setitem__(0, 0)
    for k, r in A.SOURCE_STATE.items():
        if r.get('aud'): r['aud'] = SST.audible_facts({**r['aud'], 'meta_raw': {'publisher': 'Never Kept', 'releaseDate': r['aud'].get('release')}}); assert 'publisher' not in r['aud']['meta_raw']
    return asked


def same_length(lab, monkeypatch, house='Dreamscape Media', **k):
    """601.5 min, Audible's edition 600: read by somebody else and made by another house."""
    monkeypatch.setattr(SC, 'makers3340', lambda *a: {('penguin', 'audio')}); monkeypatch.setattr(SN, 'MAX_ASK', 9); r = quiet(lab, ['George Guidall'], ['Simon Vance'], **{'file_mins': 601.5, 'publisher': 'Dreamscape Media', **k})
    lab.file['q']['credits'] += ' This has been a Penguin Audio production of The Quiet Harbour.'; r_ = shop(monkeypatch, house); SN.ASKED.pop('B00000AAAA@house', None); return r_


def test_as_long_to_the_minute_needs_three_proofs(lab, monkeypatch):
    real = SN.known; low = [None]
    def known(*a):
        p = real(*a)
        for n in ('Simon Vance', 'George Guidall'): p[A.name_key(n)] = {**(p.get(A.name_key(n)) or {'s': set(), 'a': set(), 'p': set()}), 'n': __import__('collections').Counter({n: 1 if n == low[0] else 5}), 'aud': True}
        return p
    monkeypatch.setattr(SN, 'known', known); same_length(lab, monkeypatch); lab.file['q']['credits'] = lab.file['q']['credits'].replace('Penguin Audio', 'Nobody Audio'); assert lab.run() == {}  # no other house
    low[0] = 'George Guidall'; same_length(lab, monkeypatch); lab.clean() if hasattr(lab, 'clean') else None; assert lab.run() == {}  # he may be the other one's second name
    low[0] = None; same_length(lab, monkeypatch); lab.file['q']['intro'] += ' '; out = lab.run(); assert out[('q', 'narrators')] == ['Simon Vance'] and out[('q', 'asin')] == '' and out[('q', 'publisher')] == 'Penguin Audio'


@pytest.mark.parametrize('house, pub, verdict', [('Dreamscape Media', '', 'other'), ('Penguin Audio', '', 'unsure'), ('Penguin Random House Audio', 'Dreamscape Media', 'unsure'), ('', '', 'unsure'), ('missing', 'Dreamscape Media', 'unsure'), (None, 'Dreamscape Media', None), (None, '', None)])
def test_as_long_to_the_minute_only_when_audible_names_another_house(lab, monkeypatch, house, pub, verdict):
    real = SN.known
    def known(*a):
        p = real(*a)
        for n in ('Simon Vance', 'George Guidall'): p[A.name_key(n)] = {**(p.get(A.name_key(n)) or {'s': set(), 'a': set(), 'p': set()}), 'n': __import__('collections').Counter({n: 5}), 'aud': True}
        return p
    monkeypatch.setattr(SN, 'known', known); asked = same_length(lab, monkeypatch, house, publisher=pub); out = lab.run(); v = lab.verdict('q')
    assert v == verdict and (('q', 'asin') in out) == (verdict == 'other') and [a for a, _ in asked][:1] == ['B00000AAAA']
    if house is None: asked = shop(monkeypatch, 'Dreamscape Media'); assert ('q', 'asin') in lab.run()  # not noted as decided: the next run asks and decides
    if house and house != 'missing': assert SN.ASKED['B00000AAAA@house']['p'] == [[house, ['B00000AAAA']]]  # the bare name


def test_the_number_of_the_printed_book_stays(lab, monkeypatch):
    f = lambda src: SC.of_edition3340(A, type('MF', (), {'held_': staticmethod(lambda *a: False)}), None, 'l_q', {}, {'isbn': '9781526631749', 'publisher': None}, [], {})
    for src, up in (('isbn_fill_print', {}), ('isbn_fix', {}), ('audible_meta', {'isbn': ''})):
        monkeypatch.setattr(A, 'journal_last', lambda k, x, s=src: {'source': s, 'new': '9781526631749'}); assert f(src) == up
    monkeypatch.setattr(A, 'journal_last', lambda k, x: {'source': 'isbn_fill_print', 'new': '9780000000000'}); assert f('') == {'isbn': ''}


DRAMA = 'Graphic audio. A movie in your mind. Graphic audio presents the quiet harbour created by Ann Moon Narrated by Dylan Lynch With performances by David Coyne Johann Detweiler'


def drama(lab, monkeypatch, known=True, **k):
    real = SN.known
    def pool(*a): p = real(*a); p.update({'dylanlynch': {'n': __import__('collections').Counter({'Dylan Lynch': 2}), 'aud': True, 's': set(), 'a': set(), 'p': set()}} if known else {}); return p
    monkeypatch.setattr(SN, 'known', pool); r = quiet(lab, ['George Guidall'], ['x'], **{'file_mins': 601, 'publisher': 'Orbit', **k}); lab.file['q'].update(intro=DRAMA, credits='Look for it in Graphic Audio.', heard=['Dylan Lynch With']); return r


def test_a_drama_among_the_readings(lab, monkeypatch):
    k = drama(lab, monkeypatch); asked = shop(monkeypatch, 'Orbit'); out = lab.run(); assert [a for a, _ in asked][:1] == ['B00000AAAA'] and out[('q', 'narrators')] == ['Dylan Lynch'] and out[('q', 'asin')] == '' and out[('q', 'publisher')] == 'GraphicAudio' and SN.SET[k]['x'] == ['B00000AAAA']
    e = SC.told3389(A)[k]; assert (e['kind'], e['fix'], e['asin'], e['review'][0]['kind']) == ('drama', 'look', None, 'drama') and 'movie in your mind' in e['reason'] and lab.run() == {} and SC.told3389(A)[k] == e
    lab.its['q']['path'] = '/moved'; lab.run(); assert SC.told3389(A) == {}  # moved, or another file: off the list by itself


def test_a_drama_that_stays_as_it_is(lab, monkeypatch):
    k = drama(lab, monkeypatch, known=False); shop(monkeypatch, 'Orbit'); assert lab.run() == {} and lab.verdict('q') == 'review' and k in SC.told3389(A)  # nobody knows the narrator: said, not written
    drama(lab, monkeypatch); A.SOURCE_STATE[k]['aud']['narrators_raw'] = ['A B', 'C D', 'E F']; lab.file['q']['intro'] += ' '; assert ('q', 'asin') not in lab.run()  # the drama's own product


@pytest.mark.parametrize('readers', [['Dylan Lynch'], ['Full Cast'], ['A B', 'C D']])
@pytest.mark.parametrize('answer, pub, asks, says', [('GraphicAudio', 'Orbit', 1, False), ('Graphic Audio, LLC', None, 1, False), ('never asked', 'GraphicAudio', 0, False), (None, 'Orbit', 1, None), ('', 'Orbit', 1, 'review'), ('missing', None, 2, 'review'),
    ({'www.audible.com': 'missing', 'www.audible.co.uk': 'GraphicAudio'}, None, 2, False)])
def test_the_drama_with_its_own_product_keeps_it(lab, monkeypatch, readers, answer, pub, asks, says):
    k = drama(lab, monkeypatch, publisher=pub); A.SOURCE_STATE[k]['aud']['narrators_raw'] = readers; asked = shop(monkeypatch, answer); out = lab.run()
    assert not {f for i, f in out if i == 'q'} & {'asin', 'publisher'} and len(asked) == asks and (says is False or lab.verdict('q') == says)
    lab.run(); assert len(asked) == (2 if answer is None else asks)  # an answer is kept, no answer is asked for in the next run
    if asks and says is False: assert 'raphic' in SN.ASKED['B00000AAAA@house']['p'][0][0] and '{' not in SN.ASKED['B00000AAAA@house']['p'][0][0]


def test_the_drama_with_audibles_real_record(lab, monkeypatch):
    k = drama(lab, monkeypatch); real = RA.product('1648809596'); A.SOURCE_STATE[k]['aud'] = SST.audible_facts({**real, 'asin': 'B00000AAAA', 'runtime_sec': 36000}); shop(monkeypatch, 'GraphicAudio')
    assert real['meta_raw']['publisher'] == {'name': 'GraphicAudio'} and ('q', 'asin') not in lab.run()


@pytest.mark.parametrize('v, name', [({'name': 'GraphicAudio'}, 'GraphicAudio'), ('Penguin ', 'Penguin'), ({'name': None}, ''), ({}, ''), (None, ''), ('', '')])
def test_the_name_of_a_house_in_both_forms(v, name): assert SC.house_name3389(v) == name


def test_a_drama_without_a_stored_record(lab, monkeypatch):
    k = drama(lab, monkeypatch); del A.SOURCE_STATE[k]['aud']; shop(monkeypatch, None); assert lab.run() == {} and lab.verdict('q') is None
    shop(monkeypatch, 'GraphicAudio'); assert ('q', 'asin') not in lab.run()


@pytest.mark.parametrize('intro', ['Books on Tape presents The Quiet Harbour. Also from Graphic Audio, a movie in your mind.', 'Graphic audio books are fun.', 'This is Audible. Recorded Books presents'])
def test_only_its_own_opening(intro): assert not SC.RE_DRAMA3389.match(intro)


@pytest.mark.parametrize('found, out', [('William Dufris', ['William Dufris']), ('William Hurt', None), (None, None)])
def test_a_badly_heard_name_and_the_edition_that_fits(lab, monkeypatch, found, out):
    """'Danse Macabre': 'William Defriese' at the start, 'William Dufres' at the end behind a misheard title. Audible's edition of the very book, house and length decides who it is."""
    monkeypatch.setattr(SN, 'MAX_ASK', 9); monkeypatch.setattr(SN, 'by_author3385', lambda A_, h, a, t=True: {'q': h[0], 'p': []}); asked = []
    monkeypatch.setattr(SN, 'edition2787', lambda A_, n, t, a, s, text, mins, heard=(): asked.append(n) or ({'n': found, 'w': 'B0000NEW01', 'm': 608} if found else {}))
    k = quiet(lab, ['George Guidall'], ['x'], file_mins=608); lab.file['q'].update(intro=T[0].format('William Defriese'), credits="We hope you have enjoyed Don's Harpoon by Ann Moon, copyright 1981 by Ann Moon, performed by William Dufres.", heard=['William Defriese', 'William Dufres'])
    r = lab.run(); assert r.get(('q', 'narrators')) == out and asked[:1] == ['William Defriese'] and (r.get(('q', 'asin')) == 'B0000NEW01' if out else ('q', 'asin') not in r)


P = lambda asin, title, author, reader, house, mins: {'asin': asin, 'title': title, 'authors': [{'name': author}], 'narrators': [{'name': reader}], 'publisher_name': house, 'runtime_length_min': mins}
# Audible's answers of 2026-12-30
REAL = [('Danse Macabre', 'Stephen King', ['William Defriese', 'William Dufres'], 'Brilliant Audio presents', 1086, P('B01IU5526S', 'Danse Macabre', 'Stephen King', 'William Dufris', 'Hodder & Stoughton', 1084)),
        ('The Story of Russia', 'Orlando Figes', ['David Sibley'], 'Bloomsbury presents', 761.6, P('B0BBH3WJPH', 'The Story of Russia', 'Orlando Figes', 'David Sibley', 'Bloomsbury Publishing', 761)),
        ('The Honourable Schoolboy', 'John le Carré', ['Simon Russell Beale'], 'Brought to you by Penguin', 1231.8, P('B0DQB3PQNS', 'The Honourable Schoolboy', 'John le Carré', 'Simon Russell Beale', 'Penguin', 1231))]


@pytest.mark.parametrize('title, author, heard, text, mins, product', REAL)
def test_the_british_shop_has_the_edition(monkeypatch, title, author, heard, text, mins, product):
    asked, shop = [], {'api.audible.com': [], 'api.audible.co.uk': [product]}; monkeypatch.setattr(A, 'throttle', lambda *a: None)
    def get(url, params=None, **k):
        h = url.split('/')[2]; asked.append(h); a = shop[h]
        return type('R', (), {'status_code': 200 if a is not None else 503, 'json': lambda s: {'products': a}})()
    monkeypatch.setattr(A.requests, 'get', get); f = lambda m=mins, h=heard, t=text: SN.edition2787(A, h[0], title, [author], [], t, m, h)
    assert f() == {'n': product['narrators'][0]['name'], 'w': product['asin'], 'm': product['runtime_length_min']} and asked == ['api.audible.com', 'api.audible.co.uk']
    assert f(mins * 1.03) == {} and f(h=[heard[0].split()[0] + ' Somebody'], t='Nobody') == {}  # another length; neither the house nor the name
    shop['api.audible.com'] = None; assert f() is None; shop.update({'api.audible.com': [product], 'api.audible.co.uk': None}); assert f()['w'] == product['asin']  # no answer is no 'no'; the second shop only when the first has nothing


def test_a_no_of_one_shop_alone_is_asked_again(lab, monkeypatch):
    asked = []; monkeypatch.setattr(SN, 'MAX_ASK', 9); monkeypatch.setattr(SN, 'edition2787', lambda *a: asked.append(a[1]) or {'n': 'Simon Vance', 'w': 'B0000NEW01', 'm': 608})
    quiet(lab, ['George Guidall'], ['Simon Vance'], file_mins=608); q = 'simonvance@thequietharbour@annmoon'; SN.ASKED[q] = {'q': 'Simon Vance', 'p': []}
    monkeypatch.setattr(SN, 'load', lambda A_: None); r = lab.run(); assert r[('q', 'asin')] == 'B0000NEW01' and asked == ['Simon Vance'] and SN.ASKED[q]['uk'] == 1


def test_a_book_that_waits_says_so_and_goes_on_in_the_next_run(lab, monkeypatch, caplog):
    """F3402: every waiting run names the book and why."""
    monkeypatch.setattr(A, 'USE_AUDIBLE_API', True); monkeypatch.setattr(A, 'SOURCE_DOWN', set()); assert SC.wait3402(A, []).startswith(f'the {SN.MAX_ASK} questions') and 'no answer' in SC.wait3402(A, [1])
    monkeypatch.setattr(A, 'SOURCE_DOWN', {'audible'}); assert 'does not answer' in SC.wait3402(A, []); monkeypatch.setattr(A, 'SOURCE_DOWN', set())
    monkeypatch.setattr(SN, 'load', lambda A_: None); quiet(lab, ['George Guidall'], ['Simon Vance'], file_mins=608); SN.ASKED.pop('simonvance@thequietharbour@annmoon', None)
    monkeypatch.setattr(SN, 'edition2787', lambda *a: {'n': 'Simon Vance', 'w': 'B0000NEW01', 'm': 608}); monkeypatch.setattr(SC, 'OWN_ASK', 0); monkeypatch.setattr(SN, 'MAX_ASK', 0); caplog.set_level('INFO')
    assert lab.run() == {} and "'The Quiet Harbour': the recording names Simon Vance, the book keeps George Guidall for now - the 0 questions of this run are used up" in caplog.text
    monkeypatch.setattr(SC, 'OWN_ASK', 15); assert lab.run()[('q', 'asin')] == 'B0000NEW01'
