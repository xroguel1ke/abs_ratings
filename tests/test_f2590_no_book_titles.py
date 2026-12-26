"""F2590 - F2599: titles that name no book, raw rests, omnibus names, people a second product explains, a series called like its first volume, the subtitle of our own edition."""
import pytest
import abs_ratings as A, abs_series as Q, ebook_meta as E, first_proofs as FP


@pytest.fixture(autouse=True)
def _own(monkeypatch): monkeypatch.setattr(E, 'A', A)


def wire(monkeypatch):
    sent = []; R = type('R', (), {'status_code': 200, 'text': '', 'json': lambda s: {}, 'raise_for_status': lambda s: None}); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'journal_change', lambda *a, **q: None)
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'patch': lambda s, *a, **k: sent.append(k['json']['metadata']) or R(), 'get': lambda s, *a, **k: R()})()); return sent


def test_f2590_the_real_title():
    f = lambda t, s, *src: FP.real_title2590(t, s, src, E.FRANCH2590(), Q._real_title810); nd = [('Nancy Drew Mystery Stories', '55')]; pd = [('The Princess Diaries', '1')]
    assert f('Nancy Drew 55', nd, 'Nancy Drew 55: Mystery of Crocodile Island: Mystery of Crocodile Island') == 'Mystery of Crocodile Island' and not f('Nancy Drew 55', nd, 'Nancy Drew 54: The Strange Message')
    assert f('Doctor Who', [('The Tenth Doctor Adventures', '1.1')], 'Doctor Who: Technophobia') == 'Doctor Who: Technophobia' and f('Doctor Who', [], 'Doctor Who - Whispers of Terror') == 'Doctor Who - Whispers of Terror'
    assert f('The Princess Diaries, Volume I', pd, 'The Princess Diaries, Volume I: The Princess Diaries') == 'The Princess Diaries' and f('Hell Divers V', [('Hell Divers Series', '5')], 'Hell Divers V: Captives') == 'Captives'
    for t, s, x in (('Heretical Fishing 4', [('Heretical Fishing', '4')], 'Heretical Fishing 4: A Cozy Guide to Annoying the Cults'), ('Sapiens', [('Sapiens', '1')], 'Sapiens: A Brief History of Humankind'), ('Mystery of Crocodile Island', nd, 'Nancy Drew 55: Something Else'),
                    ('Overlord, Vol. 4', [('Overlord', '4')], 'Overlord, Vol. 4 (light novel): The Lizardman Heroes'), ('Vampire Academy', [('Vampire Academy', '1')], 'Vampire Academy: Frostbite')): assert not f(t, s, x)


@pytest.mark.parametrize('up,want', [({'title': 'The Princess Diaries, Volume I'}, 'The Princess Diaries'), ({'title': 'The Princess Diaries'}, 'The Princess Diaries')])
def test_f2590_never_written(monkeypatch, up, want):
    sent = wire(monkeypatch); assert A.abs_update('x', 'l_x', 't', up, {'title': 'The Princess Diaries, Volume I: The Princess Diaries', 'series': [{'name': 'The Princess Diaries', 'sequence': '1'}]}, 'audible_meta') is True and sent[0]['title'] == want


def test_f2590_the_subtitle_keeps_it(monkeypatch):
    sent = wire(monkeypatch); old = {'title': 'Hell Divers V: Captives', 'series': [{'name': 'Hell Divers', 'sequence': '5'}]}; A.abs_update('x', 'l_x', 't', {'title': 'Hell Divers V', 'subtitle': 'Captives'}, old, 'clean_title879'); assert sent[0]['title'] == 'Hell Divers V'


def test_f2590_in_the_pass(monkeypatch):
    monkeypatch.setattr(A, 'RESULTS', {}); monkeypatch.setattr(A, 'library_nonfiction1103', lambda l: l == 'nf'); f = lambda t, s, h, l='l', others=0, **m: E.named2590('l_x', l, {'title': t, **m}, s, {'t': h}, others)
    s = [('Hell Divers', '5')]; h = 'Hell Divers V: Captives'; assert f('Hell Divers V', s, h) == 'Captives' and not f('Hell Divers V', s, h, others=1) and not f('Hell Divers V', s, h, genres=['Light Novel']) and not f('Hell Divers V', s, h, 'nf', subtitle='Captives')


def test_f2590_an_omnibus_called_like_its_row():
    f = lambda t, s, *src: FP.real_title2590(t, s, src, E.FRANCH2590(), Q._real_title810); g = 'Guardians of the Flame'; assert f(g, [(g, '6-7')], g + ': To Home and Ehvenor') == 'To Home and Ehvenor' and not f(g, [(g, '1')], g + ': To Home and Ehvenor')
    assert not f('Sir Hereward', [('Sir Hereward', '2-9')], 'Sir Hereward: Stories of the Witch Knight') and not f(g, [(g, '4-7')], g + ': The Complete Series') and not f(g, [(g, '1-2')], g + ': To Home and Ehvenor')


def test_f2591_the_other_products_of_the_author(monkeypatch):
    p = lambda t, a, l='english': {'title': t, 'language': l, 'authors': [{'name': a}]}; monkeypatch.setattr(E, 'audible_search1070', lambda *a: ([p('Auris 3', 'Vincent Kliesch'), p('Auris 2', 'Vincent Kliesch'), p('Auris 4', 'Somebody Else'), p('Auris 1', 'Vincent Kliesch', 'french')], 200))
    e = []; own, ok = E.audible_books829('Auris 3', 'Vincent Kliesch', 'english', 'h', '', (), None, e); assert ok and [x['title'] for x in e] == ['Auris 3', 'Auris 2'] and [x['title'] for x in own] == ['Auris 3']


def test_f2591_what_differs_names_the_volume():
    n = 'Das Lied von Eis und Feuer'; p = lambda q, l: {'title': f'{n} {q:02d}', 'subtitle': l}; f = lambda *a: FP.line_title2591(f'{n} 4', [(n, '4')], a)
    assert f(p(4, 'Die Saat'), p(1, 'Die Herren'), p(2, 'Das Erbe'), p(10, 'Ein Tanz mit Drachen')) == 'Die Saat'; a, b, c = p(4, 'Die Saat des goldenen Löwen -'), p(1, 'Die Herren von Winterfell'), p(2, 'Das Erbe von Winterfell'); assert f(a, b, c) == 'Die Saat des goldenen Löwen'
    assert not f(a, b) and not f(p(4, 'Das Epos'), p(1, 'Das Epos'), c, p(3, 'Der Thron')) and not f(a, b, p(2, 'Eine Fantasy-Serie')) and not f(p(4, 'Die Saat'), p(4, 'Der Sturm'), b, c)
    assert not FP.line_title2591('Overlord, Vol. 4', [('Overlord', '4')], [{'title': f'Overlord, Vol. {i}', 'subtitle': x} for i, x in ((4, 'The Lizardman Heroes'), (2, 'The Dark Warrior'), (3, 'The Bloody Valkyrie'))])


@pytest.mark.parametrize('tags,n', [([], 1), (['lock_title'], 0)])
def test_f2591_written(monkeypatch, tags, n):
    s = 'Auris'; it = {'id': 'x', 'path': '/b/ebooks/K/Auris 3', 'media': {'metadata': {'title': 'Auris 3', 'authorName': 'Vincent Kliesch', 'seriesName': 'Auris #3', 'language': 'German'}}}; out = []; monkeypatch.setattr(E, '_HELD1323', {})
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': 'Auris 3', 'subtitle': 'Todesrauschen', 'series': [{'name': s, 'sequence': '3'}]}, 'tags': tags}}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: frozenset()); monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, em, src, **kw: out.append((up, src)) or True)
    pr = [{'title': f'Auris {i}', 'subtitle': x} for i, x in ((3, 'Todesrauschen'), (2, 'Die Frequenz des Todes'), (4, 'Der Klang des Bösen'))]; E.write2591('l', it, pr, False, {}); assert out == [({'title': 'Todesrauschen', 'subtitle': ''}, 'volume_name2591')] * n
    monkeypatch.setattr(E, '_HELD1323', {'auris': {'2': {('auris 2', 'german')}}}); it['media']['metadata']['title'] = 'Auris 3'; assert not E.write2591('l', it, pr, False, {})


def test_f2592_a_raw_word():
    f = FP.raw_rest2592; t = 'Foundation / I, Robot'; assert f(t + ' tfw-3-6', t) == t and not f('Crime Scene K-9', 'Crime Scene') and not f('Bedtime Stories (2-in-1)', 'Bedtime Stories') and not f('The Expanse vol-3', 'The Expanse') and not f(t + ' tfw-3-6', 'Foundation')


def test_f2593_an_omnibus():
    f = lambda t, s, *src: FP.range_title2593(t, s, src, Q._real_title810); assert f('The Murderbot Diaries #1-4', [('The Murderbot Diaries', '1-4')]) == 'The Murderbot Diaries' and f('The Witcher Vol. 1-5', [('The Witcher', '1-5')], 'The Saga of the Witcher') == 'The Saga of the Witcher'
    assert not f('Artemis Fowl Boxed Set: Books 1-5', [('Artemis Fowl', '1-5')]) and not f('The Murderbot Diaries #1-4', [('The Murderbot Diaries', '')]) and not f('Apollo 11-13', [('Apollo', '')])


def test_f2594_co_author(monkeypatch):
    f = E.co_author2594; t = "A Patriot's History of the United States"; p = [{'title': 'A Patriot’s History of the United States, Updated Edition', 'authors': [{'name': 'Larry Schweikart'}, {'name': 'Michael Allen'}], 'narrators': [{'name': 'Patrick Lawlor'}]}]
    assert f(p, t, ['Larry Schweikart'], ['Michael Allen']) == ['Michael Allen'] and not f(p, t, ['Larry Schweikart'], []) and not f(p, t, ['Larry Schweikart'], ['Somebody Else']) and not f(p, t, ['Larry Schweikart', 'Dave Dougherty'], ['Michael Allen']) and not f(p, 'Another Book', ['Larry Schweikart'], ['Michael Allen'])
    d = lambda i, t, *a: {'id': i, 'title': t, 'contributions': [{'author': {'name': x}, 'contribution': 'Author'} for x in a]}
    assert A.other_authors2594(d(1, t, 'Larry Schweikart'), [d(1, t, 'Larry Schweikart'), d(2, t + ': From Columbus', 'Larry Schweikart', 'Michael Allen'), d(3, 'Another', 'Larry Schweikart', 'Dave Dougherty'), d(4, t, 'Mr X', 'Mr Y')]) == ['Michael Allen']
    assert A.hc_cache_entry('l_none', {'id': 1, 'co': ['Michael Allen'], 'se': ''})['co'] == ['Michael Allen']


def test_f2595_a_label_is_no_subtitle(monkeypatch):
    f = FP.label_sub2595; assert f('Bibi Blocksberg Hörbuch', ['Bibi Blocksberg - Hörbuch']) and f('Mitch Rapp Series', ['Mitch Rapp']) and not f('Bibi Blocksberg', ['Bibi Blocksberg']) and not f('Das Hörbuch der Hexen', ['Bibi Blocksberg']) and not f('Hörbuch', ['X'])
    sent = wire(monkeypatch); A.abs_update('x', 'l_x', 'Zickia-Alarm!', {'subtitle': 'Bibi Blocksberg Hörbuch'}, {'title': 'Zickia-Alarm!', 'series': [{'name': 'Bibi Blocksberg'}]}, 'audible_meta'); assert not sent


def test_f2596_first_volume():
    n = 'Der Letzte-Runde-Detektivclub'; p = lambda t, q: {'title': t, 'series': [{'title': n, 'sequence': q}]}; f = E.first_volume2596
    assert f([p(n, '1'), p('Ein heikler Fall', '2')], n) == (n, '1') and not f([p(n, '1')], n) and not f([p('Ein heikler Fall', '2')], n) and not f([p(n, '1'), p('Ein heikler Fall', '1.5')], n) and not f([p(n, '1'), p('X', '2')], 'Anderes')


def test_f2597_the_usual_name(monkeypatch):
    f = A.one_person2574; monkeypatch.setattr(A, 'AUTHOR_FORMS1420', {}); assert f(['Francois Voltaire']) == ['Voltaire'] == f(['François-Marie Arouet de Voltaire', 'Voltaire']) and f(['Jean-Baptiste Molière']) == ['Molière'] and f(['Gerald Brom']) == ['Gerald Brom'] and f(['Peter Voltaire']) == ['Peter Voltaire']
    assert f(['Diana Cooper', 'Cooper']) == ['Diana Cooper']; monkeypatch.setattr(A, 'AUTHOR_FORMS1420', {'Avi': 3}); assert f(['Edward Avi', 'Avi']) == ['Avi']
    sent = wire(monkeypatch); A.abs_update('x', 'l_x', 'Candide', {'authors': [{'name': 'Francois Voltaire'}]}, {'title': 'Candide', 'authors': []}, 'x'); assert [a['name'] for a in sent[0]['authors']] == ['Voltaire']


def test_f2598_the_reader_of_the_recording():
    p = lambda t, a, r: {'title': t, 'authors': [{'name': x} for x in a], 'narrators': [{'name': x} for x in r]}; f = E.translators2444; w = p('Wicked Bugs', ['Amy Stewart'], ['Coleen Marlo'])
    assert f([w], 'Wicked Bugs', ['Amy Stewart', 'Coleen Marlo']) == ['Coleen Marlo'] and not f([w], 'Another', ['Amy Stewart', 'Coleen Marlo']) and not f([w, p('Her Own', ['Coleen Marlo'], [])], 'Wicked Bugs', ['Amy Stewart', 'Coleen Marlo'])
    assert not f([p('Gleanings', ['Neal Shusterman'], ['Jarrod Shusterman'])], 'Gleanings', ['Neal Shusterman', 'Jarrod Shusterman']) and not f([p('X Files', ['A B'], ['C D', 'E F', 'G H', 'I J', 'K L'])], 'X Files', ['A B', 'C D'])


def test_f2599_the_subtitle_of_our_edition(monkeypatch):
    f = A.edition_sub2599; assert f({'title': 'The Dawn', 'subtitle': 'How  It Began'}, ['The Dawn: X']) == 'How It Began' and not f({'title': 'Other', 'subtitle': 'How It Began'}, ['The Dawn']) and not f({'title': 'The Dawn', 'subtitle': 'The Dawn'}, ['The Dawn']) and not f({}, ['The Dawn'])
    t, s = 'The Dawn', 'How the World Began'; it = {'id': 'x', 'path': '/b/ebooks/A/T', 'media': {'metadata': {'title': t, 'language': 'English'}}}; facts = {'id': 1, 't': t, 'se': s}; monkeypatch.setattr(A, 'hc_facts', lambda k: facts); monkeypatch.setattr(A, 'library_nonfiction1103', lambda l: False); monkeypatch.setattr(E, 'full', lambda i: 1 / 0)
    with pytest.raises(ZeroDivisionError): E.write2436('l', it, [], True, {})
    assert not E.write2436('l', it, [{'title': t, 'subtitle': 'Another Line of the Shop'}], True, {}); facts['se'] = 'A Cozy Fantasy Novel'; assert not E.write2436('l', it, [], True, {})


def test_review_f2593_a_volume_is_no_omnibus():
    f = lambda *src: FP.range_title2593('The Witcher Vol. 1-5', [('The Witcher', '1-5')], src, Q._real_title810)
    assert f('Blood of Elves') == 'The Witcher' and f('Blood of Elves', 'The Saga of the Witcher') == 'The Saga of the Witcher'


def test_review_f2597_one_bad_import_is_no_pen_name(monkeypatch):
    f = A.one_person2574; monkeypatch.setattr(A, 'AUTHOR_FORMS1420', {'Cooper': 1}); assert f(['Diana Cooper', 'Cooper']) == ['Diana Cooper']
    monkeypatch.setattr(A, 'AUTHOR_FORMS1420', {'Lovecraft': 2, 'H. P. Lovecraft': 40}); assert f(['H.P. Lovecraft', 'Lovecraft']) == ['H.P. Lovecraft']


def test_review_f2590_the_other_language(monkeypatch):
    monkeypatch.setattr(A, 'library_nonfiction1103', lambda l: False); monkeypatch.setattr(A, 'RESULTS', {}); hc = {'t': 'Harry Potter 3: The Prisoner of Azkaban'}
    f = lambda lang: E.named2590('l_x', 'l', {'title': 'Harry Potter 3', 'language': lang}, [('Harry Potter', '3')], hc, 0)
    assert f('English') == 'The Prisoner of Azkaban' and f('German') is None


def test_review_f2590_a_franchise_cut_writes_nothing(monkeypatch):
    sent = wire(monkeypatch); assert A.abs_update('x', 'l_x', 'Doctor Who: Technophobia', {'title': 'Doctor Who'}, {'title': 'Doctor Who: Technophobia', 'language': 'English', 'series': []}, 'audible_meta') and not sent
