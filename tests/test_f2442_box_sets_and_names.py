"""F2442 - F2449: one book is no range, a box set is no volume 1, the shop's label on a first volume, translators Audible names, names in another language, years before the author's birth, a series in the subtitle, small ones."""
import json
import pytest
import abs_ratings as A, abs_series as Q, author_sources as S, ebook_meta as E, main_fields as MF


@pytest.fixture(autouse=True)
def _own(monkeypatch): monkeypatch.setattr(E, 'A', A); E._HELD1323.clear(); E._BOX2446.clear(); yield; E._HELD1323.clear(); E._BOX2446.clear()


def P(t, *s, sub=None, au=()): return {'title': t, 'subtitle': sub, 'series': [{'title': n, 'sequence': q} for n, q in s], 'authors': [{'name': a} for a in au]}


def wire(monkeypatch):
    sent = []; R = type('R', (), {'status_code': 200, 'text': '', 'json': lambda s: {}, 'raise_for_status': lambda s: None}); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'journal_change', lambda *a, **q: None)
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'patch': lambda s, *a, **k: sent.append(k) or R(), 'get': lambda s, *a, **k: R()})()); return sent


def test_f2442_the_hero_and_his_adventure():
    n = 'Artemis Fowl'; rows = [('a', 'Artemis Fowl', '', [(n, '1')]), ('b', 'The Arctic Incident', '', [(n, '2')])]; f = lambda t, q: E.omnibus992([*rows, ('x', t, '', [(n, q)])]).get('x')
    assert f('Artemis Fowl and the Arctic Incident', '2') is None and f('Artemis Fowl & The Arctic Incident', None) is None
    assert f('Artemis Fowl / The Arctic Incident', None)[1] == '1-2'  # two titles with a stroke are two books
    r = [('a', 'Red Rising', '', [('Red Rising Saga', '1')]), ('b', 'Golden Son', '', [('Red Rising Saga', '2')]), ('x', 'Red Rising and Golden Son', '', [('Red Rising Saga', '1')])]; assert E.omnibus992(r)['x'][1] == '1-2'


def test_f2443_first_volume():
    f = E.first_label2443; t = 'The Forest of Hands and Teeth, Vol. 1'; s = [('Forest of Hands and Teeth', '1')]; x = 'The Forest of Hands and Teeth'
    assert f(t, s, 0, x, None, None) == x and f(t, s, 0, None, x, 'the-forest-of-hands-and-teeth-2009') == x
    assert f(t, s, 1, x, x, None) is None and f(t, s, 0, t, None, None) is None and f(t, s, 0, None, x, 'the-forest-of-hands-and-teeth-vol-1') is None
    assert f('Overlord, Vol. 2', [('Overlord', '2')], 0, 'Overlord', None, None) is None and f('Threads, Part 1', [('Destiny Cycle', '1')], 0, 'Threads', None, None) is None


def test_f2444_translator_of_this_book():
    au = ['Robert Harris', 'Wolfgang Müller']; f = E.translators2444; t = 'Königsmörder'; plain, role = P(t, au=au), P(t, au=['Robert Harris', 'Wolfgang Müller - Übersetzer'])
    assert f([plain, role], t, au) == ['Wolfgang Müller'] and f([plain], t, au) == [] and f([P('Imperium', au=['Robert Harris', 'Wolfgang Müller - Übersetzer'])], t, au) == []
    assert f([role], t, ['Wolfgang Müller', 'Robert Harris']) == [] and f([P(t, au=['Robert Harris', 'Wolfgang Müller - editor'])], t, au) == []


def test_f2445_names_of_series():
    f = Q.foreign_name2445
    assert f('سفرنامه ابن بطوطه', 'English') and f('哥本哈根三部曲', 'German', '', ['哥本哈根三部曲']) and not f('ウィッチャー', 'Japanese')
    fr = 'Les meilleurs ennemis. Une histoire des relations entre les Etats-Unis et le Moyen-Orient.'; assert f(fr, 'English', fr.lower()) and not f(fr, 'English') and not f(fr, 'French', fr)
    assert f('La Roue du Temps', 'German', 'la roue du temps') and not f('La Vie de Guinevere', 'English', 'la vie de guinevere', ['La Vie de Guinevere'])
    assert not f('Das Lied von Eis und Feuer', 'German', 'Das Lied von Eis und Feuer')  # on an English book it goes since F2571
    for n in ('Les Misérables', 'Don Quijote de la Mancha', 'De civitate Dei', 'Die drei ???', 'H.I.V.E.', 'Overlord à la Carte', 'The Wheel of Time', 'I Listen. I Repeat. I Speak.', 'La Brea'): assert not f(n, 'English', n)


def test_f2445_no_step_writes_it(monkeypatch):
    k = 'l_x'; n = 'سفرنامه ابن بطوطه'; monkeypatch.setattr(A, 'hc_facts', lambda k: {'sp': [n, 1.0]}); sent = wire(monkeypatch)
    assert A.abs_update('x', k, 'The Travels', {'series': [{'name': n, 'sequence': '1'}]}, {'title': 'The Travels', 'language': 'English', 'series': []}, 'series_missing865') is True and not sent


@pytest.mark.parametrize('t,sub,s,q,hc,box,taken,want', [
    ('Vampire Academy Box Set', '', 'Vampire Academy', '1', '1-4', 0, 0, (True, '1-4')), ('Vampire Academy Box Set', '', 'Vampire Academy', '1.0', '1', 0, 0, (True, None)), ('The Angel Trials', '', 'Dark World: The Angel Trials', '1', '1', 1, 0, (True, None)),
    ('131 Days Omnibus: Books 1-3', '', '131 Days', '1', '', 0, 0, (True, '1-3')), ('Shift Omnibus Edition', 'Shift 1-3, Silo Saga', 'The Silo Saga', '2', '', 0, 0, None), ('Perry Rhodan, Sammelband 23', '', 'Perry Rhodan (Sammelbände)', '23', '', 0, 0, None),
    ("Memory's Legion", 'The Complete Expanse Story Collection', 'The Expanse', '10', '', 0, 1, None), ('Dune', '', 'Dune', '1', '1', 0, 0, None), ('Villain Omnibus 1', '', 'Villain for Hire', '1', '', 0, 0, None), ('Blessed Time: The Complete Series', '', 'Blessed Time', '1-4', '1-4', 0, 0, None)])
def test_f2446_box_set(t, sub, s, q, hc, box, taken, want): assert E.box_number2446(t, sub, s, q, hc, bool(box), bool(taken)) == want


def test_f2446_the_range_of_the_record():
    assert E.box_number2446('Forgotten Colony', '', 'Forgotten Colony', '1', '1–5 omnibus', True) == (True, '1-5') and isinstance(E._BOX2446, dict)


def test_f2446_series_of_a_box():
    assert E.featured863({'cached_featured_series': {'series': {'name': 'Forgotten Colony'}, 'position': 1, 'details': '1–5 omnibus', 'featured': True}}).endswith('#1–5')
    f = E.box_series2446; s = 'The Chronicles of Narnia (Publication Order) #1-7'
    assert f('The Complete Chronicles of Narnia', s) == ('The Chronicles of Narnia', '1-7') and f('The Complete Chronicles of Narnia', s.replace('#1-7', '#1')) is None and f('The Lion, the Witch and the Wardrobe', s) is None and f('The Complete Works', s) is None


def test_f2447_years_before_the_birth(monkeypatch, tmp_path):
    (tmp_path / 'author_meta_cache.json').write_text(json.dumps({'wdp': {'Q1': {'lab': ['Jostein Gaarder'], 'born': 1952}}, 'aud': {'B': {'name': 'Joan Didion', 'description': 'Joan Didion was born in Sacramento, California, in 1934.'}, 'C': {'name': 'Wolfgang Herrndorf', 'description': 'Wolfgang Herrndorf wurde 2013 ausgezeichnet.'}},
        'hc': {'1': {'a': [{'name': 'Two Dates', 'bio': 'Two Dates (born 1900)'}, {'name': 'Two Dates', 'bio': 'Two Dates (1850 - 1920) was a poet.'}]}}})); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); S._BORN2447.update(m=None, d={})
    f = S.too_early2447; assert f('1905', ['Jostein Gaarder']) == 1952 and f('1991', ['Jostein Gaarder']) == 0 and f(1859, ['Joan Didion']) == 1934 and f('2010', ['Wolfgang Herrndorf']) == 0 and f('1901', ['Two Dates']) == 0 and f('1800', ['Nobody Known']) == 0
    sent = wire(monkeypatch); assert A.abs_update('x', 'l_x', "Sophie's World", {'publishedYear': '1905'}, {'title': "Sophie's World", 'authors': [{'name': 'Jostein Gaarder'}]}, 'year_hc767') is False and not sent  # F3388: not written, the next source has its turn
    assert A.abs_update('x', 'l_x', "Sophie's World", {'publishedYear': '1905', 'language': 'English'}, {'title': "Sophie's World", 'authors': [{'name': 'Jostein Gaarder'}]}, 'audible_meta') is True and 'publishedYear' not in str(sent)
    S._BORN2447.update(m=None, d={})


def test_f2448_series_in_the_subtitle():
    f = E.line_series2448; t = 'Everlasting Fate – Ein Reich aus Silber und Magie'; p = [P(t, sub='Everlasting Fate 1')]; ours = 'Everlasting Fate: Ein Reich aus Silber und Magie'
    assert f(p, ['everlasting fate', 1.0], ours) == ('Everlasting Fate', '1') and f(p, ['everlasting fate', 2.0], ours) is None and f(p, None, ours) is None and f(p, ['another', 1.0], ours) is None and f([P(t, ('X', '1'), sub='Everlasting Fate 1')], ['everlasting fate', 1.0], ours) is None
    g = E.title_number2448; n = "Saban's Go Go Power Rangers"; assert g(n + ', Vol. 1', n) == '1' and g(n, n) == '' and g('White Sand, Volume 2', 'The Cosmere') == ''


def test_f2449_small_ones():
    assert A.real_author_filter(['Brandy Schillace', 'The Great Courses'], 'Audible Originals') == ['Brandy Schillace'] and A.real_author_filter(['The Great Courses'], 'Audible Originals') == ['The Great Courses']
    f = E.told_caps2449; assert f('GUTE-NACHT-GESCHICHTEN', '<p>Diese Gute-Nacht-Geschichten sind ...</p>') == 'Gute-Nacht-Geschichten' and f('GUTE-NACHT-GESCHICHTEN', 'GUTE-NACHT-GESCHICHTEN für alle') is None and f('NOS4A2', 'Nos4a2') is None and f('DER REGENBOGENFISCH', 'Vom regenbogenfisch') is None
    assert A.own_label668('Bibi und Tina - Hörbuch', [{'name': 'Bibi und Tina'}]) and not A.own_label668('Bibi und Tina - Hörbuch', [{'name': 'Bibi Blocksberg'}])
    assert Q.strip_series_format('Bibi und Tina - Hörbuch') == 'Bibi und Tina' and Q.strip_series_format('Skogland - Das Hörbuch') == 'Skogland' and Q.strip_series_format('John Sinclair-Hörspiel') == 'John Sinclair-Hörspiel' and Q.strip_series_format('Das kleine Hörbuch') == 'Das kleine Hörbuch'
    assert [Q.genre_row2323(x) for x in ('Penguin Little Black Classics', 'Penguin Classics', 'Modern Library Classics', 'Penguin History of Europe', 'The Invisible Library', "Hell's Library")] == [True, True, True, False, False, False]


def test_f2434_several_colons():
    t = "To Heaven and Back: A Doctor's Extraordinary Account of Her Death, Heaven, Angels, and Life Again: A True Story"; f = MF.split2434
    assert f(t, t, [], 'English', 'to-heaven-and-back') == tuple(t.split(': ', 1)) and f(t, t, [], 'English', 'to-heaven-and-back-a-doctors-extraordinary-account') is None and f(t, 'Other', [], 'English', 'to-heaven-and-back') is None
    r = 'Residenz Seestern: Nie zu alt für eine neue Liebe und noch viel mehr als das alles: Ein Sylt Roman'; assert f(r, r, [], 'German', 'residenz-seestern') is None


def test_f2436_the_line_says_non_fiction(monkeypatch):
    monkeypatch.setattr(A, 'library_nonfiction1103', lambda l: False); s = 'Using Data to Get What You Really Want in Life'; hc = {'title': "Don't Trust Your Gut: " + s, 'subtitle': s}
    assert E.sub_sure2327("Don't Trust Your Gut", hc, 'English') and not E.sub_sure2327("Don't Trust Your Gut", {**hc, 'genre_votes': [['Fantasy', 3]]}, 'English')
    assert E.nf_line2436('A History of US and Middle East Relations, Part One: 1783-1953') and not E.nf_line2436('A Cozy Guide to Annoying the Cults') and not E.nf_line2436('A LitRPG Adventure') and not E.nf_line2436('The History of a Vampire')


def test_f2446_a_list_is_not_its_first_number():
    f = A.part_list2446; assert [f(x) for x in ('0.4, 0.6, 0.8, 3.5', '1 & 2', '1&2', '19 & 20', '1, 5, 14', '1-4, 5', '13-14, 18', '1,3', '3,5')] == ['', '1-2', '1-2', '19-20', '', '1-5', '', '', '']
    assert f('11+', ['Geronimo Stilton #11 & #12']) == '11-12' and f('17+', ['Geronimo Stilton #17', 'Shipwreck']) == '' and [f(x) for x in ('5, Dramatized Adaptation', '1, Part 2', '3', '1-3', '3.5', '2, Black Legion: Warhammer 40,000', None)] == [None] * 7
    g = A.volume_title2446; assert g('Volume II: Messengers from the Metacosm', 'Messengers from the Metacosm') and not g('Volume 1: 1969 – 73', 'The McCartney Legacy') and not g('Book One: Conspiracy', 'The Days of Noah')
    assert E.RE_SUB_AD1411.search('THE LIFE AND DEATH OF KING RICHARD THE SECOND: THE FIRST FOLIO OF 1623 AND...; ED. BY NICK DE SOMOGYI.') and not E.RE_SUB_AD1411.search('Wanted by the Mafia')


def test_f2436_asks_the_review_pattern(monkeypatch):
    """Merge with pkg242: a line that only says what kind of book it is ('The Thrilling Conclusion') is no subtitle, two witnesses or not."""
    it = {'id': 'x', 'path': '/b/ebooks/A/T', 'media': {'metadata': {'title': 'Ember', 'language': 'English'}}}; line = ['']
    monkeypatch.setattr(A, 'hc_facts', lambda k: {'id': 1, 't': f'Ember: {line[0]}'}); asked = []; monkeypatch.setattr(E, 'full', lambda i: asked.append(i) or 1 / 0)
    line[0] = 'The Thrilling Conclusion'; assert E.write2436('l', it, [{'title': 'Ember', 'subtitle': line[0]}], True, {}) is False and not asked
    line[0] = 'Fire in the Old City'
    with pytest.raises(ZeroDivisionError): E.write2436('l', it, [{'title': 'Ember', 'subtitle': line[0]}], True, {})


def test_f2447_a_namesake_only_looked_at_gives_no_birth(monkeypatch, tmp_path):
    import json, os
    import abs_ratings as A, author_sources as S
    f = tmp_path / (S.M.CACHE if S.M else 'author_meta_cache.json'); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); P = {'Q1': {'lab': ['Andrew Low'], 'born': 1990}}
    def ask(**c): f.write_text(json.dumps({'wdp': P, **c})); S._BORN2447['m'] = None; return S.too_early2447('1995', ['Andrew Low'])
    assert ask(wdw={'Q9': {'a': ['Q1']}}) == 1990                                        # the author of our own book's entry
    assert ask(wdt={'k': {'a': {'Q1': ['A History']}}}) == 0 and ask(olp={'k': {'r': [{'q': 'Q1'}, {'q': ''}]}}) == 0  # F2481, F2482: somebody of this name
    assert ask(wdt={'k': {'a': {'Q1': ['A History']}}}, wdw={'Q9': {'a': ['Q1']}}) == 1990
    S._BORN2447['m'] = None
