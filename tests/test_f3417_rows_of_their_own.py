"""F3417-F3421 (owner 2026-12-30): books without a series, sub-rows with their own count, a row that is only the book's title."""
import series_places as P
import abs_ratings as A


def r(k, t, ser=(), aud=(), au='john flanagan', nf=False, sub='', ht='', lang='english'):
    return {'k': k, 't': t, 'sub': sub, 'ht': ht, 'nf': nf, 'au': [au], 'w': (t.lower(), au, lang), 'ser': list(ser), 'a': {'ser': list(aud)} if aud else None}


RR = "Ranger's Apprentice: The Royal Ranger"; RA = "Ranger's Apprentice"


def test_offset_of_the_royal_ranger():
    rows = [r(str(i), f'v{i}', [(RA, str(10 + i))], [(RR, str(i))]) for i in (1, 2, 3)] + [r('n', 'Ambush at Sorato', (), [(RR, '7')])]
    assert P.offset3417(rows, None) == {'n': (RA, '17')}


def test_offset_when_the_audible_step_was_first():
    rows = [r(str(i), f'v{i}', [(RA, str(10 + i))], [(RR, str(i))]) for i in (1, 2, 3)] + [r('n', 'Ambush at Sorato', [(RR, '7')], [(RR, '7')])]
    assert P.offset3417(rows, None) == {'n': (RA, '17')}


def test_offset_needs_two_witnesses_and_no_other_distance():
    one = [r('1', 'a', [(RA, '11')], [(RR, '1')]), r('n', 'x', (), [(RR, '7')])]; assert P.offset3417(one, None) == {}
    two = [r('1', 'a', [(RA, '11')], [(RR, '1')]), r('2', 'b', [(RA, '13')], [(RR, '2')]), r('n', 'x', (), [(RR, '7')])]; assert P.offset3417(two, None) == {}


def test_offset_place_taken():
    rows = [r(str(i), f'v{i}', [(RA, str(10 + i))], [(RR, str(i))]) for i in (1, 2)] + [r('o', 'other', [(RA, '17')]), r('n', 'Ambush', (), [(RR, '7')])]
    assert P.offset3417(rows, None) == {}


def test_book_of_dust():
    assert P.own3419('The Secret Commonwealth: The Book of Dust Volume Two', ['Philip Pullman'], [('His Dark Materials', '0.5')]) == [('The Book of Dust', '2')]
    s = P.own3419('La Belle Sauvage', ['Philip Pullman'], [('His Dark Materials', '0')]); assert s == [('His Dark Materials', '0'), ('The Book of Dust', '1')]
    assert P.own3419('La Belle Sauvage', ['Philip Pullman'], s) == s
    assert P.own3419('La Belle Sauvage', ['Somebody Else'], []) is None


def test_fixed_rows():
    assert P.row3418('Catch-22', ['Joseph Heller']) == ('Catch-22', '1')
    assert P.row3418('1177 B.C.: The Year Civilization Collapsed', ['Eric H. Cline']) == ('1177 B.C.', '1')
    assert P.row3418('Wrath of N’kai', ['Josh Reynolds']) == ('Arkham Horror', '1')
    assert P.row3418('Below', ['Another Writer']) is None


def test_fixed_rows_exact():
    assert P.row3418('Ancestors', ['Alice Roberts']) == ('Ancestors', '1') and P.row3418('Buried', ['Nora Roberts']) is None
    assert P.row3418('The Physician', ['Noah Gordon']) == ('Cole Family Trilogy', '1') and P.row3418('Der Medicus', ['Noah Gordon']) is None
    assert P.row3418('Tod und Teufel', ['Frank Schätzing']) == ('Jacop der Fuchs', '1') and P.row3418('Pure Dead Magic', ['Debi Gliori']) == ('Pure Dead', '1')
    assert P.row3418('The Biggest Ideas in the Universe: Quanta and Fields', ['Sean Carroll']) == ('The Biggest Ideas in the Universe', '2')
    assert P.row3418('The Scarlet Pimpernel: The Complete Collection', ['Baroness Orczy']) is None
    assert P.row3418('The Last Ritual', ['S.A. Sidor']) == ('Arkham Horror', '2')


def test_every_volume_keeps_row_and_title():
    for n, a, v in P.ROWS3418:
        for t, q in v.items():
            au = [{'name': a.split(',')[0]}]; old = [(n, q)]; it = {'name': n, 'sequence': q or None}
            assert P.gate3418(t, au, old, {'series': []}) == {}, t                                                   # "named like the book, its only book"
            assert P.gate3418(t, au, old, {'series': [{'name': n, 'sequence': None}]}) == ({} if q else {'series': [it]}), t   # without its number
            assert P.gate3418(t, au, old, {'series': [{'name': 'Wide', 'sequence': '4'}]})['series'][0] == it, t
            if q:  # the number of the list is right, whatever stands there
                assert P.gate3418(t, au, [(n, '9')], {'series': [it]}) == {'series': [it]} and P.gate3418(t, au, [(n, '')], {'series': [it]}) == {'series': [it]}, t
                assert P.gate3418(t, au, old, {'series': [{'name': n, 'sequence': '9'}]}) == {}, t
            if P.core(t) == P.core(n): assert P.gate3418(t, au, old, {'title': 'What Stood Behind It', 'subtitle': ''}, 'What stood behind it') == {}, t


def test_the_front_of_a_long_title_stays():
    assert P.gate3418('1491: New Revelations of the Americas', ['Charles C. Mann'], [('1491', '1')], {'title': 'New Revelations of the Americas'}) == {}
    assert P.gate3418('1491: New Revelations of the Americas', ['Charles C. Mann'], [('1491', '1')], {'title': '1491', 'subtitle': 'New Revelations of the Americas'}) == {'title': '1491', 'subtitle': 'New Revelations of the Americas'}
    assert P.gate3418('The Biggest Ideas in the Universe: Quanta and Fields', ['Sean Carroll'], [], {'title': 'Quanta and Fields'}) == {'title': 'Quanta and Fields'}


def test_an_entry_that_becomes_another_book():
    s = [{'name': 'Wayward Pines', 'sequence': '1'}]
    up = {'title': 'Pines', 'authors': [{'name': 'Blake Crouch'}], 'series': s}; assert P.gate3418('Below', ['Ryan Lockwood'], [('Below', '1')], up) == up
    up = {'title': 'The Will of the Many', 'series': [{'name': 'Hierarchy', 'sequence': '1'}]}; assert P.gate3418('Scion', ['James Islington'], [('Scion', '1')], up) == up


def test_only_a_known_second_name_gives_way():
    s = [{'name': 'Turning Points in Ancient History', 'sequence': '1'}]; assert P.gate3418('1177 B.C.', ['Eric H. Cline'], [], {'series': s}) == {'series': s}
    w = {'series': [{'name': 'Wild Swans', 'sequence': '2'}]}
    for l in ([('China Duology', '2')], [('China Duology', None)], [('China Duology', '2'), ('china duology', '2')]): assert P.gate3418('Fly, Wild Swans', ['Jung Chang'], [], {'series': [{'name': n, 'sequence': q} for n, q in l]}) == w
    m = {'name': 'Memoirs of China', 'sequence': '2'}; assert P.gate3418('Fly, Wild Swans', ['Jung Chang'], [], {'series': [{'name': 'China Duology', 'sequence': '2'}, m]}) == {'series': [*w['series'], m]}


def test_the_three_gaps_of_the_third_review():
    assert P.gate3418('1491', ['Charles C. Mann'], [('1491', '1')], {'title': 'New Revelations of the Americas Before Columbus'}) == {}
    assert P.gate3418('Catch-22', ['Joseph Heller'], [('Catch-22', '1')], {'title': 'Catch-22 (50th Anniversary Edition)', 'series': []}) == {'title': 'Catch-22 (50th Anniversary Edition)'}
    assert P.gate3418('The Scarlet Pimpernel', ['Baroness Orczy'], [('The Scarlet Pimpernel', '1')], {'authors': [{'name': 'Emma Orczy'}], 'series': []}) == {'authors': [{'name': 'Emma Orczy'}]}
    up = {'title': 'The Will of the Many', 'series': []}; assert P.gate3418('Scion', ['James Islington'], [('Scion', '1')], up) == up


def test_gate_leaves_the_rest():
    up = {'title': 'B', 'series': [{'name': 'S', 'sequence': '2'}]}; assert P.gate3418('A', ['X Y'], [], up) == up
    assert P.gate3418('The Biggest Ideas in the Universe 1', ['Sean Carroll'], [], {'title': 'The Biggest Ideas in the Universe'}) == {'title': 'The Biggest Ideas in the Universe'}
    assert P.gate3418('Catch-22', ['Joseph Heller'], [], {'series': []}) == {'series': []}
    low = {'series': [{'name': 'cole family trilogy', 'sequence': '1'}]}; assert P.gate3418('The Physician', ['Noah Gordon'], [('Cole Family Trilogy', '1')], low) == low   # only another spelling
    assert P.gate3418('Fly, Wild Swans', ['Jung Chang'], [], {'series': [{'name': 'China Duology', 'sequence': '2'}]}) == {'series': [{'name': 'Wild Swans', 'sequence': '2'}]}
    d = [{'name': 'The Book of Dust', 'sequence': '2'}, {'name': 'His Dark Materials', 'sequence': '0.5'}]
    assert P.gate3418('The Secret Commonwealth', ['Philip Pullman'], [('The Book of Dust', '2')], {'series': d}) == {}
    assert P.gate3418('The Rose Field', ['Philip Pullman'], [], {'series': d[1:]}) == {'series': [{'name': 'The Book of Dust', 'sequence': '3'}]}
    assert P.gate3418('The Rose Field', ['Philip Pullman'], [], {'series': d[1:]}, dropped=lambda n: n == 'The Book of Dust') == {'series': d[1:]}
    assert P.gate3418('Catch-22', ['Joseph Heller'], [('Catch-22', '1')], {'series': []}, dropped=lambda n: True) == {'series': []}


def test_a_volume_label_is_no_title():
    s = [{'name': 'The Sandman', 'sequence': '2'}, {'name': 'Percy Jackson', 'sequence': '1'}]
    assert A.title_series_tail("Volume 2: Neil Gaiman's The Sandman", s) != 'Volume 2' and A.title_series_tail("Book One: Rick Riordan's Percy Jackson", s) != 'Book One'


def test_the_gate_lets_an_unchanged_list_pass():
    s = [{'name': 'X', 'sequence': '1'}]; assert P.gate3418('Any', ['X Y'], [('X', '1')], {'series': s}) == {'series': s}   # a stopped merge is finished with the same list


def test_a_timeout_is_no_dead_list(monkeypatch):
    c = {}; ask = []
    def none(h, s, cache): ask.append(s); A.FAILED3414.add((h, s)); return None
    monkeypatch.setattr(A, 'series_members_full', none); assert A.second_list3414('h', 's', c) is None and A.second_list3414('h', 's', c) is None and len(ask) == 2 and not c['dead3414']
    monkeypatch.setattr(A, 'series_members_full', lambda h, s, cache: ask.append(s)); A.second_list3414('h', 's', c); A.second_list3414('h', 's', c); assert len(ask) == 3
    A.FAILED3414.clear()


def test_a_new_drama_gets_its_row_in_the_first_run():
    import test_f2733_graphic_audio_imports as T
    p = [T.page('What Lurks Beneath', au=('Ryan Lockwood',))]; f = lambda s: T.want(T.book('What Lurks Beneath', s, au=('Ryan Lockwood',)), {'title': 'What Lurks Beneath'}, p)
    for s in ([], [('Vault Comics', '')], [('Ryan Lockwood Adaptation', '')], [('Below', '')]): assert f(s)['series'] == [{'name': 'Below', 'sequence': '2'}], s   # the house in the file's series field goes in the same run
    assert 'series' not in f([('Hill Row', '3')])
    for t, n, a in (('What Lurks Beneath [GraphicAudio]', 'What Lurks Beneath', 'Ryan Lockwood'), ("The Wrath of N'Kai (Dramatized Adaptation)", "Wrath of N'kai", 'Josh Reynolds'), ('The Ultimates - Tomorrow Men (Graphic Audio)', 'The Ultimates: Tomorrow Men', 'Michael Jan Friedman'),
                    ('Hellboy and the B.P.R.D.: The Goddess of Manhattan (Dramatized Adaptation)', 'Hellboy and the BPRD: The Goddess Of Manhattan', 'Christopher Golden')):  # the title of the file is not the title of the book
        v = T.want(T.book(t, (), au=(a,)), {'title': n}, [T.page(n, au=(a,))]); w = P.row3418(n, [a]); assert v['series'] == [{'name': w[0], 'sequence': w[1] or None}], t


def test_a_drama_with_the_words_in_front_cut_keeps_its_row():
    import test_f2733_graphic_audio_imports as T
    for file, ser, short in (('Lobster Johnson: The Proteus Club (Dramatized Adaptation)', 'Lobster Johnson', 'The Proteus Club'), ('Lobster Johnson: The Proteus Club', 'Lobster Johnson', 'The Proteus Club'),
                             ('Hellboy and the B.P.R.D.: The Goddess of Manhattan (Dramatized Adaptation)', 'Hellboy and the BPRD', 'The Goddess Of Manhattan'), ('Hellboy and the BPRD: The Goddess of Manhattan', 'Hellboy and the BPRD', 'The Goddess Of Manhattan')):
        v = T.want(T.book(file, (), au=('Christopher Golden',)), {'title': short, 'series': ser}, [T.page(f'{ser}: {short}', au=('Christopher Golden',))]); print(file, v.get('title'), v.get('series'))
        assert v.get('series') == [{'name': 'Hellboy', 'sequence': None}] and v.get('title', file).lower() == f'{ser}: {short}'.lower(), (file, v.get('title'), v.get('series'))
