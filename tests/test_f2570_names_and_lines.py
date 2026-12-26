"""F2570 - F2575: a cut-off title is no series, German names on English books, lines of an edition, Hardcover's field beside Audible's line, one person twice, the original's title behind the label."""
import pytest
import abs_ratings as A, abs_series as Q, ebook_meta as E


@pytest.fixture(autouse=True)
def _own(monkeypatch): monkeypatch.setattr(E, 'A', A)


def wire(monkeypatch):
    sent = []; R = type('R', (), {'status_code': 200, 'text': '', 'json': lambda s: {}, 'raise_for_status': lambda s: None}); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'journal_change', lambda *a, **q: None)
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'patch': lambda s, *a, **k: sent.append(k['json']['metadata']) or R(), 'get': lambda s, *a, **k: R()})()); return sent


def test_f2570_the_beginning_of_the_title():
    f = A.gathered2570; assert f('Ghosts of....', 'Ghosts of Honolulu', 4) and f('The Rise and Fall of', 'The Rise and Fall of the Dinosaurs') and f('The Obesity Code', 'The Obesity Code: Unlocking the Secrets', 1)
    assert not f('Artemis Fowl', 'Artemis Fowl and the Arctic Incident', 8) and not f('The Cat Who...', 'Blue Train') and not f('Firefall', 'Blindsight', 1) and not f('Mort the Meek', "Mort the Meek and the Ravens' Revenge", 3)


def test_f2570_a_whole_name_and_a_first_volume():
    """Review: 'Lock In' #1 is a complete name; 'Threadbare Volume 1' says itself that it is the first of a series."""
    f = A.gathered2570; assert not f('Lock In', 'Lock In', 2) and f('Lock In', 'Lock In', 1) and f('Ghosts of', 'Ghosts of Honolulu') and not f('Threadbare', 'Threadbare Volume 1', 1) and not f('Threadbare', 'Threadbare 1: Stuff', 1) and f('The Obesity Code', 'The Obesity Code', 1)


def test_f2571_german_names():
    f = Q.foreign_name2445; n = 'Die Aufzeichnungen des Malte Laurids Brigge'; assert f(n, 'English', n) and not f(n, 'German', n) and not f(n, 'English', n, [n]) and not f(n, 'English')
    for x in ('Die Trying', 'Das Boot', 'H.I.V.E.', 'The Wheel of Time', 'Von Neumann', 'Rosenholm', 'Die for Me and Die Again'): assert not f(x, 'English', x)


def test_f2572_lines_of_an_edition(monkeypatch):
    r = A.RE_VERSION2572.search
    for x in ("A Storyteller's Version", 'A Modern Translation', 'A New English Version', 'Annotated', 'Abridged in 1 Vol', 'Adapted for Young Readers', 'Annotated and Illustrated', 'Selected and Illustrated by Lisbeth Zwerger', 'Retold for Children'): assert r(x), x
    for x in ('The 2002 Alternate Version', 'An Illustrated History of the Targaryen Dynasty, Volume One', 'The Human Story Retold Through Our Genes', 'Turn Your Life Into Its Best Version', 'A Sleeping Beauty Retelling', 'The Complete Illustrated Edition', 'Dunkle Edition', 'An Illustrated Guide for Singers', 'The Lost Version', 'Lost in Translation', 'A Life in Translation', 'My Own Version', 'Told by Herself'): assert not r(x), x
    sent = wire(monkeypatch); assert A.abs_update('x', 'l_x', 'The Travels', {'subtitle': 'A Modern Translation'}, {'title': 'The Travels'}, 'ebook_fields733') is True and not sent


def test_f2573_two_witnesses(monkeypatch):
    t, s = 'Software Engineering at Google', 'Lessons Learned from Programming Over Time'; it = {'id': 'x', 'path': '/b/ebooks/A/T', 'media': {'metadata': {'title': t, 'language': 'English'}}}; asked = []
    monkeypatch.setattr(A, 'library_nonfiction1103', lambda l: False); monkeypatch.setattr(E, 'full', lambda i: asked.append(i) or 1 / 0); facts = {'id': 1, 't': t, 'su': s}; monkeypatch.setattr(A, 'hc_facts', lambda k: facts)
    assert E.write2436('l', it, [{'title': t, 'subtitle': 'Another Line of the Shop'}], True, {}) is False and E.write2436('l', it, [{'title': t}], True, {}) is False and not asked
    with pytest.raises(ZeroDivisionError): E.write2436('l', it, [{'title': t, 'subtitle': s}], True, {})
    facts['su'] = "A Storyteller's Version"; asked.clear(); assert E.write2436('l', it, [{'title': t, 'subtitle': facts['su']}], True, {}) is False and not asked


def test_f2574_one_person_twice(monkeypatch):
    f = A.one_person2574; assert f(['Francois Voltaire', 'Voltaire']) == ['Voltaire'] == f(['Voltaire', 'Francois Voltaire']) and f(['Diana Cooper', 'Cooper', 'Voltaire']) == ['Diana Cooper', 'Voltaire'] and f(['Francois Voltaire']) == ['Voltaire'] and f(['Voltaire']) == ['Voltaire'] and f(['Terry Pratchett', 'Neil Gaiman']) == ['Terry Pratchett', 'Neil Gaiman'] and f(['Robin Hobb', 'Megan Lindholm', 'Homer']) == ['Robin Hobb', 'Megan Lindholm', 'Homer']
    sent = wire(monkeypatch); assert A.abs_update('x', 'l_x', 'Candide', {'authors': [{'name': 'Francois Voltaire'}, {'name': 'Voltaire'}]}, {'title': 'Candide', 'authors': [{'name': 'Voltaire'}]}, 'ebook_fields733') is True and not sent


def test_f2575_label_and_original():
    f = A.original_label2575; s = [{'name': 'Das Reich der sieben Höfe', 'sequence': '4'}]; t = 'Das Reich der sieben Höfe – Teil 4: A Court of Frost and Starlight'
    assert f(t, s, None, 'German') and f(t, s, 'A Court of Frost and Starlight', 'English') and not f(t, s, None, 'English') and not f('Das Reich der sieben Höfe 4: Sam & Ashley', s, None, 'German') and not f(t.replace('4', '5'), s, None, 'German')
    assert A._new_subtitle450('Jinn - The Complete Series', [], [], 'english', title='Magic Makes the Man') == '' and A._new_subtitle450('Secret Agents of Fortune', [], [], 'english', title='Ghosts') == 'Secret Agents of Fortune'


@pytest.mark.parametrize('tags,n', [([], 1), (['lock_authors'], 0)])
def test_f2574_what_the_file_brought(monkeypatch, tags, n):
    au = ['Francois Voltaire', 'Voltaire']; it = {'id': 'x', 'path': '/b/ebooks/V/Candide', 'media': {'metadata': {'title': 'Candide', 'authorName': ', '.join(au), 'language': 'English'}}}; out = []
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': 'Candide', 'authors': [{'name': a} for a in au], 'series': []}, 'tags': tags}}); monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, em, src, **kw: out.append((up, src)) or True)
    E.names_pass2445([('l', it)], False, {}); assert out == [({'authors': [{'name': 'Voltaire'}]}, 'one_person2574')] * n


def test_f2576_a_single_issue(monkeypatch):
    monkeypatch.setattr(A, 'hc_other849', lambda *a, **k: ''); b = lambda t: {'id': 5, 'title': t, 'contributions': [{'author': {'name': 'Kurtis J. Wiebe'}}]}
    f = lambda t, h, pure=True: A.hc_acceptable([t], ['Kurtis J. Wiebe'], b(h), 0.6, (), (), pure)[2]; assert 'F2576' in f('Rat Queens, Vol. 1', 'Rat Queens (2013) #1') and 'F2576' in f('Die, Vol. 2', 'Die #2')
    assert 'F2576' not in str(f('Rat Queens, Vol. 1', 'Rat Queens, Vol. 1: Sass & Sorcery')) and 'F2576' not in str(f('Rat Queens #1', 'Rat Queens (2013) #1')) and 'F2576' not in str(f('Rat Queens, Vol. 1', 'Rat Queens (2013) #1', False))


def test_f2577_the_label_behind_the_series():
    import series_places as SP
    assert SP.labelled2577('Over the Garden Wall (Collection)', 'Over The Garden Wall') and not SP.labelled2577('Over the Garden Wall', 'Over the Garden Wall') and not SP.labelled2577('Dune Universe (Publication Order)', 'Dune')


def test_f2578_the_author_is_no_narrator(monkeypatch):
    import audio_rules as R, author_sources as AS, spoken_narrators as SN
    st = 'Robert Louis Stevenson'; heard = {}; hc = []; monkeypatch.setattr(AS, 'births2447', lambda: {'robertlouisstevenson': 1850, 'neilgaiman': 1960}); monkeypatch.setattr(SN, 'read', lambda a: heard); monkeypatch.setattr(SN, 'SET', {}); monkeypatch.setattr(R, 'hc2578', lambda *a: hc)
    monkeypatch.setattr(A, 'READ1471', {}); f = lambda n, au, md=None, aud=(): R.no_reader2578(A, 'l_x', 'x', [n], [au], md or {}, aud)
    assert f('Robert Lous Stevensob', st) == ['Robert Lous Stevensob'] and f(st, st) == [st] and f('Neil Gaimna', 'Neil Gaiman') == ['Neil Gaimna']
    assert not f('Neil Gaiman', 'Neil Gaiman') and not f('Stephen Lang', 'Stephen King') and not f('Steven King', 'Stephen King') and not f('Lawrence Krauss', 'Lawrence M. Krauss') and not f('Frederick Davidson', st)
    assert not f('Neil Gaimna', 'Neil Gaiman', aud=['Neil Gaiman']) and not f('Neil Gaimna', 'Neil Gaiman', {'asin': 'B0'}) and f('Jane Austen', 'Jane Austen', {'publishedYear': '1813'}) == ['Jane Austen']
    hc.append({'contribution': 'Narrator', 'author': {'name': 'Neil Gaiman'}}); assert not f('Neil Gaimna', 'Neil Gaiman'); hc.clear()
    heard['x'] = {'intro': 'Coraline, written and read by Neil Gaiman.', 'credits': '', 'heard': ['Neil Gaiman']}; assert not f('Neil Gaimna', 'Neil Gaiman'); heard.clear(); A.READ1471[A.name_key('Neil Gaimna')] = 2; assert not f('Neil Gaimna', 'Neil Gaiman')


def test_f2578_the_folder_does_not_bring_him_back(monkeypatch):
    import audio_rules as R, author_sources as AS, spoken_narrators as SN
    monkeypatch.setattr(AS, 'births2447', lambda: {}); monkeypatch.setattr(SN, 'read', lambda a: {}); monkeypatch.setattr(SN, 'SET', {}); monkeypatch.setattr(R, 'hc2578', lambda *a: []); monkeypatch.setattr(A, 'READ1471', {})
    it = {'id': 'x', 'relPath': 'Robert Louis Stevenson/Catriona {Robert Lous Stevensob}', 'path': '/b/Robert Louis Stevenson/Catriona {Robert Lous Stevensob}', 'media': {'metadata': {}}}
    md = lambda n: {'title': 'Catriona', 'authors': [{'name': 'Robert Louis Stevenson'}], 'narrators': n, 'series': []}
    assert R.narrators(R.Book(A, 'l', it, md(['Robert Lous Stevensob']), []))[0] == {'narrators': []} and R.narrators(R.Book(A, 'l', it, md([]), [])) is None
    sent = wire(monkeypatch); monkeypatch.setattr(A, 'held1430', lambda *a: False); A.folder_reader1432('x', 'l_x', 'Catriona', it, md([]), []); assert not sent
    it2 = {**it, 'relPath': 'Robert Louis Stevenson/Catriona {Frederick Davidson}'}; A.folder_reader1432('x', 'l_x', 'Catriona', it2, md([]), []); assert sent and sent[0]['narrators'] == ['Frederick Davidson']


@pytest.mark.parametrize('dry', [True, False])
@pytest.mark.parametrize('new,authors,narr,folder,want', [(True, 'Robert Louis Stevenson', 'Robert Lous Stevensob', 'Robert Lous Stevensob', []), (True, 'Robert Louis Stevenson', 'Robert Lous Stevensob', 'Frederick Davidson', ['Frederick Davidson']),
                                                          (True, 'Neil Gaiman', 'Neil Gaiman', 'Neil Gaiman', None), (True, 'Robert Louis Stevenson', 'Frederick Davidson', 'Frederick Davidson', None), (False, 'Robert Louis Stevenson', 'Robert Lous Stevensob', 'Robert Lous Stevensob', None)])
def test_f2578_a_first_import(monkeypatch, dry, new, authors, narr, folder, want):
    """Review: through the real book step (process_queue): the field is emptied, the folder's same name does not come back, another one in the folder does; a self-reader and a real reader stay, an older book is not the book step's."""
    import author_sources as AS, test_f1430_people as P
    monkeypatch.setattr(AS, 'births2447', lambda: {'robertlouisstevenson': 1850, 'neilgaiman': 1960}); monkeypatch.setattr(A, 'READ1471', {}); now = [None]; real = A.abs_update
    def up(i, k, t, u, old, src, *a, **kw):
        r = real(i, k, t, u, old, src, *a, **kw)
        if 'narrators' in (u or {}): now[0] = list(u['narrators'])
        return r
    monkeypatch.setattr(A, 'abs_update', up); P.book(monkeypatch, [authors], [narr], f'{authors}/Catriona {{{folder}}}', 'Catriona', new=new, dry=dry); assert now[0] == want


@pytest.mark.parametrize('source', ['file_narrator873', 'first_people1430', 'proven_edition1250', 'main_fields924', 'folder_narrator'])
def test_f2579_one_question_for_every_writer(monkeypatch, source):
    """'Catriona' in run 20261226-223230: audio_rules1570 took the misspelt author away at 22:33, file_narrator873 wrote him back at 22:40."""
    import audio_rules as R, author_sources as AS, spoken_narrators as SN
    monkeypatch.setattr(AS, 'births2447', lambda: {}); monkeypatch.setattr(SN, 'read', lambda a: {}); monkeypatch.setattr(SN, 'SET', {}); monkeypatch.setattr(R, 'hc2578', lambda *a: []); monkeypatch.setattr(A, 'READ1471', {}); monkeypatch.setattr(A, 'SOURCE_STATE', {})
    md = {'title': 'Catriona', 'authors': [{'name': 'Robert Louis Stevenson'}], 'narrators': [], 'series': []}; bad = 'Robert Lous Stevensob'
    sent = wire(monkeypatch); assert A.abs_update('x', 'l_x', 'Catriona', {'narrators': [bad]}, md, source) and not sent
    A.abs_update('x', 'l_x', 'Catriona', {'narrators': [bad, 'Frederick Davidson']}, md, source); assert sent[-1]['narrators'] == ['Frederick Davidson']
    A.abs_update('x', 'l_x', 'Catriona', {'narrators': [bad]}, md, 'manual'); assert sent[-1]['narrators'] == [bad]   # what you type stays
    A.abs_update('x', 'l_x', 'Coraline', {'narrators': ['Neil Gaiman']}, {**md, 'authors': [{'name': 'Neil Gaiman'}]}, source); assert sent[-1]['narrators'] == ['Neil Gaiman']


def test_f2579_both_steps_twice(monkeypatch):
    import audio_rules as R, author_sources as AS, ebook_meta as E, spoken_narrators as SN
    monkeypatch.setattr(AS, 'births2447', lambda: {}); monkeypatch.setattr(SN, 'read', lambda a: {}); monkeypatch.setattr(SN, 'SET', {}); monkeypatch.setattr(R, 'hc2578', lambda *a: []); monkeypatch.setattr(A, 'READ1471', {}); monkeypatch.setattr(A, 'SOURCE_STATE', {}); monkeypatch.setattr(E, 'A', A)
    def book(i, author, narr, name):
        f = f'{author}/{name} {{{narr}}}'; return {'id': i, 'relPath': f, 'path': '/b/' + f, 'media': {'metadata': {'title': name, 'authors': [{'name': author}], 'authorName': author, 'narrators': [narr], 'series': []}, 'tags': [], 'audioFiles': [{'metadata': {'filename': f'{name} {{{narr}}}.m4b'}}]}}
    its = [book('x', 'Robert Louis Stevenson', 'Robert Lous Stevensob', 'Catriona'), book('y', 'Robert Louis Stevenson', 'Frederick Davidson', 'Kidnapped')]; its[1]['media']['metadata']['narrators'] = []
    monkeypatch.setattr(E, 'full', lambda i: next(z for z in its if z['id'] == i)); log = []
    def put(it, k, up, src, what): it['media']['metadata'].update(up); log.append((it['id'], src))
    for _ in range(2):
        for it in its:
            if it['id'] == 'x' and (r := R.narrators(R.Book(A, 'l', it, it['media']['metadata'], []))): put(it, 'l_x', r[0], 'audio_rules1570', '')
        E.file_narrators873([('l', z) for z in its], put)
    assert log == [('x', 'audio_rules1570'), ('y', 'file_narrator873')] and its[0]['media']['metadata']['narrators'] == [] and its[1]['media']['metadata']['narrators'] == ['Frederick Davidson']


def test_f2579_the_line_names_the_running_step(monkeypatch):
    import pulse as PU
    monkeypatch.setattr(PU, '_S', {**PU._S, 'at': 'Empty entries', 'since': 0.0, 'loops': [], 'step': '', 'step_since': 0.0}); assert 'Empty entries: still at work' in PU.line(5.0)
    monkeypatch.setitem(PU.STEPS, ('test_f2570_names_and_lines', 'test_f2579_the_line_names_the_running_step'), 'Series'); assert PU.line(9.0) == '   ⏳ Series: still at work (0:00 min)' and PU.line(79.0) == '   ⏳ Series: still at work (1:10 min)'
    import importlib
    for m, f in PU.STEPS:
        if not m.startswith('test_'): assert callable(getattr(importlib.import_module(m), f)), (m, f)
