"""F3587 - F3590: the franchise in the file's title, one row under a reader's or owner's name, a folder of several volumes, the audiobooks before the first series task."""
import collections, pytest
import abs_ratings as A, ebook_meta as E, first_proofs as FP, first_run as FR


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E, 'LABEL3587', {}); monkeypatch.setattr(A, 'journal_last', lambda k, f: None)


def test_f3587_the_label_of_the_file(monkeypatch):
    j = {'e_1': ('Resistance Reborn (Star Wars)', 'Resistance Reborn'), 'e_2': ('Star Wars', 'Tales of Light and Life'), 'e_3': ('Dune (Star Wars)', 'Other'), 'e_4': ('Dune', 'Dune')}
    monkeypatch.setattr(A, 'journal_last', lambda k, f: dict(zip(('old', 'new'), j[k])) if k in j else None)
    assert E.label3587('e_1', 'Resistance Reborn') == 'Resistance Reborn (Star Wars)' and E.label3587('e_2', 'Tales of Light and Life') == 'Star Wars: Tales of Light and Life'
    assert not E.label3587('e_1', 'Another') and not E.label3587('e_3', 'Dune') and not E.label3587('e_4', 'Dune') and not E.label3587('e_5', 'X')
    E.LABEL3587['e_5'] = ('Star Wars: Bloodline', 'Bloodline'); assert E.label3587('e_5', 'Bloodline') == 'Star Wars: Bloodline'


def test_f3587_the_umbrella_comes(monkeypatch):
    got = {}; monkeypatch.setattr(E, 'give_series883', lambda k, it, ser, *a: got.update({k: ser[0][0]}) or True); monkeypatch.setattr(E, 'twins883', lambda *a: {}); monkeypatch.setattr(A, 'hc_facts', lambda k: {})
    it = lambda i, t, y, s='': ('e', {'id': i, 'path': '/data/media/books/ebooks/R/' + t, 'media': {'metadata': {'title': t, 'publishedYear': y, 'seriesName': s, 'genres': ['Science Fiction'], 'description': 'War.'}}})
    E.LABEL3587.update({'e_1': ('Resistance Reborn (Star Wars)', 'Resistance Reborn'), 'e_2': ('Old One (Star Wars)', 'Old One'), 'e_3': ('Has One (Star Wars)', 'Has One')})
    E.umbrella_pass884([it('1', 'Resistance Reborn', '2019'), it('2', 'Old One', '2005'), it('3', 'Has One', '2019', 'Mine #1'), it('4', 'Plain', '2019')], [], False, collections.Counter())
    assert got == {'e_1': 'Star Wars'}   # before 2015 it may be Legends: nobody has said so


def test_f3588_one_row_under_two_names():
    assert FP.same_row3588('Harry Potter - Gesprochen von Rufus Beck', 'Harry Potter') == 'recording' == FP.same_row3588('Harry Potter (Narrated by Stephen Fry)', 'Harry Potter')
    assert FP.same_row3588("R.A. Salvatore's War of the Spider Queen", 'The War of the Spider Queen') == 'owner' and not FP.same_row3588('Black Ocean: Mercy for Hire', 'Black Ocean') and not FP.same_row3588('Mort', 'Mort')


def named(fs, ser, hc):
    key = lambda n: [w for w in FR._w(str(n)) if w not in FR._ART and w not in ('series', 'saga', 'reihe')]
    r = {'k': 'e_1', 'w': 1, 'fresh': True, 'hc': hc, 'no': '4', 'fs': fs, 'au': {'x'}, 'ser': ser, 'raw': False}; other = {'k': 'a_2', 'raw': False, 'au': {'x'}, 'ser': [(fs, '5')]}
    return FP.folder_named1860(r, ser, {fs.lower(): {2: [(other, '5')]}}, key, lambda n: False, lambda *a: False, lambda u, h: ({3, 4, 5, 6}, set()))


def test_f3588_the_folders_row_is_no_second_one():
    assert named('Harry Potter - Gesprochen von Rufus Beck', [('Harry Potter', '4')], ['harry potter', 4.0]) is None
    assert named("R.A. Salvatore's War of the Spider Queen", [('The War of the Spider Queen', '4')], ['war of the spider queen', 4.0])[0] == [("R.A. Salvatore's War of the Spider Queen", '4')]
    assert named('Pern', [('Pern Pass 3', '1')], ['pern', 4.0])[0][-1] == ('Pern', '4')   # another row stays another row


@pytest.mark.parametrize('folder, seq, want', [('01-02 - The Jungle Book I & II', '', '1-2'), ('01-02 - The Jungle Book I & II', '1', '1-2'), ('01 - The Jungle Books', '', None), ('01-02 - X', '7', None)])
def test_f3589_a_folder_of_several_volumes(folder, seq, want):
    sp = E.folder_span3589({'path': '/data/media/books/ebooks/K/The Jungle Books/' + folder}); new, why = E.series_fix732('The Jungle Books', ['K'], [('The Jungle Books', seq)], {}, {}, folder='The Jungle Books', span=sp)
    assert (new == [('The Jungle Books', want)] if want else new in ([], None))


def test_f3590_the_audiobooks_are_known_before_the_first_task(monkeypatch):
    calls = []; monkeypatch.setattr(E, '_PATH766', {}); monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(A, 'LIBRARY_IDS', ['a']); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['e'])
    it = lambda i, p: {'id': i, 'path': p, 'media': {'metadata': {'title': 'Tide', 'authorName': 'Q'}}}
    monkeypatch.setattr(E, 'items', lambda l: calls.append(l) or [it(l + '1', f'/data/media/books/{"audio" if l == "a" else "e"}books/Q/Tide')])
    E.audio_known3590(A); assert E._PATH766 == {'e1': '/data/media/books/ebooks/Q/Tide'} and E._AUDIO_BY750; E.audio_known3590(A); assert sorted(calls) == ['a', 'e']
    src = open(A.__file__, encoding='utf-8').read(); assert src.index('audio_known3590(sys.modules') < src.index('eb_res_ = abs_series.run(')


def test_f3582_review_another_volume_is_no_twin(monkeypatch):
    monkeypatch.setattr(A, 'LIBRARY_IDS', ['AU']); monkeypatch.setattr(A, 'RESULTS', {'AU_t': {'status': 'ok'}}); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: frozenset())
    tw = {'id': 't', 'path': '/x/audiobooks/Ada Quill/Inn/01 - Inn', 'media': {'metadata': {'title': 'The Inn', 'authorName': 'Ada Quill', 'language': 'English', 'seriesName': 'The Inn #1'}}}
    monkeypatch.setattr(E, '_AUDIO_BY750', E.audio_index1092({tw['path']: ('AU', tw)})); go = lambda t: E.audio_without3582({'id': '8', 'lib': 'EB', 'title': t, 'language': 'English', 'authors': ['Ada Quill'], 'series': []}, 'Inn (Web)')
    monkeypatch.setattr(E, '_PATH766', {'8': '/x/ebooks/Ada Quill/Inn/08 - Inn'}); assert not go('The Inn: Volume 8') and go('The Inn')


def test_f3583_review_an_older_ebook_keeps_its_own(monkeypatch):
    import datetime, test_f972_hc_subtitle as T, main_fields as MF
    j = {('La_a1', 'subtitle'): {'source': 'main_fields924', 'old': 'Tercera Muchacha', 'new': '', 'ts': '2026-12-31T10:00:00+00:00'}}
    run, md = T.lib(monkeypatch, {**T.TG, 'a1': (*T.TG['a1'][:3], '', T.TG['a1'][4])}, j); real = MF.run
    def dated(A_, E_, eb, au, *a, **k):
        for _, it in eb: it['addedAt'] = datetime.datetime.fromisoformat('2026-12-31T09:00:00+00:00').timestamp() * 1000
        return real(A_, E_, eb, au, *a, **k)
    monkeypatch.setattr(MF, 'run', dated); assert run() == [] and md['e1']['subtitle'] == 'Tercera Muchacha'


def test_f3589_the_range_only_when_nobody_counts_otherwise():
    it = lambda f: {'path': '/data/media/books/ebooks/K/The Jungle Books/' + f}; J = 'The Jungle Books'; g = lambda tws=None, unsure=False, f='01-02 - X': E.span_free3589(it(f), tws, unsure)
    assert g() == g([(J, '')]) == g([(J, '1-2')]) == g([('Other', '5')]) == '1-2' and g([(J, '1')]) == g([(J, '2')]) == g(None, True) == g(f='1984-1985 - X') == g(f='2001-2010 - X') == g(f='24-7 - X') == ''


def test_f3587_a_hyphen_inside_a_word_is_no_label():
    f = lambda raw, t: (E.LABEL3587.update(e_9=(raw, t)), E.label3587('e_9', t))[1]
    assert f('Star Wars-Inspired Recipes: Galaxy Food', 'Galaxy Food') == '' and f('Star Wars - Bloodline', 'Bloodline') and f('Star Wars Legends: Old One', 'Old One')
