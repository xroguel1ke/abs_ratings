"""F3310 - F3319: the faults of control set 17 (2026-12-28)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, abs_series as S, ebook_meta as E, final_check as F, first_kinds as FK
E.A = A


def src(by, t, ser=(), sub='', au=('Some One',)): return {'by': by, 't': t, 'sub': sub, 'au': list(au), 'ser': list(ser)}
def ask(t='', ser=(), out=(), raw=None, folder=None, sub='', au=('Some One',), lang='english', closed=(), **x):
    b = F.Book(key='l_i', lang=lang, t=t, sub=sub, au=list(au), ser=list(ser), out=list(out), folder=folder or {}, raw={'title': t, 'subtitle': sub, 'authors': list(au), 'series': list(ser), **(raw or {})}, **x)
    done, _ = F.look(b, closed); again, _ = F.look(b, closed); assert not again; return {f: v for _, f, _, v, _ in done}


# ---------------------------------------------------------------- F3310
def hc(title, series=None, pos=1, alts=(), who='Marc-Uwe Kling'):
    return {'id': 534246, 'title': title, 'alternative_titles': list(alts), 'author_names': [who], 'contributions': [{'author': {'name': who}}], 'ratings_count': 135, **({'featured_series': {'position': pos, 'series': {'name': series}}} if series else {})}


@pytest.fixture
def german(monkeypatch): monkeypatch.setattr(A, 'HC_CTX', {'lang': 'German'})


Q = ['QualityLand (QualityLand 1)', 'QualityLand']
def test_alternative_title_and_another_german_series(german):
    k = hc('The Kangaroo Chronicles', 'Die Känguru-Werke', alts=['QualityLand (QualityLand 1)', 'Die Känguru-Chroniken'])
    ok, _, why = A.hc_acceptable(Q, ['Marc-Uwe Kling'], k, 0.85, [('QualityLand', '1')], pure=True); assert not ok and 'F3310' in why
    assert not A.hc_acceptable(Q, ['Marc-Uwe Kling'], k, 0.85, [], pure=True)[0]  # the label in the title names the row, too


@pytest.mark.parametrize('ours, rows, book', [
    (['Die Känguru-Chroniken'], [('Die Känguru-Chroniken', '1')], hc('The Kangaroo Chronicles', 'Die Känguru-Werke', alts=['Die Känguru-Chroniken'])),  # the same word
    (['Die Gefährten'], [('Herr der Ringe', '1')], hc('The Fellowship of the Ring', 'The Lord of the Rings', alts=['Die Gefährten'])),
    (['Der Augenjäger'], [('Alexander Zorbach & Alina Gregoriev', '2')], hc('The Eye Hunter', 'The Eye Collector', 2, alts=['Der Augenjäger'])),
    (['Die Verwandlung'], [], hc('The Metamorphosis', alts=['Die Verwandlung'])),
    (['QualityLand'], [('QualityLand', '1')], hc('QualityLand', 'Die Känguru-Welt')),  # its own title fits
])
def test_translations_keep_their_record(german, ours, rows, book): assert A.other_row3310(ours, book, rows, (), True, 0.85, A.hc_series_check(book, rows)) == ''


# ---------------------------------------------------------------- F3311
def roles(books, known=()):
    calls = []; ctx = {'abs_update': lambda i, k, t, up, old, src_, **kw: calls.append((i, [a['name'] for a in up['authors']])) or True, 'dry_run': False}
    S.remove_role_credits(ctx, [{'id': str(n), 'lib': 'L', 'title': f'T{n}', 'authors': a, 'tags': set(), 'added': 0} for n, a in enumerate(books)], known); return calls


def test_other_proves_nothing():
    assert roles([['Eva Jung', 'Tobias Schier', 'Tobias Schuffenhauer — Other', 'Tobias Schier — Other']]) == [('0', ['Eva Jung', 'Tobias Schier'])]
    assert roles([['Eva Jung', 'You Shiina', 'You Shiina - illustrator']]) == [('0', ['Eva Jung'])]
    assert roles([['Eva Jung', 'You Shiina'], ['A B', 'You Shiina - translator']]) == [('0', ['Eva Jung']), ('1', ['A B'])]


# ---------------------------------------------------------------- F3316
@pytest.mark.parametrize('cur, hy, eys, want', [
    ('2021', 1927, [1927], '1927'), ('2019', 1875, [1865] * 2 + [1874] * 22 + [1875] * 20 + [1900] * 4 + [1933], '1875'), ('2021', None, [501] * 60, ''),
    ('2011', 1937, [1937] + [1954] * 59, None),       # The Fellowship of the Ring: its own year is one wrong edition
    ('2016', 1900, [1900, 1901, 1901, 1901, 2017], None), ('2021', 1900, [1900], None), ('2021', 2004, [2004], None), ('1998', 1998, [1930] * 31, None),
    ('1955', 1955, [1955] * 60, None), ('2018', 1911, [2007], None), ('', 1927, [1927], None), ('2024', 24, [24, 2024], None), ('1984', 1923, [1923, 1923, 1926, 1932, 1984], None),
])
def test_year_of_a_reprint(cur, hy, eys, want): assert FK.old_work3316(cur, hy, eys) == want


def test_reprint_waits_for_better_proof(monkeypatch):
    m = {'title': 'Juden auf Wanderschaft', 'publishedYear': '2021'}; monkeypatch.setattr(A, 'HC_CACHE', {'l_1': {'id': 1, 'y': 1927, 'ey': [1927]}}); kept = {}
    monkeypatch.setattr(A.YS, 'cached', lambda k: kept); monkeypatch.setattr(A, 'journal_last', lambda k, f: None); monkeypatch.setattr(A, 'imprint_year1107', lambda *a, **k: None); monkeypatch.setattr(A, 'origin_year851', lambda *a, **k: None)
    import author_sources as AS
    born = lambda **d: monkeypatch.setattr(AS, 'births2447', lambda: d)
    born(); assert E.reprint_year3316('l_1', m) is None                       # one edition, nobody knows the author: it can be a reprint itself
    m['authorName'] = 'Joseph Roth'; born(josephroth=1813); assert E.reprint_year3316('l_1', m) is None   # 'Das Rheingold' 1907
    born(josephroth=1894); assert E.reprint_year3316('l_1', m) == ('1927',)
    kept.update(ol={'y': 2021}); assert E.reprint_year3316('l_1', m) is None
    kept.clear(); monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': 'year_wikidata'}); assert E.reprint_year3316('l_1', m) is None


# ---------------------------------------------------------------- the final check
PD = 'The Princess Diaries, Volume III: Princess in Love'
@pytest.mark.parametrize('book, want', [
    (dict(t='In the Hall of the Dragon King (2 of 2)', sub='Hall Dragon King'), {'subtitle': ''}),
    (dict(t='Scale', sub='The Universal Laws'), {}), (dict(t='Dune', sub='Dune'), {}),
    (dict(t='Princess Irene and Curdie', raw={'series': [('Princess Irene and Curdie', '1')]}, folder={'t': 'The Princess and the Goblin, with eBook', 'no': '01', 'ser': 'Princess Irene and Curdie'}, ebook=True), {'title': 'The Princess and the Goblin', 'series': [('Princess Irene and Curdie', '1')]}),
    (dict(t='Princess Irene and Curdie', raw={'series': []}, folder={'t': 'The Princess and the Goblin', 'no': '01', 'ser': 'Princess Irene and Curdie'}, ebook=True), {}),  # the file named no row: nothing is there to go by
    (dict(t='Rich Dad, with eBook'), {'title': 'Rich Dad'}), (dict(t='Fun with eBooks'), {}), (dict(t='Fun with eBook'), {}),
    (dict(t=PD, ser=[('The Princess Diaries', '3')], out=[src('hardcover', 'Princess in Love', [('The Princess Diaries', '3')]), src('audible', PD)]), {'title': 'Princess in Love'}),
    (dict(t=PD, ser=[('The Princess Diaries', '3')], out=[src('audible', PD)]), {}), (dict(t=PD, ser=[('The Princess Diaries', '4')], out=[src('hardcover', 'Princess in Love')]), {}),
    (dict(t='Spice and Wolf, Vol. 24: Spring Log VII', ser=[('Spice and Wolf', '24')], out=[src('hardcover', 'Spice and Wolf (Light Novel), Vol. 24: Spring Log VII')]), {}),
    (dict(t='H.P. Lovecraft', au=['H. P. Lovecraft'], out=[src('hardcover', 'H.P. Lovecraft: The Complete Fiction')]), {'subtitle': 'The Complete Fiction'}),
    (dict(t='H.P. Lovecraft', au=['Michel Houellebecq'], out=[src('hardcover', 'H.P. Lovecraft: Against the World')]), {}),
    (dict(t='Greentown', sub="Murder and Mystery in Greenwich, America's Wealthiest Communiity", out=[src('hardcover', 'Greentown', sub="Murder and Mystery in Greenwich, America's Wealthiest Community")]), {'subtitle': "Murder and Mystery in Greenwich, America's Wealthiest Community"}),
    (dict(t='A', sub='The Traveller of Time', out=[src('hardcover', 'A', sub='The Traveler of Time')]), {}), (dict(t='A', sub='Skiing for All', out=[src('hardcover', 'A', sub='Skiing for All')]), {}),
    (dict(t='Stars, Steel, Sin: THE COMPLETE SERIES'), {'title': 'Stars, Steel, Sin: The Complete Series'}), (dict(t='Artemis: NASA ROCKETS'), {}), (dict(t='BUYMORT: THE COMPLETE SERIES'), {}),
])
def test_final_questions(book, want): assert ask(**book) == want


def test_your_values_stay(): assert ask(t='Rich Dad, with eBook', closed=('title',)) == {}


def test_the_hardcover_step_does_not_write_it(): assert A.sub_repeats667('hall Dragon King', 'In the Hall of the Dragon King (2 of 2)') and not A.sub_repeats667('The Dragon King Returns', 'In the Hall of the Dragon King')


# F3320 ('What the Puck'): the catalogue's line leaves the question mark out, the publisher's page and Audible have it
def test_the_mark_at_the_end():
    import graphic_audio as G
    page = lambda t: {'pages': [{'title': t}], 'aud': []}
    assert G.own_writing2735('What the Puck', page('What the Puck?')) == 'What the Puck?' and G.own_writing2735('What the Puck?', page('What the Puck')) == 'What the Puck?'
    assert G.own_writing2735('What the Puck', {'pages': [], 'aud': [{'title': 'What the Puck? [Dramatized Adaptation]'}]}) == 'What the Puck?'
    assert G.own_writing2735('Alethea', page('Another Title?')) == 'Alethea'


# F3321 ('Chaos Rising'): Open Library calls the number 'Star Wars' of the same author; the world's name is no other book. A row's whole name can be the first volume
@pytest.mark.parametrize('owner, series, author, want', [
    (['Star Wars', ['Timothy Zahn', 'Albert Agut Iglesias']], 'Star Wars, Star Wars: The Ascendancy Trilogy #1', 'Timothy Zahn', True),
    (['Star Wars', ['George Lucas']], 'Star Wars: The Ascendancy Trilogy #1', 'Timothy Zahn', False), (['Star Wars', []], 'Star Wars: The Ascendancy Trilogy #1', 'Timothy Zahn', False),
    (['Reckless', ['Cornelia Funke']], 'Reckless #2', 'Cornelia Funke', False), (['', [], 1, ''], 'Star Wars: X #1', 'Timothy Zahn', False), ([''], '', '', False),
    (['Brotherhood', ['Mike Chen']], 'Star Wars: X #1', 'Mike Chen', False),
])
def test_the_worlds_name_is_no_other_book(owner, series, author, want):
    import ebook_meta as E, recording_isbns as R
    assert R.world_title3321(E, owner, {'title': 'Chaos Rising', 'seriesName': series, 'authorName': author}) is want


def test_a_new_book_has_the_language_of_audible(monkeypatch):
    k = hc('The Kangaroo Chronicles', 'Die Känguru-Werke', alts=['QualityLand (QualityLand 1)']); seen = []
    monkeypatch.setattr(A, '_hardcover_lookup', lambda *a: seen.append(A.other_row3310(Q, k, [('QualityLand', '1')], (), True)) or None); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True)
    for lang, aud in ((None, 'german'), ('German', None), (None, None), ('English', 'german')): A.get_hardcover_data('l_x', Q, ['Marc-Uwe Kling'], None, None, abs_series=[('QualityLand', '1')], lang=lang, lang3310=aud)
    assert [bool(x) for x in seen] == [True, True, False, False]


def test_a_piece_of_the_title_is_judged_elsewhere():
    assert not F.title_words3312('Sagen und die Mythen', 'Brasilien: Sagen und die Mythen') and F.title_words3312('hall Dragon King', 'In the Hall of the Dragon King')


def test_volume_one_called_like_the_words_in_front():
    import ebook_meta as E, recording_isbns as R
    m, own = {'title': 'Plague Lamp', 'seriesName': 'Dark Harbour: Lantern World #2', 'authorName': 'Ada Quill'}, ['Dark Harbour', ['Ada Quill']]
    assert R.world_title3321(E, own, m) and not R.world_title3321(E, own, m, [('Dark Harbour', 'Ada Quill')]) and R.world_title3321(E, own, m, [('Dark Harbour', 'Bo Reed'), ('Plague Lamp', 'Ada Quill'), (None, None)])


def test_a_light_novel_keeps_its_label():
    b = dict(t=PD, ser=[('The Princess Diaries', '3')], out=[src('hardcover', 'Princess in Love')])
    assert ask(**b) == {'title': 'Princess in Love'} and ask(**b, genres=['Fantasy', 'Light Novel']) == {}
