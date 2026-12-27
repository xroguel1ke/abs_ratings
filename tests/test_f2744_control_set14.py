"""F2744 - F2749, F2751: the faults of control set 14 (titles and rows of the final check, 'The' inside a title)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, abs_series as S, ebook_meta as E, final_check as F
E.A = A
GP, RACE, NY = 'The Green Princess Trilogy', 'Race and Ethnicity in the American West', 'New York Trilogy'
BASS, UCHIDA = 'The Life and Legend of Frontier Marshal Bass Reeves', 'Citizen 13559 Mirror Lake Internment Camp, California'
WORKS = 'Stadt aus Glas / Schlagschatten / Hinter verschlossenen Türen'
MEM, HABITS = 'Remembering, Forgetting, and the Science of False Memory', 'An Easy & Proven Way to Build Good Habits & Break Bad Ones'


def src(by, t, ser=(), sub='', au=('Some One',)): return {'by': by, 't': t, 'sub': sub, 'au': list(au), 'ser': list(ser)}
def ask(t='', ser=(), out=(), raw=None, folder=None, sub='', au=('Some One',), lang='english', **x):
    b = F.Book(key='l_i', lang=lang, t=t, sub=sub, au=list(au), ser=list(ser), out=list(out), folder=folder or {}, raw={'title': t, 'subtitle': sub, 'authors': list(au), 'series': list(ser), **(raw or {})}, **x)
    done, doubt = F.look(b); return {f: v for _, f, _, v, _ in done}, {r for r, *_ in done}


GOOD = [
    (dict(t=GP, ser=[(GP, '2')], out=[src('audible', GP, [(GP, '2')], 'Fallow, Book 2')], folder={'t': GP, 'no': '02', 'ser': GP}), 'F2660', {'title': 'Fallow'}),
    (dict(t=f'Black Gun, Silver Star: {BASS}', ser=[(RACE, '1')], out=[src('audible', f'Black Gun, Silver Star: {BASS}', sub=f'{RACE} Series #1'), src('hardcover', 'Black Gun, Silver Star', sub=BASS)]), 'F2662', {'title': 'Black Gun, Silver Star', 'subtitle': BASS}),
    (dict(t="Joe DiMaggio: The Hero's Life", out=[src('audible', "Joe DiMaggio: The Hero's Life", sub='The Heros Life')], genres=['Biographies & Memoirs']), 'F2662', {'title': 'Joe DiMaggio', 'subtitle': "The Hero's Life"}),
    (dict(t='Money: Who Has How Much and Why', out=[src('audible', 'Money: Who Has How Much and Why', sub='Who Has How Much and Why')]), 'F2662', {'title': 'Money', 'subtitle': 'Who Has How Much and Why'}),
    (dict(t=f'The Journal of Ben Uchida: {UCHIDA} ~ 1942', out=[src('hardcover', f'The Journal of Ben Uchida: {UCHIDA} ~ 1942', sub=f'{UCHIDA}, 1942')]), 'F2662', {'title': 'The Journal of Ben Uchida', 'subtitle': f'{UCHIDA}, 1942'}),
    (dict(t='Die New-York-Trilogie', lang='german', sub=WORKS, ser=[(NY, '1')], out=[src('hardcover', f'Die New-York-Trilogie: {WORKS}', [(NY, '1')], WORKS)]), 'F2746', {'series': [(NY, '1-3')]}),
    (dict(t='Blackfriars Lane Collection', sub='The Thief of Blackfriars Lane; The Bride of Blackfriars Lane; The Sleuth of Blackfriars Lane', ser=[('Blackfriars Lane', '1')]), 'F2746', {'series': [('Blackfriars Lane', '')]}),
    (dict(t='Atomic habits', sub=HABITS), 'F2747', {'title': 'Atomic Habits'}),
    (dict(t='The lover', out=[src('audible', 'The Lover')]), 'F2747', {'title': 'The Lover'}),
    (dict(t='The World Is Flat', sub='A Brief History Of The Twenty First Century'), 'F2748', {'subtitle': 'A Brief History of the Twenty First Century'}),
    (dict(t='Die Betrogene – Das ungekürzte Hörspiel', lang='german', sub='Ein Kate-Linville-Thriller'), 'F2751', {'title': 'Die Betrogene'}),
    (dict(t='Verborgener Mond - IX', lang='german', ser=[('Wolken im Wandel', '2')], out=[src('audible', 'Verborgener Mond - IX', [('Wolken im Wandel', '2')], 'Warrior Cats, Staffel 9: Wolken im Wandel, Band 2')]), 'F2751', {'title': 'Verborgener Mond'}),
    (dict(t='Winnie-the-Pooh', sub='A Pop-up Book'), 'F2677', {'subtitle': ''}),
    (dict(t='Mr. Wright', sub='(Originally published in the e-book anthology THREE WEDDINGS AND A MURDER)'), 'F2677', {'subtitle': ''}),
    (dict(t='Herbststürme | Ein bewegender Roman über Familie, Verantwortung und eine Liebe, die alles verändert', lang='german'), 'F2754', {'title': 'Herbststürme'}),
    (dict(t='Sacred economics money, gift, & society in the age of transition', sub='Money, Gift, and Society in the Age of Transition'), 'F2754', {'title': 'Sacred economics'}),
    (dict(t='Franz Kafka, Die Verwandlung', au=['Franz Kafka'], lang='german'), 'F2754', {'title': 'Die Verwandlung'}),
]


@pytest.mark.parametrize('kw, rule, want', GOOD)
def test_repaired(kw, rule, want):
    got, rules = ask(**kw); assert got == want and rule in rules


STAYS = [
    dict(t='A Darker Shade of Magic', ser=[('A Darker Shade of Magic', '1')], out=[src('audible', 'A Darker Shade of Magic', sub='Shades of Magic, Book 1')]),  # volume 1: the title is the book
    dict(t='Klassenlos', lang='german', ser=[('Klassenlos', '2')], out=[src('audible', 'Klassenlos', sub='Ein apokalyptischer LitRPG-Roman Band 2')]),
    dict(t='The Woods Behind Our Home', ser=[('The Woods Behind Our Home', '3')], out=[src('audible', 'The Woods Behind Our Home', sub='Chilling True Stories, Volume 3')]),
    dict(t='Band of Believers', ser=[('Band of Believers', '4')], out=[src('audible', 'Band of Believers', sub='Darkness, Book 1')]),  # the line counts another row
    dict(t='Itachi: Daybreak', out=[src('audible', 'Itachi: Daybreak', sub='A Tale'), src('hardcover', 'Itachi', sub='Daybreak')]),  # one source has the whole title and a line of its own
    dict(t='Drei Fälle', lang='german', sub='Der Hut / Der Hund / Der Mond', ser=[('Kommissar Voss', '1')]),  # a volume of short works, not the whole series
    dict(t='The Hedge Wizard', sub='A LitRPG / Progression Fantasy Adventure', ser=[('The Hedge Wizard', '1')]),
    dict(t='Transitioning SQL to dplyr', sub='A Query-by-Query Guide for SQL Professionals Moving to R'),  # its own way of writing
    dict(t='The book thief'),
    dict(t='Economics', sub='52 Works Including Orthodoxy And The Man Who Was Thursday'),
    dict(t='The Memory Illusion', ebook=True, genres=['Psychology'], out=[src('audible', 'The Memory Illusion', sub='Why You May Not Be Who You Think You Are'), src('hardcover', f'The Memory Illusion: {MEM}', sub=MEM)]),  # two editions, two lines (F2695)
    dict(t='Board Book', sub='Up'), dict(t='Sherlock Holmes: A Study in Scarlet', sub='A Study in Scarlet'), dict(t='60 Minuten – Opfer (Die Henry-Bins-Serie 4)', sub='Die Henry-Bins-Serie 4', lang='german'), dict(t='Malcolm X, The Life of a Man', au=['Malcolm X']), dict(t='Ancient Time | What Roman Toilets Were Like'), dict(t='A Tale of the Two Cities', sub='The Two Cities'),
    # second review (pkg295)
    dict(t='Hounded', ser=[('Hounded', '2')], out=[src('audible', 'Hounded', sub='The Iron Druid Chronicles, Book 2')]),
    dict(t="Carl Weber's Kingpins: Miami", out=[src('audible', "Carl Weber's Kingpins: Miami", sub='Miami')]), dict(t='World of Warcraft: War of the Scaleborn', out=[src('audible', 'World of Warcraft: War of the Scaleborn', sub='War of the Scaleborn')], brand=lambda n: n == 'World of Warcraft'),
    dict(t='Trish Hinde: Not My Fault', au=['Trish Hinde'], out=[src('audible', 'Trish Hinde: Not My Fault', sub='Not My Fault')]), dict(t='"Brasilien: Sagen und die Mythen"', lang='german', out=[src('audible', '"Brasilien: Sagen und die Mythen"', sub='Sagen und die Mythen')]),
    dict(t='The Agatha Christie Collection', sub='The Seven Dials Mystery; The Big Four; Murder on the Links', ser=[('The Agatha Christie Collection', '1')]),
    dict(t='Vincent van Gogh, The Letters', au=['Vincent van Gogh']), dict(t='Talking Back to bell hooks'),
    dict(t='Richard - III', out=[src('audible', 'Richard - III', sub='Season 2: The Kings')]),
]


@pytest.mark.parametrize('kw', STAYS)
def test_stays(kw): assert ask(**kw)[0] == {}


def test_the_begins_another_title():
    f, here = S.small_words795, lambda h, r: {h, r} <= {'Red Dragon', 'The Silence of the Lambs'}
    for t in ("Jeff Wayne's The War of the Worlds: The Musical Drama", 'Clive Cussler\u2019s The Heist', "A Macat Analysis of Richard Dawkins' The Selfish Gene"): assert f(t) == t
    assert f('Red Dragon and The Silence of the Lambs', here) == 'Red Dragon and The Silence of the Lambs'
    assert f('Red Dragon and The Silence of the Lambs') == 'Red Dragon and the Silence of the Lambs'
    assert f('Viva Durant and The Secret of the Silver Buttons', here) == 'Viva Durant and the Secret of the Silver Buttons'
    assert f('Johannes Cabal The Necromancer') == 'Johannes Cabal the Necromancer' and f("What's The Matter Here") == "What's the Matter Here"


def test_the_library_knows_the_two_titles(monkeypatch):
    it = lambda i, t, a, s='': ('eb', {'id': i, 'media': {'metadata': {'title': t, 'authorName': a, 'language': 'English', 'seriesName': s}, 'tags': []}})
    books = [it('1', 'Red Dragon and The Silence of the Lambs', 'Thomas Harris'), it('2', 'Red Dragon', 'Thomas Harris', 'Hannibal Lecter #1'), it('3', 'The Silence of the Lambs', 'Thomas Harris', 'Hannibal Lecter #2'),
             it('4', 'Artemis Fowl and The Arctic Incident', 'Eoin Colfer', 'Artemis Fowl #2'), it('5', 'Artemis Fowl', 'Eoin Colfer', 'Artemis Fowl #1'), it('6', 'The Arctic Incident', 'Eoin Colfer')]
    said = []; monkeypatch.setattr(E.logging, 'info', lambda m, *a: said.append(m)); E.spelling_pass790(books, {}, dry=True)
    assert not any('Silence' in m for m in said) and any("title -> 'Artemis Fowl and the Arctic Incident'" in m for m in said)
