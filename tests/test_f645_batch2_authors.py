"""F645 (corpus test 2026-12-11: 20,000 real Audible books replayed offline as new imports; authors / narrators): role credits with a
degree / 'by' / two roles after the dash, co-editors named first, 'X - with' notes, credits that are no person (publisher, series name,
'N.N.'), names in capitals."""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f645_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402

SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()


def test_role_credit_with_degree_by_and_two_roles():
    for n, base in (('John Stracks — Introduction MD', 'John Stracks'), ('Jeffrey Hopkins — Editor Ph.D.', 'Jeffrey Hopkins'),
                    ('LTG Ben Hodges - Foreword USA (Ret.)', 'LTG Ben Hodges'), ('Eddie S. Glaude — Introduction Jr.', 'Eddie S. Glaude'),
                    ('Norman Doidge — Introduction M.D.', 'Norman Doidge'), ('Lindsay C. Gibson — Introduction PsyD', 'Lindsay C. Gibson'),
                    ('Bob Burg - foreword by', 'Bob Burg'), ('Franck Gombert - adapted by', 'Franck Gombert'),
                    ('Albrecht Keller - editor and translator', 'Albrecht Keller'), ('Ruth Sonam - translator editor', 'Ruth Sonam'),
                    ('William Irwin - series editor', 'William Irwin'), ('Claire Bloom - director', 'Claire Bloom'),
                    ('Valerie Martin - essay', 'Valerie Martin'), ('Barbara Becnel - epilogue', 'Barbara Becnel'),
                    ('Kevin Steinbach - translator', 'Kevin Steinbach'), ('Taishi - Translator - translator', 'Taishi')):
        assert S.is_role_credit(n), n
        assert S.role_base(n) == base, n
    # no role: a name with a dash, a product line, a degree-like word that is a name
    for n in ('Anne - Marie Smith', 'Jean - Editor Smith', 'mindMAGIXX - Heilsame Fequenzen', 'Einfach Englisch – Hörbuch Verlag',
              'Ellen Datlow - author/editor', 'Parthiv Shah - with'):
        assert not S.is_role_credit(n), n
    assert S.EDITOR_ROLE_RE.search('Jeffrey Hopkins — Editor Ph.D.') and not S.EDITOR_ROLE_RE.search('William Irwin - series editor')


def test_with_is_an_author_note():
    assert S.AUTHOR_NOTE_RE.search('Parthiv Shah - with') and S.AUTHOR_NOTE_RE.search('Heather MD Millar - With')
    assert S.AUTHOR_NOTE_RE.sub('', 'Parthiv Shah - with') == 'Parthiv Shah'
    assert S.AUTHOR_NOTE_RE.search('Ellen Datlow - author/editor')  # unchanged


def test_leading_co_editors():
    assert S.leading_editors(['Assaf Gavron - editor', 'Etgar Keret - editor']) == ['Assaf Gavron', 'Etgar Keret']
    assert S.leading_editors(['Christopher Golden - editor', 'Brian Keene - editor', 'Stephen King - introduction', 'Stephen King']) \
        == ['Christopher Golden', 'Brian Keene']
    assert S.leading_editors(['J. R. R. Tolkien', 'Christopher Tolkien - editor']) == []  # Unfinished Tales: the editor still goes
    assert A.anthology_editors(['Shawn Speakman - editor', 'Lev Grossman']) == ['Shawn Speakman']
    assert A.anthology_editor(['Shawn Speakman - editor', 'Lev Grossman']) == 'Shawn Speakman'


def test_library_task_keeps_co_editors():
    now_ms = time.time() * 1000
    calls = []
    ctx = {'abs_update': lambda iid, key, title, upd, old, src: calls.append((title, [a['name'] for a in upd['authors']])) or True,
           'dry_run': True, 'new_rules_library': False, 'new_book_days': 30}
    rec = lambda t, au: {'id': t, 'lib': 'L', 'title': t, 'authors': au, 'tags': set(), 'added': now_ms}
    S.remove_role_credits(ctx, [rec('Golden', ['Christopher Golden - editor', 'Brian Keene - editor', 'Stephen King']),
                                rec('Tel Aviv Noir', ['Assaf Gavron - editor', 'Etgar Keret - editor']),
                                rec('Unfinished Tales', ['J. R. R. Tolkien', 'Christopher Tolkien - editor']),
                                rec('Unfettered III', ['Shawn Speakman - editor', 'Lev Grossman', 'Naomi Novik - foreword by'])])
    got = dict(calls)
    assert got['Golden'] == ['Christopher Golden', 'Brian Keene', 'Stephen King']
    assert got['Tel Aviv Noir'] == ['Assaf Gavron', 'Etgar Keret']
    assert got['Unfinished Tales'] == ['J. R. R. Tolkien']
    assert got['Unfettered III'] == ['Shawn Speakman', 'Lev Grossman']


def test_nonperson_credits():
    np_ = S.nonperson_credit
    assert np_('The Great Courses', 'The Great Courses') and np_('The Neville Collection', 'The Neville Collection')
    assert np_('von Morgen Verlag', 'Von Morgen Verlag') and np_('Marvel', 'Marvel') and np_('DK [deep]', 'DK [deep]')
    assert np_('Greater Than a Tourist', 'CZYK Publishing', ['Greater Than a Tourist United States'])
    assert np_('Die drei !!!', 'Kosmos', ['Die drei !!!'])
    assert not np_('Loriot', 'Deutsche Grammophon Literatur', ['Loriot']) and not np_('Benx', 'X', ['Benx'])  # one word: a pen name
    assert np_('N.N.') and np_('Various') and np_('Unknown')
    # people stay: a self-publisher's own name, a pen name, an author whose name starts a series name
    assert not np_('Wolfe Locke', 'Wolfe Locke') and not np_('Inadvisably Compelled', 'InadvisablyCompelled')
    assert not np_('Andrew Murray', 'X', ['Andrew Murray For Today']) and not np_('Jane Austen', 'X', ["Jane Austen's Novels"])
    assert not np_('Carol Symes', 'The Great Courses') and not np_('Portal Books', 'Tor')  # not the publisher: no rule here


def test_real_author_filter():
    f = A.real_author_filter
    assert f(['Carol Symes', 'The Great Courses'], 'The Great Courses') == ['Carol Symes']
    assert f(['Stephen Floyd', 'Greater Than a Tourist'], 'CZYK Publishing', ['Greater Than a Tourist United States']) == ['Stephen Floyd']
    assert f(['The Great Courses'], 'The Great Courses') == ['The Great Courses']  # the only author stays
    assert f(['Various'], None) == ['Various']  # an anthology credited only to 'Various' keeps it
    assert f(['N.N.'], 'Walt Disney Records') == []  # no author at all
    assert f(['Various', 'Mark Twain'], 'SNR Audio') == ['Mark Twain']
    assert f(['Wolfe Locke', 'Ryan Rimmel'], 'Wolfe Locke') == ['Wolfe Locke', 'Ryan Rimmel']


def test_caps_names():
    c = S.caps_name_fix
    assert c('LUKAS FRISCHGRÜN') == 'Lukas Frischgrün' and c("SEAN O'NEILL") == "Sean O'Neill" and c('SUSIE MCIVER') == 'Susie McIver'
    assert c('V.C. CLINTON-BADDELEY') == 'V.C. Clinton-Baddeley' and c('MN BORROMEO') == 'MN Borromeo'
    assert c('ROBERT D. MILLER II') == 'Robert D. Miller II'
    for n in ('OSHO', 'FUNA', 'X-RHODEN-X', 'Lukas Frischgrün', 'A. R. HE', '理不尽な孫の手', 'J.R.R. Tolkien'):
        assert c(n) is None, n


def test_import_path_wiring():
    # the per-book step filters Audible's author list (new books / NEW_RULES_LIBRARY only), the series co-author guard exempts such
    # credits, an empty list after the filter makes no 'other authors' review entry, capitals only on new books
    assert 'aud_auth = real_author_filter(aud_auth, np_pub_, np_ser_' in SRC  # F651: + na651_
    assert "name_key(a_) not in np_keys_" in SRC
    assert "if 'authors' not in abs_updates and aud_auth and not match_author(authors" in SRC
    assert 'caps_name_fix(n_) or n_' in SRC and 'if new_book and lib_ok_:' in SRC


def test_placeholder_only_author_is_cleared_on_new_books():
    # 'N.N.' as the only author (Audible names nobody either): the new book gets no author; 'Various' alone stays
    assert "log_updates.append(f\"Authors: {authors} -> [] (placeholder, no author named)\")" in SRC
    assert S.AUTHOR_NO_NAME >= {'nn', 'unknown'} and 'various' not in S.AUTHOR_NO_NAME and 'various' in S.AUTHOR_PLACEHOLDER
    assert A.AUTHOR_NO_NAME645 is S.AUTHOR_NO_NAME
