"""F1280: the recording itself names another narrator than the book has. Dragonsteel Prime: the real transcript of 2026-12-24, shortened; White Wolf as the chain's owner heard it; the others are invented."""
import json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A
import brake as BR
import proven_editions as PE
import spoken_check as SC
import spoken_narrators as SN
import text_chapters as TC
from test_f957_spoken_narrators import lib, AU  # noqa: F401 (the fixture)
from test_f1250_proven_editions import run  # noqa: F401 (the fixture: the real book step)
import test_behaviour_r114 as R

DRAGON = ('Dragon Steel Presents, A Sanderson Curiosity, Dragon Steel Prime, the 2001 alternate version, by Brandon Sanderson, read for you by Kate Redding and Michael Kramer. Introduction. It was 1999.',
          "Eric works in his home studio, including all of Michael Kramer and Kate Redding's independent author audiobooks. This concludes Dragon Steel Prime by Brandon Sanderson, read by Kate Redding and Michael Kramer, with post-production by "
          'Eric Sinistvet. that, produced by Dragonsteel, copyright 2024, text copyright 2024, all rights reserved.')
WOLF = 'Clipper Audio presents an unabridged recording of White Wolf by David Gemmell, narrated by Christopher Kay. This recording is copyrighted 2003 by W.F. Howes. Prologue. The moon was high.'
KAY = {'Christopher Kay': [(['Christopher Kay'], ['Reginald Hill'])]}


@pytest.fixture
def lab(lib, monkeypatch, tmp_path):
    for f in ('REVIEW_FILE', 'RECHECK_FILE'): monkeypatch.setattr(A, f, str(tmp_path / f))
    for n, v in (('_JOURNAL_LAST', {'_': True}), ('OVERRIDES', {}), ('ASIN_OWNERS', {}), ('_UNDONE_VAL', {'_ids': set()})): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(PE, 'STATE', {}); monkeypatch.setattr(BR, 'ON', True); add, say, items = lib.add, lib.say, lib.items

    class X:
        its, answer, asked, out, file = lib.its, lib.answer, lib.asked, lib.out, lib.file

        def book(self, i, title, author, narrators, asin=None, reads=None, mins=600, file_mins=600, release='2017-08-31', **m):
            k = add(i, title, [author], narrators, asin=asin, **m); self.its[i]['media']['duration'] = file_mins * 60.0
            if asin: A.SOURCE_STATE[k] = {'aud': {'asin': asin, 'narrators_raw': list(reads if reads is not None else narrators), 'authors_raw': [author], 'runtime_sec': mins * 60, 'release': release}}
            return k

        def say(self, i, intro='', credits='', heard=(), **e): say(i, intro, credits, heard, **{'duration': self.its[i]['media']['duration'], **e})

        def run(self, only=()):
            (tmp_path / SN.FILE).write_text(json.dumps(self.file), encoding='utf-8'); self.out.clear(); SN.run(A, only); SC.run(A, only); return {(k.partition('_')[2], f): n for k, f, n, _ in self.out}

        def verdict(self, i): return (SC.load(A)['seen'].get(f'{AU}_{i}') or [None, None])[1]

        def reviews(self): return [(x['kind'], x['candidate'], x['reason']) for x in A.rw_json(A.REVIEW_FILE) or [] if x.get('status', 'open') == 'open']

        def md(self, i): return self.its[i]['media']['metadata']
    x = X(); monkeypatch.setattr(SC.SN, '_READ', {})
    yield x


def dragon(lab, **k):
    lab.book('w', 'Words of Radiance', 'Brandon Sanderson', ['Kate Reading', 'Michael Kramer']); r = lab.book('d', 'Dragonsteel Prime', 'Brandon Sanderson', ['Brandon Sanderson'], series=['Sanderson Curiosities', 'The Cosmere'], **k)
    lab.say('d', *DRAGON, ['Kate Redding', 'Michael Kramer'], model='small'); return r


def wolf(lab, **k):
    r = lab.book('ww', 'White Wolf', 'David Gemmell', ['Sean Barrett'], asin='B072R6QKHW', **{'mins': 1026, 'file_mins': 1030.1, 'publisher': 'Orion', **k}); lab.say('ww', WOLF, '', ['Christopher Kay']); return r


# ------------------------------------------------------------------------------------------------ the two proven books
def test_dragonsteel_prime(lab):
    k = dragon(lab); assert lab.run() == {('d', 'narrators'): ['Kate Reading', 'Michael Kramer']} and lab.asked == [] and lab.out[0][3] == SC.SOURCE
    assert SN.SET[k]['o'] == ['Brandon Sanderson'] and k in A.FILLED_NARR and k in A.rw_json(A.RECHECK_FILE) and lab.run() == {} and lab.run() == {} and lab.reviews() == []


def test_white_wolf(lab):
    lab.answer.update(KAY); k = wolf(lab); A.ASIN_OWNERS['B072R6QKHW'] = {k}
    assert lab.run() == {('ww', 'narrators'): ['Christopher Kay'], ('ww', 'asin'): '', ('ww', 'publisher'): 'W. F. Howes Ltd'} and lab.asked == [('api.audible.com', 'Christopher Kay')]  # the recording's own copyright, not Orion (F3340, F3349)
    assert SN.SET[k]['x'] == ['B072R6QKHW'] and not A.ASIN_OWNERS['B072R6QKHW'] and lab.run() == {} and lab.asked == [('api.audible.com', 'Christopher Kay')]


def test_white_wolf_a_british_reader(lab, monkeypatch):
    k = wolf(lab); ask = SN.ask; monkeypatch.setattr(SN, 'ask', lambda A_, n, l, b=(), store=None: {'q': n, 'p': [[n, ['Reginald Hill']]] if store else []})
    assert lab.run()[('ww', 'narrators')] == ['Christopher Kay'] and SN.ASKED['christopherkay']['uk'] and ask


def test_white_wolf_nobody_knows_the_name(lab):
    wolf(lab); assert lab.run() == {} and [r[:2] for r in lab.reviews()] == [(SC.KIND, 'Christopher Kay')] and len(lab.asked) == 4 and lab.run() == {} and len(lab.asked) == 4 and len(lab.reviews()) == 1  # two shops by the name, two by the author (F3385)
    lab.md('ww').update(narrators=['Christopher Kay'], narratorName='Christopher Kay'); lab.run(); assert lab.reviews() == []  # you wrote it: off the list


@pytest.mark.parametrize('k', [{'publisher': 'Clipper'}, {'publisher': 'Clipper', 'release': '2004-01-01'}, {'mins': 1029}, {'mins': 1029, 'release': None}])
def test_nearly_as_long_and_no_house_of_its_own(lab, k):
    lab.answer.update(KAY); wolf(lab, **k); own = k.get('publisher') == 'Clipper'  # F3385: Audible's own house made the recording: it stays, but it is said
    assert lab.run() == {} and lab.verdict('ww') == ('review' if own else 'unsure') and len(lab.reviews()) == own and lab.md('ww')['asin'] == 'B072R6QKHW'


# ------------------------------------------------------------------------------------------------ agreement
T = 'The Quiet Harbour, by Ann Moon, read by {}. Chapter one.', 'This has been The Quiet Harbour, by Ann Moon, read by {}.'


def quiet(lab, shown, heard, asin='B00000AAAA', texts=T, one=False, **k):
    lab.book('o', 'Other Book', 'Somebody', ['Simon Vance', 'Bronson Pinchot']); lab.book('o2', 'Third Book', 'Somebody', ['Simon Vance', 'Bronson Pinchot'])
    r = lab.book('q', 'The Quiet Harbour', 'Ann Moon', shown, asin=asin, **{'file_mins': 660, **k}); n = ' and '.join(heard); lab.say('q', texts[0].format(n), '' if one else texts[1].format(n), heard); return r


@pytest.mark.parametrize('shown, heard', [(['Liza Ross'], ['lies of Ross']), (['Liza Ross'], ['Lisa Ross']), (['John Gwynne'], ['John Gwynd']), (['Kate Reading', 'Michael Kramer'], ['Michael Cramer']), (['Dennis Boutsikaris'], ['Dennis Boot Secharis']),
                                          (['R.C. Bray'], ['RC Bray']), (['Tim Gerard Reynolds'], ['Tim Jarrod Reynolds']), (['Michael Kramer', 'Kate Reading'], ['Kate Redding', 'Michael Kramer']), (['A B', 'C D', 'E F', 'Simon Vance'], ['Simon Vants'])])
def test_the_same_reader(lab, shown, heard):
    quiet(lab, shown, heard); lab.answer.update({h: [([h], ['X'])] for h in heard}); assert lab.run() == {} and lab.reviews() == [] and lab.asked == [] and lab.verdict('q') in ('same', 'none')


@pytest.mark.parametrize('a, b, n', [('Kate Redding', 'Kate Reading', 2), ('Juhm Llea', 'John Lee', 1), ('Cyle Daed', 'Kyle Tait', 1), ('John Chancer', 'John Lee', 1), ('Christopher Kay', 'Sean Barrett', 0), ('Kate Reading', 'Brandon Sanderson', 0), ('Simon Vance', 'George Guidall', 0)])
def test_alike(a, b, n): assert SC.alike(A, a, b) == n


# ------------------------------------------------------------------------------------------------ surely somebody else
def test_another_recording_of_another_length(lab):
    k = quiet(lab, ['George Guidall'], ['Simon Vance']); assert lab.run() == {('q', 'narrators'): ['Simon Vance'], ('q', 'asin'): ''} and SN.SET[k]['o'] == ['George Guidall']


@pytest.mark.parametrize('listed', ['Simon Vance', ['Simon Vance'], ['George Guidall'], None, 3])
def test_the_chains_field_listed_does_not_count(lab, listed):  # what ABS showed when the chain listened; the book of today is judged
    quiet(lab, ['George Guidall'], ['Simon Vance']); lab.file['q']['listed'] = listed; assert lab.run()[('q', 'narrators')] == ['Simon Vance']; SN.SET.clear()
    quiet(lab, ['Simon Vance'], ['Simon Vance']); lab.file['q']['listed'] = listed; assert lab.run() == {}


def test_the_edition_of_the_asin_has_the_heard_reader(lab):
    quiet(lab, ['George Guidall'], ['Simon Vance'], reads=['Simon Vance']); assert lab.run() == {('q', 'narrators'): ['Simon Vance']}  # the ASIN stays


def test_only_the_asin_is_wrong(lab):
    quiet(lab, ['Simon Vance'], ['Simon Vance'], reads=['George Guidall']); assert lab.run() == {('q', 'asin'): ''} and lab.run() == {}


def test_as_long_as_audibles_edition_stays(lab, caplog):
    caplog.set_level('INFO')  # one reader under two names (Nadia May = Wanda McCaddon)?
    quiet(lab, ['George Guidall'], ['Simon Vance'], file_mins=602); assert lab.run() == {} and lab.reviews() == [] and lab.verdict('q') == 'unsure' and any('600 / 602 min' in r.message for r in caplog.records)


def test_without_asin_one_credit_is_a_question(lab):
    quiet(lab, ['George Guidall'], ['Simon Vance'], asin=None, one=True); assert lab.run() == {} and lab.verdict('q') == 'review'
    quiet(lab, ['George Guidall'], ['Simon Vance'], asin=None); assert lab.run() == {('q', 'narrators'): ['Simon Vance']} and lab.reviews() == []


def test_a_misheard_name_of_a_stranger_is_not_written(lab):
    quiet(lab, ['George Guidall'], ['Simon Vants']); assert lab.run() == {} and lab.verdict('q') == 'unsure'
    lab.answer['Simon Vants'] = [(['Simon Vants'], ['X']), (['Simon Vance'], ['X'])]; SN.ASKED.clear(); lab.file['q']['date'] = '2'; lab.file['q']['credits'] += ' '; assert lab.run() == {} and lab.verdict('q') == 'unsure' and lab.reviews() == []  # two people sound like that


# ------------------------------------------------------------------------------------------------ never written
@pytest.mark.parametrize('intro, credits', [
    ('{t}. Chapter one.', 'The end. If you enjoyed {t}, listen to Third Moon, by Ann Moon, read by Simon Vance.'), ('{t}. Chapter one.', 'The end. Third Moon, by Ann Moon, read by Simon Vance.'),
    ('{t}. Chapter one.', 'Recorded Books recommends Ice Forged, Book One of the Ascendant Kingdoms Saga by Gail Z. Martin, narrated by Simon Vance.'), ('{t}. Chapter one.', 'Here is a preview of {t}, read by Simon Vance.'),
    ('{t}, with a foreword read by Simon Vance.', ''), ('{t}. Introduction by Peter Straub, read by Simon Vance.', ''), ('{t}, read by the author. Introduction.', ''), ('{t}. Part one read by Simon Vance.', ''),
    ('{t}, read by Simon Vance with George Guidall.', ''), ('{t}, read by Simon Vance.', 'I am George Guidall. Thank you for listening.'), ('{t}, read by Simon Vance.', 'This has been {t}, read by Bronson Pinchot.'),
    ('{t}, read by Simon Vance and a full cast.', ''), ('{t}, performed by Simon Vance and others.', ''), ('{t}, read by Simon Vance and Hortensia Blau.', ''), ('{t}, performed by Simon Vance as Mary, Tom Jones as John.', ''),
    ('The Quiet Harbour, read by Simon Vance.', ''), ('The Quiet Harbour, by Hortensia Blau, read by Simon Vance.', ''), ('{t}, directed by Simon Vance.', '')])
def test_no_proof(lab, intro, credits):
    f = lambda s: s.format(t='The Quiet Harbour, by Ann Moon'); quiet(lab, ['George Guidall'], []); lab.say('q', f(intro), f(credits), [n for n in ('Simon Vance', 'Bronson Pinchot', 'George Guidall') if n in intro + credits])
    assert lab.run() == {} and lab.reviews() == [] and lab.verdict('q') in ('none', 'unsure')


@pytest.mark.parametrize('shown', [['Full Cast'], ['George Guidall', 'Davina Porter', 'Ralph Lister']])
def test_a_cast_is_left_alone(lab, shown): quiet(lab, shown, ['Simon Vance']); assert lab.run() == {} and lab.verdict('q') == 'unsure'


@pytest.mark.parametrize('e', [{'duration': 630.0 * 60}, {'duration': None}, {'path': '/data/x'}, {'title': 'Something Else'}, {'language': 'de'}])
def test_a_transcript_of_another_file(lab, e): quiet(lab, ['George Guidall'], ['Simon Vance']); lab.file['q'].update(e); assert lab.run() == {} and lab.verdict('q') in (None, 'unsure')


def test_the_reader_who_sounds_like_the_author_is_not_the_author(lab):  # 'Lauren Ambrose' reads Nita Prose
    lab.book('o', 'Other Book', 'Somebody', ['Simon Vance']); lab.book('o2', 'Third Book', 'Somebody', ['Simon Vance']); lab.book('q', 'The Mystery Guest', 'Nita Prose', ['Lauren Ambrose'], asin='B00000AAAA', file_mins=660)
    lab.say('q', 'The Mystery Guest, by Nita Prose, read by Simon Vance.', 'I am Lauren Ambrose.', ['Simon Vance', 'Lauren Ambrose']); assert lab.run() == {}


# ------------------------------------------------------------------------------------------------ your decisions
@pytest.mark.parametrize('how', ['lock_narrators', 'lock_asin', 'lock_all', 'manual', 'journal', 'override', 'undone', 'undone_asin'])
def test_locks_and_undone_writes(lab, monkeypatch, how):
    k = quiet(lab, ['George Guidall'], ['Simon Vance']); L = A.listing_value
    if how.startswith('lock'): lab.its['q']['media']['tags'] = [how]
    if how == 'manual': monkeypatch.setattr(A, 'MANUAL_FIELDS', {k: {'narrators': {}}})
    if how == 'journal': monkeypatch.setattr(A, 'journal_last', lambda k_, f: {'source': 'applied:book-1', 'new': ['George Guidall']} if (k_, f) == (k, 'narrators') else None)
    if how == 'override': A.OVERRIDES[k] = {'asin': 'B00000AAAA'}
    if how == 'undone': A._UNDONE_VAL[(k, 'narrators')] = {L('narrators', ['Simon Vance'])}
    if how == 'undone_asin': A._UNDONE_VAL[(k, 'asin')] = {L('asin', '')}
    assert lab.run() == {} and lab.reviews() == []


def test_audibles_sample_in_the_file_beats_the_credit(lab):
    k = quiet(lab, ['George Guidall'], ['Simon Vance']); PE.STATE[k] = {'v': 'taken', 'asin': 'B00000AAAA', 'm': 660 * 60.0}; assert lab.run() == {} and lab.verdict('q') == 'unsure' and lab.reviews() == []


# ------------------------------------------------------------------------------------------------ nothing turns it back
def test_no_other_step_brings_the_old_values_back(lab):
    lab.answer.update(KAY); k = wolf(lab); lab.run(); md = lab.md('ww'); up = lambda u, s: A.abs_update('ww', k, 'White Wolf', u, dict(md), s)
    for s in ('audible_meta', 'main_fields924', 'spelling790', 'name_typos909', 'folder'): up({'narrators': ['Sean Barrett']}, s); assert md['narrators'] == ['Christopher Kay']
    for s in ('asin_search', 'hardcover_asin', 'group_confirm'): assert A.abs_update('ww', k, 'White Wolf', {'asin': 'B072R6QKHW'}, {'asin': None}, s) is False and md['asin'] == ''  # False: nothing may be taken from its product
    A.SOURCE_STATE[k] = {'aud': {'asin': 'B0RIGHT001', 'narrators_raw': ['Christopher Kay', 'Second Reader']}}; up({'asin': 'B0RIGHT001'}, 'asin_search'); up({'narrators': ['Christopher Kay', 'Second Reader']}, 'audible_meta')
    assert md['asin'] == 'B0RIGHT001' and md['narrators'] == ['Christopher Kay', 'Second Reader']  # his edition is welcome
    up({'narrators': ['Sean Barrett']}, 'manual'); assert md['narrators'] == ['Sean Barrett']


def test_the_folder_still_names_the_old_reader(lab):
    lab.answer.update(KAY); wolf(lab); it = {'id': 'ww', 'relPath': 'David Gemmell/Drenai/10 - White Wolf {Sean Barrett}'}; assert A.folder_narrators(it) == ['Sean Barrett']; lab.run(); assert A.folder_narrators(it) == []


def test_a_rescan_brings_the_asin_from_the_file_tags(lab):
    lab.answer.update(KAY); k = wolf(lab); lab.run(); lab.md('ww')['asin'] = 'B072R6QKHW'; assert lab.run() == {('ww', 'asin'): ''} and SN.SET[k]['o'] == ['Sean Barrett'] and lab.run() == {}
    lab.md('ww')['asin'] = 'B072R6QKHW'; A._UNDONE_VAL[(k, 'asin')] = {A.listing_value('asin', '')}; assert lab.run() == {}  # you undid it


def test_another_file_ends_it(lab):
    lab.answer.update(KAY); k = wolf(lab); lab.run(); m = {'title': 'White Wolf', 'narrators': ['Christopher Kay'], 'asin': None}; SN.mark(A, k, m, 1030 * 60.0); assert SN.refuted(k) == {'B072R6QKHW'} and isinstance(m['narrators'], SN.Heard)
    SN.mark(A, k, m, 1026 * 60.0); assert SN.refuted(k) == set() and not SN.replaced({'id': 'ww'})


# ------------------------------------------------------------------------------------------------ many books
def many(lab, bad, good):
    lab.book('o', 'Other Book', 'Somebody', ['Simon Vance']); lab.book('o2', 'Third Book', 'Somebody', ['Simon Vance'])
    for i in range(bad + good):
        t = f'The Quiet Harbour of {"abcdefghijklmnopqrstuvwxyz"[i % 26] * 5}{"klmnopqrst"[i // 26] * 5}'; lab.book(f'b{i}', t, 'Ann Moon', ['George Guidall'], asin=f'B0000{i:05}', file_mins=660)
        n = 'Simon Vance' if i < bad else 'George Guidall'; lab.say(f'b{i}', f'{t}, by Ann Moon, read by {n}. One.', f'This has been {t}, by Ann Moon, read by {n}.', [n])


def test_the_mass_brake_warns_once(lab, caplog, monkeypatch):
    many(lab, 6, 20); assert lab.run() == {} and sum(r.levelname == 'WARNING' for r in caplog.records) == 1 and len(SC.load(A)['stop']) == 6; caplog.clear()
    assert lab.run() == {} and not [r for r in caplog.records if r.levelname == 'WARNING' or 'compared' in r.message]
    monkeypatch.setattr(BR, 'ON', False); assert len(lab.run()) == 12 and SC.load(A)['stop'] == {}


def test_a_few_among_many_are_written(lab, caplog):
    caplog.set_level('INFO'); many(lab, 5, 130); assert len(lab.run()) == 10; assert sum('Recordings compared' in r.message for r in caplog.records) == 1 and sum('guidall' in r.message.lower() for r in caplog.records) == 5
    n = len(lab.asked); caplog.clear(); assert lab.run() == {} and len(lab.asked) == n and not [r for r in caplog.records if 'compared' in r.message]


def test_small_runs_count_together(lab):
    many(lab, 6, 10); keys = [f'{AU}_b{i}' for i in range(16)]; w = [len(lab.run(keys[:2])), len(lab.run(keys[2:4])), len(lab.run(keys[4:]))]; assert w == [4, 4, 0]


def five(lab, heard):
    for i, n in enumerate(['Aron Belt', 'Cora Dunn', 'Egon Frisk', 'Hanno Tilly', 'Ivo Jansen']):
        t = f'Harbour {"abcde"[i] * 5}'; lab.book(f'e{i}', t, 'Ann Moon', [] if i < 2 else ['George Guidall'], file_mins=660); lab.say(f'e{i}', f'{t}, by Ann Moon, read by {n}. One.', f'This has been {t}, by Ann Moon, read by {n}.', [n] if heard else [])


def test_a_contradiction_has_questions_of_its_own(lab, monkeypatch):
    """F3403: two books without a reader share the three, the three contradicted ones are decided in the same run; with a limit of its own used up, too, the rest follows in the next one."""
    five(lab, True); lab.run(); assert len(lab.asked) == 2 + 3 * 2 and {lab.verdict(f'e{i}') for i in (2, 3, 4)} == {'unsure'}; lab.run(); assert len(lab.asked) == 8


def test_the_own_limit_holds(lab, monkeypatch):
    monkeypatch.setattr(SC, 'OWN_ASK', 3); five(lab, True); lab.run(); assert len(lab.asked) == 5 and [lab.verdict(f'e{i}') for i in (2, 3, 4)].count(None) == 2; lab.run(); assert len(lab.asked) == 8; assert None not in [lab.verdict(f'e{i}') for i in (2, 3, 4)]


def test_a_new_import_is_decided_in_its_first_run(lab, monkeypatch):
    monkeypatch.setattr(SN, 'MAX_ASK', 1); five(lab, False); lab.run([f'{AU}_e{i}' for i in range(5)]); assert len(lab.asked) == 8 and {lab.verdict(f'e{i}') for i in (2, 3, 4)} == {'unsure'}


def test_the_question_limit_of_a_run_is_shared(lab):
    five(lab, False); lab.run(); assert len(lab.asked) == SN.MAX_ASK and lab.verdict('e4') is None; lab.run(); lab.run(); lab.run(); lab.run(); assert lab.verdict('e4') == 'unsure' and len(lab.asked) == 2 + 3 * 2; lab.run(); assert len(lab.asked) == 8


def test_a_dry_run_keeps_nothing(lab, monkeypatch):
    dragon(lab); monkeypatch.setattr(A, 'DRY_RUN', True); lab.run(); assert not SN.SET and not os.path.exists(os.path.join(A.SCRIPT_DIR, SC.STATE_FILE)); monkeypatch.setattr(A, 'DRY_RUN', False); lab.md('d').update(narrators=['Brandon Sanderson'], narratorName='Brandon Sanderson'); assert lab.run()


def test_the_file_is_parsed_once(lab, monkeypatch):
    dragon(lab); lab.run(); n = []; real = json.load; monkeypatch.setattr(SN.json, 'load', lambda f: n.append(1) or real(f)); a = SN.read(A); assert a and a == SN.read(A) and n == []
    lab.file['d']['intro'] += 'x'; (open(os.path.join(A.SCRIPT_DIR, SN.FILE), 'w')).write(json.dumps(lab.file)); assert SN.read(A)['d']['intro'].endswith('x') and len(n) == 1


# ------------------------------------------------------------------------------------------------ the book step and the chapters
def test_book_step_the_edition_stays_away_and_its_ratings_go(run, monkeypatch):
    run.md.update(title='White Wolf', authors=[{'name': 'David Gemmell'}], narrators=['Christopher Kay'], series=[], publishedYear='2003', description='─── Ratings &amp; Infos ───<br />Audible (271):<br />🏆 ⭐⭐⭐⭐⭐ 4.8 / 5 - Overall<br />───────────────<br /><p>The text of the book.</p>')
    run.item.update(relPath='David Gemmell/Drenai/10 - White Wolf {Sean Barrett}'); run.item['media']['duration'] = 61808.7
    run.product = R._product('B002UZN5S2', 'White Wolf', None, [], minutes=1030, author='David Gemmell', narrator='Sean Barrett'); run.product['rating'] = {'num_reviews': 5, 'overall_distribution': {'num_ratings': 271, 'display_average_rating': 4.8}}
    monkeypatch.setitem(A.SN.SET, 'L114_i-1', {'t': 'White Wolf', 'n': ['Christopher Kay'], 'm': 1030, 'o': ['Sean Barrett'], 'x': ['B002UZN5S2']}); seen = []
    def find(*a, **k): seen.append(k.get('narrators')); return A.search_audible_api(a[0], a[1], a[2], a[3], narrators=k.get('narrators'), strict=False, extra_candidates=['B002UZN5S2'], only_extra=True)
    monkeypatch.setattr(A, 'find_missing_asin', find); c = run(); assert seen and seen[0] == ['Christopher Kay'] and not any(u.get('asin') for _, u in c) and run.md['narrators'] == ['Christopher Kay']
    d = R.last(c, 'description'); assert d and 'Audible' not in d and 'The text of the book.' in d


def test_a_chapter_file_survives_our_embed(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); d = {'id': 'ww', 'libraryId': AU, 'path': '/data/media/books/audiobooks/David Gemmell/Drenai/10 - White Wolf {Sean Barrett}', 'media': {'duration': 61808.7, 'audioFiles': [{'metadata': {'size': 508195000, 'mtimeMs': 0}}]}}
    os.makedirs(tmp_path / 'text_chapters'); p = tmp_path / 'text_chapters' / 'B072R6QKHW.json'; p.write_text(json.dumps({'asin': 'B072R6QKHW', 'path': 'audiobooks/David Gemmell/Drenai/10 - White Wolf {Sean Barrett}', 'duration': 61808.7, 'audio_bytes': 508191115, 'chapters': [{'title': 'A', 'start': 0}, {'title': 'B', 'start': 900}]}))
    f = TC.load(str(tmp_path)); v = f['B072R6QKHW.json']['d']; assert TC.assign(f, [('k', d['path'], None)]) == {'k': 'B072R6QKHW.json'}  # the ASIN is gone, the folder leads to it
    why = lambda: TC.judge(v, d, 61808.7, [], [])[1]; assert 'another audio file' in why()
    now = time.time(); (tmp_path / 'embedded.json').write_text(json.dumps({f'{AU}_ww': __import__('datetime').datetime.fromtimestamp(now + 86400, __import__('datetime').timezone.utc).isoformat()})); d['media']['audioFiles'][0]['metadata']['mtimeMs'] = (now + 86400) * 1000
    assert 'another audio file' not in why(); d['media']['audioFiles'][0]['metadata']['size'] = 700000000; assert 'another audio file' in why()


# ------------------------------------------------------------------------------------------------ review of package 109
@pytest.mark.parametrize('mins, wrote', [(602, False), (598, False), (603, True), (597, True)])  # F3385: a length that merely fits proves nothing beside a reader who names himself, only two minutes do; the same recording is up to 3 % longer or shorter at Audible (75 books here by more than 1 %)
def test_another_length_has_to_be_clear(lab, mins, wrote):
    quiet(lab, ['George Guidall'], ['Simon Vance'], file_mins=mins); assert bool(lab.run()) is wrote and lab.reviews() == []


@pytest.mark.parametrize('shown, heard', [('Wanda McCaddon', 'Nadia May'), ('Grover Gardner', 'Tom Parker'), ('Alexander Adams', 'Grover Gardner'), ('David Case', 'Frederick Davidson'), ('Simon Vance', 'Robert Whitfield'), ('Wanda McCaddon', 'Donada Peters'), ('Nadia May', 'Wanda McKadden')])
@pytest.mark.parametrize('asin', ['B00000AAAA', None])
def test_one_reader_under_two_names(lab, shown, heard, asin):  # whatever the length says
    for i in 'xy': lab.book(i, f'Tale {i * 5}', 'Somebody', [heard])
    quiet(lab, [shown], [heard], asin=asin); assert lab.run() == {} and lab.reviews() == [] and lab.verdict('q') == 'same'


def test_a_pseudonym_is_no_free_pass(): assert SC.alike(A, 'Nadia May', 'David Case') == 0 and SC.alike(A, 'Tom Parker', 'Tom Hanks') < 2 and not SC.one(A, 'Simon Vance', 'George Guidall')


def test_orders_against_the_refuted_edition_end(lab, monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'REDOWNLOAD_FILE', str(tmp_path / 'rd')); k = quiet(lab, ['George Guidall'], ['Simon Vance']); e = lambda k_, kind: {'key': k_, 'title': 'T', 'kind': kind, 'candidate': '60', 'status': 'open'}
    A.rw_json(A.REDOWNLOAD_FILE, {k: {'asin': 'B00000AAAA', 'kind': 'incomplete'}, 'l_z': {'asin': 'B00000AAAA', 'kind': 'incomplete'}}); A.rw_json(A.REVIEW_FILE, [e(k, 'incomplete'), e(k, 'series'), e('l_z', 'too_long')])
    assert lab.run() and set(A.rw_json(A.REDOWNLOAD_FILE)) == {'l_z'} and [(x['kind'], x['status']) for x in A.rw_json(A.REVIEW_FILE)] == [('incomplete', 'resolved'), ('series', 'open'), ('too_long', 'open')]


def test_an_undone_change_ends_the_question(lab):  # the narrator another step had written was undone: what stands there is your choice
    k = quiet(lab, ['George Guidall'], ['Simon Vance']); A._UNDONE_VAL[(k, 'narrators')] = {A.listing_value('narrators', ['Somebody Else'])}; assert lab.run() == {} and lab.reviews() == []


def test_the_guard_is_kept_at_once(lab, monkeypatch):  # the run is killed behind the first book
    many(lab, 3, 97); real = A.abs_update; n = []
    def stop(*a, **k):
        if n: raise KeyboardInterrupt
        n.append(1); return real(*a, **k)
    monkeypatch.setattr(A, 'abs_update', stop)
    with pytest.raises(KeyboardInterrupt): lab.run()
    d = json.load(open(os.path.join(A.SCRIPT_DIR, SN.STATE_FILE)))['set']; assert len(d) == 1 and next(iter(d.values()))['x']


def test_nothing_written_is_no_replacement(lab, monkeypatch):  # True without a write: another rule took all of it out
    k = quiet(lab, ['George Guidall'], ['Simon Vance']); monkeypatch.setattr(A, 'abs_update', lambda *a, **kw: True); lab.run(); assert k not in SN.SET and lab.verdict('q') is None


def test_the_brake_opens_by_itself(lab, monkeypatch, caplog):
    many(lab, 6, 20); assert lab.run() == {}; real = time.time; go = lambda days: monkeypatch.setattr(SC.time, 'time', lambda: real() + days * 86400)
    go(1.1); caplog.clear(); assert lab.run() == {} and len(SC.load(A)['stop']) == 6 and not [r for r in caplog.records if r.levelname == 'WARNING']  # still 6 of 26
    for i in range(150):
        t = f'The Silent Valley of {"abcdefghijklmnopqrstuvwxyz"[i % 26] * 5}{"klmnopqrst"[i // 26] * 5}'; lab.book(f'g{i}', t, 'Ann Moon', ['George Guidall'], asin=f'B0001{i:05}'); lab.say(f'g{i}', f'{t}, by Ann Moon, read by George Guidall. One.', '', ['George Guidall'])
    assert lab.run() == {}; go(2.3); assert len(lab.run()) == 12 and SC.load(A)['stop'] == {} and lab.run() == {}  # 6 of 176


def test_a_day_has_a_limit(lab, monkeypatch):
    monkeypatch.setattr(SC, 'MAX_DAY', 3); many(lab, 5, 130); assert len(lab.run()) == 6 and lab.run() == {}; real = time.time; monkeypatch.setattr(SC.time, 'time', lambda: real() + 90000); assert len(lab.run()) == 4 and lab.run() == {} and SC.load(A)['later'] == {}


def test_the_review_list_stays_short(lab, monkeypatch):
    lab.book('o', 'Other Book', 'Somebody', ['Simon Vance']); lab.book('o2', 'Third Book', 'Somebody', ['Simon Vance'])
    for i in range(9):
        t = f'The Quiet Harbour of {"abcdefghi"[i] * 5}'; lab.book(f'r{i}', t, 'Ann Moon', ['George Guidall']); lab.say(f'r{i}', f'{t}, by Ann Moon, read by Simon Vance. One.', '', ['Simon Vance'])
    assert lab.run() == {} and len(lab.reviews()) == SC.MAX_OPEN and lab.run() == {} and len(lab.reviews()) == SC.MAX_OPEN and len(SC.load(A)['later']) == 4
    lab.md('r0').update(narrators=['Simon Vance'], narratorName='Simon Vance'); real = time.time; monkeypatch.setattr(SC.time, 'time', lambda: real() + 90000); lab.run(); lab.run(); assert len(lab.reviews()) >= SC.MAX_OPEN - 1 and 'The Quiet' in str(A.rw_json(A.REVIEW_FILE))


def test_the_sample_in_the_file_brings_the_edition_back(run, monkeypatch, tmp_path):  # refuted first, proven later: one reader under two names
    monkeypatch.setattr(A, 'SOURCE_STATE', {}); run.md['narrators'] = ['Nina Halloway']; monkeypatch.setitem(A.SN.SET, 'L114_i-1', {'t': "Daja's Book", 'n': ['Nina Halloway'], 'm': 326, 'o': ['Trini Alvarado'], 'x': ['B002UZN5S2']})
    assert not any(u.get('asin') for _, u in run()); run.put(); c = run(); assert c[0] == (PE.SOURCE, {'asin': 'B002UZN5S2'}) and run.md['asin'] == 'B002UZN5S2' and run.md['narrators'] == ['Nina Halloway'] and A.SN.refuted('L114_i-1') == set()
    assert json.load(open(os.path.join(A.SCRIPT_DIR, SN.STATE_FILE)))['set']['L114_i-1'].get('x') is None and not [u for _, u in run() if {'asin', 'narrators'} & set(u)]


def test_white_wolf_as_the_small_model_heard_it(lab, caplog):  # the real transcript of 2026-12-24: 'Christopher K' is no name to write or to propose; two copyrights in a row
    caplog.set_level('INFO'); wolf(lab); t = 'Clipper Audio presents an unabridged recording of White Wolf by David Gemmell, narrated by {}. This work is copyrighted 2003 by David Gemmell. This recording is copyrighted 2003 by WF House Limited. In a world torn by war.'
    lab.say('ww', t.format('Christopher K'), '', ['Christopher K']); assert lab.run() == {} and lab.reviews() == [] and any('Christopher K,' in r.message for r in caplog.records)
    assert SC.other_house(A, {'intro': t, 'credits': ''}, ['David Gemmell'], ['Orion'], '2017') and not SC.other_house(A, {'intro': t, 'credits': ''}, ['David Gemmell'], ['Clipper'], '2017') and not SC.other_house(A, {'intro': t, 'credits': ''}, ['David Gemmell'], ['Orion'], '2004')
    lab.answer.update(KAY); lab.say('ww', t.format('Christopher Kay'), '', ['Christopher Kay']); assert lab.run() == {('ww', 'narrators'): ['Christopher Kay'], ('ww', 'asin'): '', ('ww', 'publisher'): 'Clipper Audio'} and lab.run() == {}  # misheard owner: the house that presents it


def test_the_length_of_the_last_pass_does_not_end_it(lab):  # the file was replaced, then heard, then the book step comes
    lab.answer.update(KAY); k = wolf(lab); A.SOURCE_STATE[k]['file_min'] = 900; lab.run(); m = {'title': 'White Wolf', 'narrators': ['Christopher Kay'], 'asin': None}; SN.mark(A, k, m, 1030 * 60.0); assert SN.refuted(k) == {'B072R6QKHW'} and isinstance(m['narrators'], SN.Heard)


def test_the_proper_edition_in_a_new_file_is_welcome(run, monkeypatch):  # the chain replaces the file in place: another length, the old block is gone
    monkeypatch.setattr(A, 'SOURCE_STATE', {}); run.md['narrators'] = ['Nina Halloway']; monkeypatch.setitem(A.SN.SET, 'L114_i-1', {'t': "Daja's Book", 'n': ['Nina Halloway'], 'm': 340, 'o': ['Trini Alvarado'], 'x': ['B002UZN5S2']})
    run.put(); assert run()[0][0] == PE.SOURCE and run.md['asin'] == 'B002UZN5S2' and 'Tamora Pierce' in run.md['narrators']


def test_shipped():
    r = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); assert all(' spoken_check.py ' in open(os.path.join(r, f)).read() for f in ('Dockerfile', '.github/workflows/docker.yml'))
