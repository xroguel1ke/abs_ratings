"""F630 (review list 2026-12-08): 1 a 'chapters' entry of a replaced audio file (candidate 'replaced_file', King of Duels: 32
chapters at 23 % of the pauses) read 'This book has no chapters.' - the text now depends on the entry; 2 a Hardcover page of ANOTHER
number of the same series (Death: Genesis 12 -> #7, Five Ways -> Four Ways to Forgiveness) went to the review list because the
full pass read 'author ✓,' (with the comma) - it is rejected silently now (no rating, no entry; the open ones close via review_sweep)."""
import os, re, sys, tempfile
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp())
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
from webui import i18n

SRC = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()


# ------------------------------------------------------------------------------------------------- 1 review text of 'chapters'
def _explain(x, lang='en'):
    from webui import app as W
    old = W.lang
    W.lang = lambda: lang
    try: return W.explain_entry(x, {})
    finally: W.lang = old


def test_replaced_file_text():
    x = {'key': 'k1', 'kind': 'chapters', 'candidate': 'replaced_file',
         'reason': "the audio file was replaced and its 32 chapters sit at only 23% of its pauses (shifted?) - Audible's chapter list does not fit the new file either; check them in ABS (Edit > Chapters)"}
    e = _explain(x)
    assert e['what'] == 'The audio file was replaced; its 32 chapters no longer fit the new file (only 23 % sit on its pauses).'
    assert 'no chapters' not in e['what'] and 'Edit > Chapters' in e['why']
    de = _explain(x, 'de')
    assert de['what'] == 'Die Audiodatei wurde ersetzt; ihre 32 Kapitel passen nicht mehr zur neuen Datei (nur 23 % liegen auf ihren Pausen).'
    assert de['why'].startswith('Die Kapitel gehören noch zur alten Datei')
    # the reason alone decides too (an entry without the candidate), and an unreadable reason does not crash
    assert '1 chapters' in _explain(dict(x, candidate='', reason='its 1 chapters sit at only 0% of its pauses'))['what']
    assert '?' in _explain(dict(x, reason='chapters sit at only some of its pauses'))['what']


def test_no_chapters_text_unchanged():
    x = {'key': 'k2', 'kind': 'chapters', 'candidate': 'no chapters',
         'reason': "the book has no chapters and Audible's could not be matched (recording not verified) - add them in ABS (Edit > Chapters)"}
    assert _explain(x)['what'] == 'This book has no chapters.'
    assert _explain(x, 'de')['what'] == 'Dieses Buch hat keine Kapitel.'


def test_translations_present():
    for k in ('The audio file was replaced; its %(n)s chapters no longer fit the new file (only %(p)s %% sit on its pauses).',):
        assert i18n.t(k, 'de', n=1, p=2) != i18n.t(k, 'en', n=1, p=2)


# ------------------------------------------------------------------------------------------------- 2 Hardcover: other number
def _hc(title, num, alts=()):
    return {'title': title, 'authors': ['Vaelith Aster'], 'series': [('Death: Genesis', num)], 'alts': list(alts), 'source': 'search'}


def _aud(title, part):
    return {'title_raw': title, 'authors_raw': ['Vaelith Aster'], 'meta_raw': {'language': 'English', 'series': [{'name': 'Death: Genesis', 'part': part}] if part else []}}


def _full_pass_silent(cc_why):
    """The full pass's 'another book of the author' rule (no review entry), with the regex as it stands in abs_ratings.py."""
    pat = re.search(r"m_cc = re\.search\(r'(.+?)', cc_why\)", SRC).group(1)
    m_cc = re.search(pat, cc_why)
    return bool(m_cc and float(m_cc.group(1)) < 0.5 and m_cc.group(2) == '✓') \
        or bool(m_cc and m_cc.group(2) == '✓' and 'other number of the same series' in cc_why)


def test_other_number_rejected_without_review():
    for at, part in (('Death: Genesis 12', '12'), ('Death: Genesis', '1')):
        ok, why = A.hc_audible_crosscheck(_hc('Death: Genesis 7: An Isekai LitRPG', 7, alts=['Death: Genesis']), _aud(at, part))
        assert not ok and 'other number of the same series' in why and 'author ✓,' in why, why
        assert _full_pass_silent(why), why
    # the exact reason texts of the open entries (2026-12-08)
    for why in ('title 1.15, author ✓, Audible title is an alternative title on Hardcover, other number of the same series on Hardcover (#7.0)',
                'title 0.95, author ✓, Audible title is an alternative title on Hardcover, other number of the same series on Hardcover (#7.0)',
                'title 1.15, author ✓, Audible title is an alternative title on Hardcover, other number of the same series on Hardcover (#3.0)'):
        assert _full_pass_silent(why)
    assert r"author (\S+)', cc_why" not in SRC


def test_genuine_match_unaffected():
    ok, why = A.hc_audible_crosscheck(_hc('Death: Genesis 12', 12), _aud('Death: Genesis 12', '12'))  # same number
    assert ok and 'other number' not in why, why
    ok, why = A.hc_audible_crosscheck(_hc('Death: Genesis', 7, alts=['Death: Genesis']), _aud('Death: Genesis', None))  # book has no number
    assert ok and 'other number' not in why, why
    # a real doubt (different author, middling title) still goes to the review list
    assert not _full_pass_silent('title 0.62, author ✗')
    assert not _full_pass_silent('title 0.62, author ?, Audible title is an alternative title on Hardcover')
    # a clearly different title by the same author stays silent as before
    assert _full_pass_silent('title 0.28, author ✓')


def test_sweep_closes_open_hardcover_entry(monkeypatch, tmp_path):
    f = tmp_path / 'review_queue.json'
    monkeypatch.setattr(A, 'REVIEW_FILE', str(f)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'RUN_ID', 'r133')
    A.rw_json(str(f), [{'key': 'k', 'kind': 'hardcover', 'candidate': 'https://hardcover.app/books/death-genesis-7-an-isekai-litrpg', 'status': 'open', 'run': 'old'}])
    A.review_sweep('k', {'hardcover'})
    assert A.rw_json(str(f))[0]['status'] == 'obsolete'
