"""F3645: an order taken back outside chapter_verdict takes its mark along; missing named entries are put into a proven list from the text."""
import json, logging, pytest
import abs_ratings as A, chapter_verdict as V, spoken_check as SC, text_chapters as TC
import test_f3614_f3615_verdict_names as N
from test_f3614_f3615_verdict_names import new   # noqa: F401


def says(p, why): (p / 'text_chapters_status.json').write_text(json.dumps({'books': [{'item_id': 'i', 'why': why}]})); V._STATUS['at'] = None


@pytest.mark.parametrize('how', ['flag', 'asin', 'chain'])
def test_the_mark_goes_with_the_order(new, tmp_path, monkeypatch, how):
    """Ordered, taken back from outside, needed again: ordered again. Answered by the chain itself: no second order for the same file."""
    monkeypatch.setattr(A, 'REVIEW_FILE', str(tmp_path / 'review.json')); says(tmp_path, 'no table of contents'); e, o, _ = new(N.OFF, N.AU); assert o and e['ord']
    if how == 'flag': assert V.void_order(A, 'l_i') and not V.void_order(A, 'l_i')
    elif how == 'asin': SC.drop_orders(A, 'l_i', 'B1')
    else: A.rw_json(A.REDOWNLOAD_FILE, {}); assert not V.void_order(A, 'l_i')
    assert 'l_i' not in (A.rw_json(A.REDOWNLOAD_FILE) or {}) and bool(V.load(A)['l_i'].get('ord')) is (how == 'chain')
    e, o, _ = new(N.OFF, N.AU, step='sweep'); assert bool(o) is (how != 'chain') and (o or V.reason3640('l_i', e, {}) == V.GONE3645)


def test_an_order_of_another_kind_stays(new, tmp_path):
    says(tmp_path, 'no table of contents'); new(N.OFF, N.AU); A.rw_json(A.REDOWNLOAD_FILE, {'l_i': {'kind': 'incomplete', 'asin': 'B2'}}); assert not V.void_order(A, 'l_i') and V.load(A)['l_i']['ord']
    SC.drop_orders(A, 'l_i', 'B1'); assert A.rw_json(A.REDOWNLOAD_FILE)['l_i']['kind'] == 'incomplete'


def test_the_check_itself_uses_it():
    """chapter_check.flag is a function inside run(): its text says it."""
    s = open(__import__('chapter_check').__file__, encoding='utf-8').read(); assert 'if not CV_.wanted3640(e_): CV_.void_order(A, key)' in s


def test_the_log_names_them(new, tmp_path, monkeypatch, caplog):
    says(tmp_path, 'no table of contents'); new(N.OFF, N.AU); A.rw_json(A.REDOWNLOAD_FILE, {}); it = {'id': 'i', 'updatedAt': 1, 'media': {'numChapters': 1, 'metadata': {'title': 'The Gull'}}}
    d = V.load(A); d['l_i'].update(r=V.RULES3644, u=1, d=V.time.strftime('%Y-%m-%d')); A.rw_json(V.path(A), d); monkeypatch.setattr(A, 'LIBRARY_IDS', ['l']); monkeypatch.setattr(A, 'ABS_URL', 'x')
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, u, **k: type('R', (), {'json': lambda s: {'results': [it]}})()})()); caplog.set_level('INFO'); V.sweep(A, lambda s, u, l: [], full=False); assert 'no second one is given: The Gull' in caplog.text


@pytest.mark.parametrize('ts, day', [('2027-01-01T23:30:00+00:00', '2027-01-02'), ('2027-06-30T23:30:00+00:00', '2027-07-01'), ('2027-01-01T22:30:00+00:00', '2027-01-01'), ('2027-06-30T21:30:00+00:00', '2027-06-30'), ('2027-06-30T23:30:00Z', '2027-07-01'), ('2027-01-01T23:30:00', '2027-01-02')])
def test_chapters_written_after_midnight_are_seen(ts, day, monkeypatch):
    """F3647: the journal writes world time, a verdict the day here. 0:30 in winter and 1:30 in summer are 23:30 of the day before there; such chapters were taken for older than the verdict."""
    import time, abs_ratings as A, chapter_verdict as V
    monkeypatch.setenv('TZ', 'Europe/Berlin'); time.tzset()
    try:
        monkeypatch.setattr(A, 'journal_last', lambda k, f: {'ts': ts}); assert V.day3647(ts) == day and V.moved3637(A, 'k', {'at': day}) and not V.moved3637(A, 'k', {'at': '2027-12-31'})
        assert not V.moved3637(A, 'k', {'at': day, 'j': ts})
    finally: monkeypatch.undo(); time.tzset()
