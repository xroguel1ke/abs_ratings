"""F3648: review.json, the chain's list, holds no order because of chapters that redownload.json does not have (any more); everything else of the book and every other book stays."""
import json
import abs_ratings as A, chapter_verdict as V


def go(tmp_path, monkeypatch, orders, queue, verdicts, results=None):
    f = lambda n, d: ((tmp_path / n).write_text(json.dumps(d)), str(tmp_path / n))[1]; monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path))
    for n, name, d in (('REDOWNLOAD_FILE', 'redownload.json', orders), ('REVIEW_FILE', 'review_queue.json', queue), ('RESULTS_FILE', 'results.json', results or {k: {'asin': 'B1', 'status': 'ok'} for k in 'abcdefg'}), ('REVIEW_EXPORT_FILE', 'review.json', {})): monkeypatch.setattr(A, n, f(name, d))
    f(V.FILE, verdicts); A.export_review(); return json.loads((tmp_path / 'review.json').read_text())


E = lambda k, kind='chapters', cand='no chapters', **x: {'key': k, 'kind': kind, 'candidate': cand, 'reason': 'r', 'title': k.upper(), 'status': 'open', 'ts': '2026-11-25T14:37:53+00:00', **x}


def test_an_order_taken_back_is_gone_there_too(tmp_path, monkeypatch):
    """'Foxglove Summer', 'The Cestus Deception': judged, no order, and the old entry was still sent as fix 'download'."""
    queue = [E('a'), E('b'), E('c'), E('d', 'incomplete', '30'), E('d'), E('e', cand='replaced_file'), E('f', fix='user'), E('g', 'title', 'X')]; v = {k: {'v': 'unprovable', 'w': True} for k in 'abdefg'}
    out = go(tmp_path, monkeypatch, {'b': {'kind': 'chapters', 'by': 'chapter_verdict', 'title': 'B'}}, queue, v)
    assert 'a' not in out and out['b']['fix'] == 'download' and [x['kind'] for x in out['b']['review']] == ['chapters']        # the order that stands keeps its entry
    assert out['c']['fix'] == 'download'                                                                                        # not judged yet: as before
    assert out['d']['fix'] == 'download' and out['d']['kind'] == 'incomplete' and [x['kind'] for x in out['d']['review']] == ['incomplete']
    assert [out[k]['fix'] for k in 'efg'] == ['user'] * 3                                                                       # questions to the owner
    assert [x['status'] for x in json.loads((tmp_path / 'review_queue.json').read_text())] == ['open'] * 8                      # the list itself is not touched


def test_taken_back_and_ordered_again(tmp_path, monkeypatch):
    order = {'a': {'kind': 'chapters', 'by': 'chapter_verdict', 'title': 'A'}}; v = {'a': {'v': 'unprovable', 'ord': '1'}}
    assert go(tmp_path, monkeypatch, order, [E('a')], v)['a']['fix'] == 'download'
    assert V.void_order(A, 'a'); A.export_review(); assert json.loads((tmp_path / 'review.json').read_text()) == {}
    A.rw_json(A.REDOWNLOAD_FILE, order); A.export_review(); assert json.loads((tmp_path / 'review.json').read_text())['a']['fix'] == 'download'


def test_no_verdicts_at_all(tmp_path, monkeypatch):
    for v in ({}, []): assert go(tmp_path, monkeypatch, {}, [E('a')], v)['a']['fix'] == 'download'
