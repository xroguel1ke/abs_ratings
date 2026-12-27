"""F3012: the page of an e-book or a drama in the web UI, its two buttons, and the way there."""
import json, os, sys, tempfile
cfg = tempfile.mkdtemp(); os.environ['CONFIG_DIR'] = cfg
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
json.dump({'must_change_password': False, 'ABS_URL': 'http://abs', 'API_TOKEN': 'x', 'LIBRARY_IDS': 'la', 'EBOOK_LIBRARY_IDS': 'le', 'GRAPHIC_AUDIO_LIBRARY_IDS': 'lg', 'MANGA_LIBRARY_IDS': 'lm', 'UI_LANGUAGE': 'en'}, open(os.path.join(cfg, 'settings.json'), 'w'))
json.dump({'la_1': {'title': 'Sound Book', 'status': 'ok', 'author': 'A'}}, open(os.path.join(cfg, 'results.json'), 'w'))
import pytest
from webui import app as W, core

ITEM = lambda i, lib, t: {'id': i, 'libraryId': lib, 'media': {'metadata': {'title': t, 'authors': [{'name': 'Ann Writer'}], 'series': [{'name': 'Row', 'sequence': '3'}], 'genres': ['Fantasy'], 'publishedYear': '2011', 'description': '<p>Words.</p>'}}}
ITS = {'b1': ITEM('b1', 'le', 'Paper Book'), 'd1': ITEM('d1', 'lg', 'Stage Book'), 'm1': ITEM('m1', 'lm', 'Picture Book')}


class R:
    def __init__(s, j, code=200): s.j, s.status_code = j, code
    def json(s): return s.j


@pytest.fixture
def web(monkeypatch):
    x = type('X', (), {})(); x.started, x.asked = [], []
    def get(s, path, timeout=10):
        x.asked.append(path)
        if '/search?' in path: l = path.split('/')[3]; return R({'book': [{'libraryItem': i} for i in ITS.values() if i['libraryId'] == l]})
        i = ITS.get(path.split('/')[-1].split('?')[0]); return R(i) if i else R({}, 404)
    monkeypatch.setattr(core, 'abs_get', get); monkeypatch.setattr(core.RUNNER, 'start', lambda kind, **k: x.started.append((kind, k['dry_run'], k['only_items'])) or ('20260101-000000', None))
    x.c = W.app.test_client()
    with x.c.session_transaction() as s: s['auth'] = True
    return x


@pytest.mark.parametrize('key, title', [('le_b1', 'Paper Book'), ('lg_d1', 'Stage Book')])
def test_f3012_page_and_buttons(web, key, title):
    h = web.c.get('/problem/' + key).get_data(as_text=True); assert title in h and 'Row #3' in h and 'value="scan"' in h and 'value="scan_test"' in h and 'name="asin"' not in h and 'remove_ratings' not in h
    for a, dry in (('scan', False), ('scan_test', True)): assert web.c.post('/problem/' + key, data={'action': a}).status_code == 302 and web.started[-1] == ('item', dry, [key])
    assert web.c.post('/problem/' + key, data={'action': 'apply', 'smart': 'B000000000'}).status_code == 400 and web.c.post('/problem/' + key, data={'action': 'remove_ratings', 'rm_hardcover': 'on'}).status_code == 400 and len(web.started) == 2


def test_f3012_ignored_and_back(web):
    web.c.post('/problem/le_b1', data={'action': 'ignore'}); assert core.overrides()['le_b1']['ignore'] and 'value="unignore"' in web.c.get('/problem/le_b1').get_data(as_text=True)
    web.c.post('/problem/le_b1', data={'action': 'unignore'}); assert 'value="ignore"' in web.c.get('/problem/le_b1').get_data(as_text=True)


@pytest.mark.parametrize('key', ['lm_m1', 'le_nope', 'xx_b1', 'lg_b1', 'le_..%2Fme', 'la_9'])
def test_f3012_nothing_else_has_a_page(web, key): assert web.c.get('/problem/' + key).status_code == 404


def test_f3012_the_search_finds_them(web):
    h = web.c.get('/books?q=book').get_data(as_text=True); assert 'Sound Book' in h and '/problem/le_b1' in h and '/problem/lg_d1' in h and 'lm_m1' not in h
    web.asked.clear(); assert 'Paper Book' not in web.c.get('/books').get_data(as_text=True) and web.c.get('/books?q=b').status_code == 200 and not [a for a in web.asked if 'search' in a]
