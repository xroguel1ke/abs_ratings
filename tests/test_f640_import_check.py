"""F640 (import check 2026-12-11): Audible.de series brackets in titles, shop-line subtitles, publisher-line series from Hardcover,
German genre leaves, and a cover ABS could not download fetched here."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import abs_ratings as A
import abs_series as S


def test_shop_series_bracket_cut():
    assert A.title_series_tail('Der nasse Fisch (Die Gereon-Rath-Romane 1)', [{'name': 'Gereon Rath', 'sequence': '1'}]) == 'Der nasse Fisch'
    assert A.title_series_tail('Die Henkerstochter und der Fluch der Pest (Die Henkerstochter-Saga 8)',
                               [{'name': 'Die Henkerstochter-Saga', 'sequence': '8'}]) == 'Die Henkerstochter und der Fluch der Pest'
    # another number, another series, a real bracket: kept
    assert A.title_series_tail('Marlow (Die Gereon-Rath-Romane 7)', [{'name': 'Gereon Rath', 'sequence': '6'}]) is None
    assert A.title_series_tail('Marlow (Die Gereon-Rath-Romane 7)', [{'name': 'Babylon Berlin', 'sequence': '7'}]) is None
    assert A.title_series_tail('Apollo (Rewrite 2)', [{'name': 'Apollo', 'sequence': '2'}]) is None


def test_shop_line_subtitles():
    for s in ('Penguin Classics', 'Der siebte Rath-Roman', 'Der erste Rath-Roman | Vom Autor der Romanvorlage zu Babylon Berlin',
              'Roman - Wer Blaubär mag, wird Qwert lieben!', 'Das Hörspiel zur Prime Video Serie von Sebastian Fitzek'):
        assert S.marketing_subtitle(s), s
    for s in ('Eine Erzählung aus Zamonien', 'Der siebte Sinn', 'Roman einer Kindheit', 'A Hercule Poirot Collection', 'Das Hörspiel'):
        assert not S.marketing_subtitle(s), s


def test_publisher_line_series():
    assert A.RE_PUBLISHER_SERIES640.search('Marvel Classics Comics')
    for s in ('The Invisible Library', 'Gereon Rath', 'Discworld', 'The Library of the Unwritten'):
        assert not A.RE_PUBLISHER_SERIES640.search(s), s


def test_german_genre_leaves():
    A.GENRE_LANGUAGE = 'en'
    assert A._map_genre('Historische Krimis', 'www.audible.de') == 'Historical Mystery'
    assert A._map_genre('Für Hartgesottene', 'www.audible.de') == 'Hard-Boiled'
    assert A._map_genre('Hörspiele & Dramatisierungen', 'www.audible.de') == 'Dramatized'
    assert S._GENRE_SYN_KEYS  # the synonyms load


def test_cover_fetched_here_when_abs_fails(monkeypatch):
    class R:
        def __init__(s, code, content=b'', js=None): s.status_code, s.content, s._js, s.text = code, content, js, ''
        def json(s): return s._js
    posts = []
    def post(url, json=None, files=None, headers=None, timeout=None):
        posts.append(files is not None)
        return R(200, js={'success': True}) if files else R(400)
    monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A.abs_session, 'post', post)
    monkeypatch.setattr(A.requests, 'get', lambda *a, **k: R(200, b'\xff\xd8\xff' + b'0' * 9000))
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None)
    assert A.abs_set_cover('i1', 'k1', 'T', 'https://m.media-amazon.com/x.jpg', 'audible_cover')
    assert posts == [False, True]
    posts.clear()
    monkeypatch.setattr(A.requests, 'get', lambda *a, **k: R(200, b'<html>'))
    assert not A.abs_set_cover('i2', 'k2', 'T', 'https://m.media-amazon.com/x.jpg', 'audible_cover')
    assert posts == [False]
