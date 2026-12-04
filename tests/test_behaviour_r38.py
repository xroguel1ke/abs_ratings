"""F477 (import 2026-12-04, Murtagh): German shop lines are marketing subtitles; German 'Roman' is a generic subtitle like 'A Novel'"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S
import abs_ratings as A


def test_german_marketing_and_generic():
    assert S.marketing_subtitle('Das große neue Fantasyabenteuer in Eragons Welt. Deutsche Ausgabe')
    assert S.marketing_subtitle('Der neue Roman des Bestsellerautors')
    for real in ('Die Chroniken von Waldsee Trilogie 1-3', 'Harry Potter 7', 'Die Elfen-Saga 4', 'Gesprochen von Rufus Beck', 'Eine dunkle Bedrohung'):
        assert not S.marketing_subtitle(real), real
    assert A.RE_GENERIC_SUBTITLE.fullmatch('Roman') and A.RE_GENERIC_SUBTITLE.fullmatch('Ein Roman')
    assert not A.RE_GENERIC_SUBTITLE.fullmatch('Romane der Zwerge')


def test_german_marketing_narrow():
    assert not S.marketing_subtitle('Das neue Abenteuer von Pettersson und Findus')
    assert not S.marketing_subtitle('Die Rückkehr des Königs. Deutsche Ausgabe')
    assert S.marketing_subtitle('Das große neue Fantasyabenteuer in Eragons Welt. Deutsche Ausgabe')
