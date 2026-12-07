"""Regress fix round 4 (2026-12-07): F574 leaves a title whose rest is itself split by ':' / ' - ' ('Die Queen: Elizabeth II. - ...');
user decision: '<own series> Prequel / Sequel' as subtitle is an own-series hint and goes (F575, 'Maze Runner Prequel')."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import abs_series as B

S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]


def test_f574_compound_rest_stays():
    q = 'Die Queen: Elizabeth II. - Als Monarchin führte sie ihr Volk in eine neue Zeit und brachte Beständigkeit im Wandel - Romanbiografie'
    assert A.own_prefix_title574(q, S(('Die Queen', '3'))) is None
    assert A.own_prefix_title574('X Saga: Name: Other', S(('X Saga', '1'))) is None
    # the golden cases of the new rule (synthetic batches 75-108)
    for t, ser, r in (('Fit Me Up: Katharinas Geschichte', S(('Fit Me Up', '1')), 'Katharinas Geschichte'),
                      ('Eine Ostseeinsel zum Verlieben: Hühnergottsommer', S(('Eine Ostseeinsel zum Verlieben', '3')), 'Hühnergottsommer'),
                      ('The Tyr: Arrival', S(('The Tyr Trilogy', '1')), 'Arrival'), ('Empire: Commander', S(('Empire Series', '4')), 'Commander')):
        assert A.own_prefix_title574(t, ser) == r, t


def test_f575_own_series_prequel_hint():
    csl = lambda s, ser: B.clean_series_label_subtitle(s, ser, 'English')
    assert csl('Maze Runner Prequel', S(('The Maze Runner', '4'))) == ''
    assert csl('The Wheel of Time Prequel', S(('The Wheel of Time', '0'))) == ''
    assert csl('Maze Runner Prequel', S(('Other Series', '4'))) == 'Maze Runner Prequel'  # not the own series
    assert csl('A Prequel', S(('X', '0'))) == 'A Prequel'
