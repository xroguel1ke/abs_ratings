"""F636 (user 2026-12-09): a series you removed (user_drops.json 'series') is never added again - 'Hoid's Travails' came back on The
Fires of December from its folder name."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import abs_ratings as A

K = 'L_1'


def test_removed_series_not_added_again():
    A.USER_DROPS.clear(); A.USER_DROPS[K] = {'series': ["Hoid's Travails"]}
    cur = [{'name': 'Secret Projects', 'sequence': None}, {'name': 'The Cosmere', 'sequence': None}]
    new = cur + [{'name': "Hoid's Travails", 'sequence': ''}]
    assert A.without_user_dropped_series(K, new, cur) == cur


def test_held_series_and_other_books_untouched():
    A.USER_DROPS.clear(); A.USER_DROPS[K] = {'series': ['Henry Fitzroy']}
    cur = [{'name': 'Henry Fitzroy', 'sequence': '10.5'}]
    new = [{'name': 'Henry Fitzroy', 'sequence': '10.5'}, {'name': 'X', 'sequence': '1'}]
    assert A.without_user_dropped_series(K, new, cur) is new  # still held: not removed by this
    assert A.without_user_dropped_series('L_2', new, []) is new
    A.USER_DROPS.clear()


def test_wired_before_the_write():
    src = open(A.__file__, encoding='utf-8').read()
    assert src.index('without_user_dropped_series(key, abs_updates') < src.index("meta_ok_ = abs_update(iid, key, title, abs_updates")
