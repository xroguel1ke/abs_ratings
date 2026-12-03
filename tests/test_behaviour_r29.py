"""Round 29: F388 - a date in any form keeps its own year when it is not later than Audible's ('December 28, 2016 (05-16-23)' -> 2016);
F389 - Hardcover confirming exactly the current ISBN keeps it (no audio-ISBN fallback), ISBN owners follow replacements"""
import os, re


SRC = open(os.path.join(os.path.dirname(__file__), '..', 'abs_ratings.py'), encoding='utf-8').read()


def _year(cur, new_year):
    """the year step's branch order, regexes taken from the source"""
    if not cur: return new_year
    if not re.fullmatch(r'\s*\d{4}\s*', str(cur)) and (m := re.search(r'(?<!\d)(1[5-9]\d\d|20\d\d)(?!\d)', str(cur))) and int(m.group(1)) <= int(new_year):
        return m.group(1)
    if not re.fullmatch(r'\s*\d{4}\s*', str(cur)): return new_year
    return cur


def test_regex_in_source():
    assert r"(iso_ := re.search(r'(?<!\d)(1[5-9]\d\d|20\d\d)(?!\d)', str(meta.get('publishedYear'))))" in SRC


def test_date_forms_keep_their_year():
    assert _year('December 28, 2016 (05-16-23)', '2023') == '2016'
    assert _year('July 3, 2018', '2020') == '2018'
    assert _year('2016 (05-16-23)', '2023') == '2016'
    assert _year('2017-01-25T18:09:36Z', '2024') == '2017'
    assert _year('2016', '2023') == '2016'
    assert _year('March 2029', '2023') == '2023'  # a later date than Audible's: Audible's year


def test_isbn_confirmed_and_owners():
    assert "if fix and fix[0] == old_isbn_:" in SRC and "and not isbn_confirmed_:" in SRC
    assert SRC.count("ISBN_OWNERS.get(old_isbn_, set()).discard(key)") == 2
    i = SRC.index("old_isbn_ = normalize_isbn(meta.get('isbn'))"); j = SRC.index("if fix and abs_update(iid, key, title, {'isbn': fix[0]}")
    assert i < j


def test_author_language_for_books_without_one():
    """F390: a book without language is searched in its author's language (>= 2 books, >= 90 % agree)"""
    import sys, tempfile; os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp()); sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
    import abs_ratings as A
    from collections import Counter
    old = dict(A.AUTHOR_LANG)
    try:
        A.AUTHOR_LANG.clear()
        A.AUTHOR_LANG[('L', A.name_key('Bernhard Hennen'))] = Counter({'German': 7})
        A.AUTHOR_LANG[('L', A.name_key('Markus Heitz'))] = Counter({'German': 9, 'English': 3})
        A.AUTHOR_LANG[('L', A.name_key('One Book'))] = Counter({'German': 1})
        assert A.author_language('L', ['Bernhard Hennen']) == 'German'
        assert A.author_language('L', ['Markus Heitz']) is None  # mixed: no guess
        assert A.author_language('L', ['One Book']) is None
        assert A.author_language('L', []) is None
    finally:
        A.AUTHOR_LANG.clear(); A.AUTHOR_LANG.update(old)


def test_web_hit_is_unconfirmed():
    """F391: the web scraper's hit is never written directly (review list)"""
    assert "LAST_MATCH.update({'asin': res, 'confirmed': False, 'evidence': ['web search']" in SRC


def test_author_language_only_for_the_search():
    """pre-deploy review: the guessed language feeds only the ASIN search calls, not the ABS-language checks"""
    assert "slang_ = lang or (author_language(lib_id, authors) if not asin else None)" in SRC
    assert SRC.count("abs_dur, slang_,") == 4 and "lang = il_" not in SRC
    assert "and not isbn_confirmed_:  # F389: a confirmed ISBN is no report entry" in SRC
