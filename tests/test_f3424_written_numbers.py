"""F3424 (owner 2026-12-30): 'The Best Horror of the Year: Volume Eleven' became 'Volume Eleven', because the written numbers ended at ten."""
import abs_series as Q
import final_check as F


def test_a_label_is_no_title():
    for t in ('Volume Eleven', 'Volume 11', 'Volume Ten', 'Book Twenty', 'Band Zwölf', 'Volume Two', 'Volume Twenty-One', 'Book Thirty'): assert not Q._real_title810(t), t
    for t in ('Thirteen', 'The Volume Eleven Murders', 'Twelve Angry Men', 'Episode Thirteen', 'Station Eleven'): assert Q._real_title810(t), t


def test_the_series_name_stays():
    s = [{'name': 'The Best Horror of the Year', 'sequence': '11'}]
    for t in ('The Best Horror of the Year: Volume Eleven', 'The Best Horror of the Year, Volume 11'): assert not Q.own_title810(t, s, None, t, (t,)), t


def test_final_check_reads_the_number():
    assert F.number('eleven') == '11' and F.RE_VOL.search('The Best Horror of the Year: Volume Eleven')[1] == 'Eleven'


def test_the_final_check_keeps_the_form_of_the_row():
    t, s = 'The Best Horror of the Year: Volume Eleven', [('The Best Horror of the Year', '11')]
    src = [{'by': b, 't': t, 'sub': u, 'au': ['Ellen Datlow'], 'ser': s} for b, u in (('audible', 'Best Horror of the Year Series, Book 11'), ('hardcover', ''))]
    b = F.Book(key='l_i', lang='english', t='The Best Horror of the Year, Volume 11', sub='', au=['Ellen Datlow'], ser=s, out=src, folder={'t': t, 'no': '11', 'ser': 'The Best Horror of the Year'}, raw={'title': t, 'subtitle': '', 'authors': ['Ellen Datlow'], 'series': s})
    assert 'title' not in {f for _, f, *_ in F.look(b)[0]}
