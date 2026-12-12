"""F660A (corpus batch 15 part A, reviews review300_g12 / g13 / g14, code e70ea5f): title and subtitle text rules - one bilingual
blurb / press-quote / award / edition check for the whole subtitle and each part (only the ad tail goes when a real subtitle stands in
front), Audible titles that are the author / a series / a publisher series with the real title in the subtitle, garbled German titles
that name the own series twice, own-series prefixes with ' - ' / '. ' / '#N:' and looser names, own-series title brackets with a loose
name (parent series, possessive, kind words, nested brackets, 'Bd. N'), title tails ('- Das Hörbuch', 'Hörspielklassiker', genre
bracket, 'Das Hörbuch zum Film', 'The Omnibus Edition'), and no credit line promoted to the title."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/f660a_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402


def ser(name, q):
    return [{'name': name, 'sequence': q}]


def aud(name, q):
    return [{'name': name, 'part': q}]


def test_blurb_lines_dropped():
    sc = S.shop_cut642
    for s, lang, au in [('»Ein unvergessliches Buch!« Cólm Toibín', 'german', None),
                        ('»Wenn Loriot Kölner gewesen wäre, dann hätte er wahrscheinlich dieses Buch geschrieben.« Mike Altwicker, WDR4', 'german', None),
                        ('»Überraschende Wendungen!« Freundin', 'german', None),
                        ('‘The Best I’ve Ever Read’ – Andy McNab', 'english', None),
                        ('The highly acclaimed sequel to The Life We Bury', 'english', None),
                        ('Fall in love with this uplifting, romantic read from Della Galton', 'english', None),
                        ('The start of an uplifting, heartwarming series from Della Galton', 'english', None),
                        ('An unforgettable timeslip novel from Alexandra Walsh', 'english', None),
                        ('Age is just a number! A joyful and uplifting read from Kate Galley', 'english', None),
                        ("The utterly heartbreaking and unforgettable timeslip novel from Elena Collins, author of The Witch's Tree", 'english', None),
                        ('From The CWA Historical Dagger Winning Author', 'english', None),
                        ('the shocking 5th novel in the thrilling Dirty Girls series', 'english', None),
                        ('Three sweet romances, perfect for fans of happily-ever-afters from three beloved romance authors', 'english', None),
                        ('The Epic Forbidden Romance Featuring Female Rage and Winged Warhorses, as Seen on BookTok', 'english', None),
                        ('Für Minecraft-Fans und alle, die spannende Abenteuergeschichten lieben', 'german', None),
                        ('Bridgerton-Fans werden diese Reihe lieben', 'german', None),
                        ('Die berauschende neue Reihe vor englischer Adelskulisse geht weiter!', 'german', None),
                        ('Nobelpreis für Literatur 2023', 'german', None),
                        ('Der charmanteste und erbaulichste Roman 2024', 'german', None),
                        ('Roman - Erstmals auf Deutsch', 'german', None),
                        ('Neu übersetzt von Andreas Steinhöfel', 'german', None),
                        ('Mit einer Einführung von Susanne Hantke', 'german', None),
                        ('Eine biografische Meistererzählung vom Autor der "Sternstunden der Menschheit"', 'german', None),
                        ('Wie Cosy Crime auf Urlaub vom Autor von »Der Donnerstagsmordclub«', 'german', None),
                        ('Centenary Edition', 'english', None), ('Fully Dramatized Audio Edition', 'english', None), ('20th-Anniversary Edition', 'english', None),
                        ('romantic suspense meets dead best friend │ Spannungsgeladener Roman', 'german', None),
                        ('Nach einer Figurenwelt von Janosch', 'german', None)]:
        assert sc(s, lang, au) == '', s
    # the '<adjective> read from <name>' form needs an ad word or the book's author
    assert sc('A True Story from Nazi Germany', 'english') == 'A True Story from Nazi Germany'
    assert sc('More stories from the author of Sherlock Holmes', 'english') == ''
    assert sc('"A Christmas Carol" Continues', 'english') == '"A Christmas Carol" Continues'
    assert sc('40 songs, eine geschichte | Deutsche Ausgabe. Autobiografie', 'german') == '40 songs, eine geschichte'
    assert sc('Dunkle Materie, Schwarze Löcher, Zeitreisen – Wie die Wissenschaft das Unerklärliche erklärt | Vom Autor von »(Fast) Alles einfach erklärt«', 'german') \
        == 'Dunkle Materie, Schwarze Löcher, Zeitreisen – Wie die Wissenschaft das Unerklärliche erklärt'
    assert A.new_book_subtitle('Roman - Das große Epos vom Autor der Weltbestsellerserie THE EXPANSE', [], [], 'german', 'Der Glaube der Bestien') == ''
    assert sc('Mentale Tricks für Klarheit im Kopf | Vom Bestsellerautor und Mentalisten Timon Krause | Psychologie-Hacks', 'german') == 'Mentale Tricks für Klarheit im Kopf'
    assert sc('Shortlisted for the HWA Gold Crown, from the bestselling author of The Raven Scholar', 'english') == ''
    assert sc('Die Biografie - Der New York Times-Bestseller Nr.1 vom Autor der Weltbestseller zu Steve Jobs und Elon Musk', 'german') == 'Die Biografie'
    assert sc('A Cornish Story from Della Galton', 'english', ['Della Galton']) == ''
    assert sc('A Cornish Story from Della Galton', 'english', ['Kate Galley']) == 'A Cornish Story from Della Galton'


def test_blurb_tail_only():
    sc = S.shop_cut642
    assert sc("Twelve Drinks that Changed My Life - 'The most honest, helpful and perceptive book I've ever read about alcohol, and also the funniest' Josh Widdicombe",
              'english') == 'Twelve Drinks that Changed My Life'
    assert sc("England's 2003 Rugby World Cup Win, As Told By The Team - WINNER OF RUGBY BOOK OF THE YEAR", 'english') == "England's 2003 Rugby World Cup Win, As Told By The Team"
    assert sc('Scandals, Triumph, Turmoil and Succession at the heart of Dunnes Stores SHORTLISTED FOR THE IRISH BOOK AWARDS 2025', 'english') \
        == 'Scandals, Triumph, Turmoil and Succession at the heart of Dunnes Stores'
    assert sc('A Sister’s Battle to Uncover the Truth - Non-Fiction Book of the Year 2025, An Post Irish Book Awards', 'english') == 'A Sister’s Battle to Uncover the Truth'
    assert sc("Radio 4 Book of the Week, How Egypt's Despots and Dreamers Drove the Rise and Fall", 'english') == "How Egypt's Despots and Dreamers Drove the Rise and Fall"
    assert sc('Twenty-Fifth Anniversary Edition: The Trouble with Gold Stars, Incentive Plans', 'english') == 'The Trouble with Gold Stars, Incentive Plans'
    assert sc('Wie aus dem ewigen Miesmacher ein Verbündeter wird. Überarbeitete und erweiterte Neuausgabe', 'german') == 'Wie aus dem ewigen Miesmacher ein Verbündeter wird'
    # a quote followed by more text is a real subtitle
    s = '"Darf sich ein Mensch für die Wahrheit töten lassen?" Eine Textauswahl aus Briefen und Werk, zusammengestellt und kommentiert von Axel Grube.'
    assert sc(s, 'german') == s
    # new-book subtitle: the front of an award / ad tail line stays (g12 #203 / #206 over-cut)
    nbs = A.new_book_subtitle
    assert nbs("England's 2003 Rugby World Cup Win, As Told By The Team - WINNER OF RUGBY BOOK OF THE YEAR", [], [], 'english', 'The Boys of Winter') \
        == "England's 2003 Rugby World Cup Win, As Told By The Team"
    assert nbs('My Life with Tourette’s - The funny and moving autobiography, now a BAFTA award-winning film', [], [], 'english', 'I Swear') == 'My Life with Tourette’s'


def test_title_tails():
    tt = A.title_tail653
    assert tt('Das Leben ist zu kurz für später - Das Hörbuch') == 'Das Leben ist zu kurz für später'
    assert tt('Lady by Chance (Historical Regency Romance)') == 'Lady by Chance'
    assert tt('Royal Blooded 1-3: The Omnibus Edition') == 'Royal Blooded 1-3'
    assert tt('Die Schule der magischen Tiere Erstausstattung 3: Das Hörbuch zum Film') == 'Die Schule der magischen Tiere Erstausstattung 3'
    assert tt('Die unlangweiligste Schule der Welt 1: Die unlangweiligste Schule der Welt 1: Das Hörbuch zum Film') == 'Die unlangweiligste Schule der Welt 1'
    assert tt('DAS NETZWERK: Eine Hörbuchserie von Marius Erdmann') == 'DAS NETZWERK'
    assert tt('Madita 2. Madita und Pims. Hörspielklassiker') == 'Madita 2. Madita und Pims'
    # a one-word genre bracket / a real title stays
    assert tt('Love Song (Romance)') == 'Love Song (Romance)'
    assert tt('Das Hörbuch') == 'Das Hörbuch'


def test_brand_titles():
    bt = A.brand_title660a
    assert bt('Otfried Preussler', 'Hotzeplotz, Folge 3', ser('Der Räuber Hotzenplotz', '3'), ['Erich Vock', 'Otfried Preussler']) == ('Hotzeplotz 3', None)
    assert bt('Sterling Biographies', 'Eleanor Roosevelt', [], ['Victoria Garrett Jones']) == ('Eleanor Roosevelt', 'Sterling Biographies')
    assert bt('Der Aufstieg des Verschlingers', 'Das Herz des Drachens: Ein LitRPG-Abenteuer', aud('Der Aufstieg des Verschlingers', '4'), ['KrazeKode']) \
        == ('Das Herz des Drachens', None)
    assert bt('Löwenzahn', 'Der Tag als Fritz ein Papa war, Episode 17', aud('Löwenzahn', '17'), ['Kai Rönnau']) == ('Der Tag als Fritz ein Papa war', None)
    assert bt('DAS NETZWERK', 'Dritter Teil: DER GEKOPPELTE', aud('Das Netzwerk', '3'), ['Marius Erdmann']) == ('DER GEKOPPELTE', None)
    assert bt('Freiherr Walewski - Der Letzte seines Stamms', 'Todgeweiht 4', aud('Freiherr Walewski - Der Letzte seines Stamms', '4'), ['Vasily Mahanenko']) \
        is None  # '<word> <own number>' stays a label here (series-label matching decides it)
    assert bt('Donald Hall', 'Prose and Poetry', [], ['Donald Hall']) is None
    assert bt('Serendipity Collection', 'Four Love Triangles with a Full Epilogue', [], ['X Y']) is None
    assert bt('Tachyon', 'Das Schiff | Wissenschaftlich fundierte Science Fiction vom Großmeister Morris', aud('Tachyon', '2'), ['Brandon Q. Morris']) == ('Das Schiff', None)
    assert bt("Dad's Army", 'Complete Radio Series Two', aud("Dad's Army", '2'), ['Jimmy Perry']) is None
    assert bt('Secret Wishes', 'Step Four', aud('Secret Wishes', '4'), ['X Y']) is None
    assert bt('Japanese Classics', 'Time-Honored Recipes for the Modern Kitchen', [], ['X Y']) is None
    assert bt('Andy Rooney', '60 Years of Wisdom and Wit', [], ['Andy Rooney']) is None
    assert bt('Alien', 'The Official Movie Novelization', aud('Alien', '2'), ['Alan Dean Foster']) is None
    assert bt('Der Ehrenkodex des Jägers', 'Eine fortlaufende Fantasy-Buchreihe', aud('Der Ehrenkodex des Jägers', '7'), ['X Y']) is None
    assert bt('Temptation', 'The Aftermath', aud('Temptation', '2'), ['X Y']) == ('The Aftermath', None)
    assert bt('Ein Ausgestoßener in einer anderen Welt', '(Ein Fantasy-LitRPG-Abenteuer, Buch 6)–Teuflischer Wahnsinn', aud('Ein Ausgestoßener in einer anderen Welt', '6'), ['X Y']) is None
    assert bt('Mother of Learning', 'Mother of Learning, Book 3', ser('Mother of Learning', '3'), ['Domagoj Kurmaić']) is None
    assert bt('Sir Hereward and Mister Fitz', 'Stories of the Witch Knight and the Puppet Sorcerer', ser('Sir Hereward and Mister Fitz', '1-9'), ['Garth Nix']) is None
    # volume 1 named like its series, a tagline / credit subtitle, a normal title: unchanged
    assert bt('Nevermoor', 'The Trials of Morrigan Crow', ser('Nevermoor', '1'), ['Jessica Townsend']) is None
    assert bt('Wyrm', 'A LitRPG Adventure', ser('Wyrm', '2'), ['X Y']) is None
    assert bt('Konfuzius', 'Konfuzius, Buch 3', [], ['Konfuzius', 'Richard Wilhelm']) is None
    assert bt('Die Störung 2', 'Die Antwort', ser('Die Störung', '2'), ['Brandon Q. Morris']) is None
    # F652's promotion never takes a credit line
    assert A.series_num_title652('Jetzt wird geschlafen, Freunde! Gutenachtgeschichten mit Tiger und Bär 3',
                                 ser('Jetzt wird geschlafen, Freunde! Gutenachtgeschichten mit Tiger und Bär', '3'), 'Nach einer Figurenwelt von Janosch') is None
    assert A.series_num_title652('Die Störung 2', ser('Die Störung', '2'), 'Die Antwort') == 'Die Antwort'


def test_garbled_titles():
    g = A.garbled_title660a
    assert g('Zwischen Knödel und KTU - deftige Krimis aus der Pfalz: Paula Stern ermittelt (Band 1-3) - Paula Stern ermittelt',
             ser('Paula Stern [German Edition]', '1-3')) == 'Zwischen Knödel und KTU'
    assert g('Küsten-Krimi-Serie: Marie Geisler ermittelt (Band 1-3) - Marie Geisler ermittelt', ser('Marie Geisler', '1-3')) \
        == 'Küsten-Krimi-Serie: Marie Geisler ermittelt'
    assert g('Zeit der Entscheidung. Woodwalkers - Die Rückkehr. Das Hörspiel - Staffel 2, Band 6', ser('Woodwalkers - Die Rückkehr', '12')) == 'Zeit der Entscheidung'
    assert g('Die Auserwählten - Maze Runner 2: Maze Runner: Die Auserwählten - In der Brandwüste', ser('Maze Runner', '2')) \
        == 'Die Auserwählten - In der Brandwüste'
    assert g('Die Auserwählten - In der Brandwüste', ser('Maze Runner', '2')) is None


def test_own_prefixes():
    p = A.own_prefix660a
    assert p('Seaport Secrets 33 - Der große Geisterjäger', ser('Seaport Secrets', '33')) == 'Der große Geisterjäger'
    assert p('Steinbach und Wagner 4. Das Flehen der Toten', ser('Steinbach und Wagner', '4')) == 'Das Flehen der Toten'
    assert p('Serpentis 2. Gleis der Finsternis', ser('Serpentis', '2')) == 'Gleis der Finsternis'
    assert p('Die Schule der magischen Tiere ermittelt 1: Der grüne Glibber-Brief', ser('Die Schule der magischen Tiere ermittelt Neuausgabe', '1')) \
        == 'Der grüne Glibber-Brief'
    assert p('Pride High, Book 1: Red', ser('Pride', '1')) == 'Red'
    assert p('Michel aus Lönneberga 2. Michel muss mehr Männchen machen', ser('Michel aus Lönneberga [Hörspiele]', '')) == 'Michel muss mehr Männchen machen'
    # another number, another series, a tagline rest
    assert p('Seaport Secrets 32 - Der große Geisterjäger', ser('Seaport Secrets', '33')) is None
    assert p('SpongeBob Schwammkopf 50 - Jubiläumsedition', ser('SpongeBob Schwammkopf', '50')) is None
    assert p('Die Stinky & Dirty Show! Die komplette 1. Staffel', ser('Die Stinky & Dirty Show!', '1')) is None
    assert p('Catch 22 - A Novel', ser('Catch', '22')) is None
    assert p('Das Dorf 9 - Verirrt im blassen Wald', ser('Die Stadt', '9')) is None


def test_own_brackets():
    b = A.own_bracket660a
    assert b('Fatales Vermächtnis (Ulldart 9)', ser('Ulldart. Zeit des Neuen', '3')) == 'Fatales Vermächtnis'
    assert b('Hector und die Geheimnisse der Liebe (Hectors Abenteuer 2)', ser('Hector', '2')) == 'Hector und die Geheimnisse der Liebe'
    assert b('DIE SUCHE NACH EL DORADO (Jack Reilly 3)', ser('Jack Reilly Abenteuer', '3')) == 'DIE SUCHE NACH EL DORADO'
    assert b('Ritter Sockenherz, Mission: Dreirad, Der falsche Pilz (Der kleine Rabe Socke - Hörspiele zur TV Serie 3)',
             ser('Der kleine Rabe Socke - Das Hörspiel zur TV-Serie', '3')) == 'Ritter Sockenherz, Mission: Dreirad, Der falsche Pilz'
    assert b('Ein Grund Zum Töten (Jack Widow: (German Translations) 3)', ser('Jack Widow (German Edition)', '3')) == 'Ein Grund Zum Töten'
    assert b('Froststerne (Romantasy-Trilogie, Bd. 1)', ser('Froststerne', '1')) == 'Froststerne'
    assert b('Curse of the Mummy\'s Tomb (Classic Goosebumps #6)', ser('Goosebumps', '5') + ser('Classic Goosebumps', '6')) == "Curse of the Mummy's Tomb"
    assert b('Neid (Opcop-Gruppe 3)', ser('Europol', '3')) == 'Neid'
    assert b('Deep Cut Love (Wide Land 1)', ser('Wide Land: Season One', '')) == 'Deep Cut Love'
    # a bracket that is part of the title / another number / a part marker stays
    assert b('Neid (Opcop-Gruppe 4)', ser('Europol', '3')) is None
    assert b('The Long Night (Part 2)', ser('Night', '2')) is None
    assert b('From the Oasthouse: The Alan Partridge Podcast (Series 4)', ser('From the Oasthouse', '4')) is None
    assert b('Hector und die Liebe (Hectors Abenteuer 2)', []) is None
    assert b('Jack Reilly (Jack Reilly 3)', ser('Jack Reilly', '3')) is None
