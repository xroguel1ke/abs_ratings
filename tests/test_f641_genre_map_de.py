"""F641 (corpus test 2026-12-11: 2430 of 20000 fresh imports kept a German genre): GENRE_MAP_DE covers EVERY node name of audible.de's
category tree (with GENRE_LANGUAGE=en no German genre reaches a book), with audible.com's name for the same node, and German names that
arrive outside map_genre (stored ladders, existing genres, Hardcover tags) are translated too."""
import re

import abs_ratings as A
import abs_series as S

# every node name of audible.de's category tree (api.audible.de catalog/categories, 2026-12-11: 563 nodes) + 4th-level nodes seen in ladders
DE_NODES = [
    '20. Jahrhundert', 'Abenteuer', 'Abenteuer auf See', 'Abenteuer für Frauen', 'Abenteuerreisen', 'Abenteurer & Entdecker',
    'Abenteurer, Entdecker & Survival', 'Abhängigkeit & Genesung', 'Action & Abenteuer', 'Adaptionen', 'Adel', 'Afghanistan- & Irakkrieg',
    'Afrika', 'Afrikanische Sprachen', 'Agressionsbewältigung', 'Akademiker & Spezialisten', 'Aktivismus & soziale Gerechtigkeit',
    'Aktivisten', 'Alternative & Komplementäre Medizin', 'Alternative Geschichte', 'American Football', 'Amerikanischer Bürgerkrieg',
    'Andere Religionen, Praktiken & heilige Texte', 'Anthologien & Kurzgeschichten', 'Anthropologie', 'Antike',
    'Antike, Klassik & Mittelalter', 'Arabisch', 'Arbeitsplatz- & Organisationsverhalten', 'Architektur', 'Archäologie',
    'Arktis & Antarktis', 'Armut & Obdachlosigkeit', 'Arthurianisch', 'Asien', 'Atheismus', 'Auf- & Heranwachsen', 'Australien & Ozeanien',
    'Australien, Neuseeland & Ozeanien', 'Autoren', 'Backen & Desserts', 'Banken & Bankwesen', 'Baseball & Softball', 'Basketball',
    'Beauty, Pflege & Styling', 'Bekannte Köche & Restaurants', 'Belletristik', 'Beziehungen',
    'Beziehungen, Elternschaft & persönliche Entwicklung', 'Bibliotheks- & Museumsforschung', 'Bildung', 'Bildung & Lernen', 'Biografien',
    'Biografien & Erinnerungen', 'Biografien & Memoiren', 'Biografien & Schilderungen', 'Blumen & Zierpflanzen', 'Briefromane',
    'Bräuche & Traditionen', 'Buddhismus', 'Bücher & Bibliotheken', 'Chanukka', 'Chinesisch', 'Christentum', 'Co-Elternschaft',
    'Comedy & Humor', 'Coming of Age', 'Computer & Technologie', 'Cosy Crime', 'Cricket', 'Cyberpunk', 'Darstellende Künste',
    'Data Science', 'Datenschutz & Überwachung', 'Demografie', 'Detektive & Spannung', 'Deutsch als Fremdsprache', 'Deutschland',
    'Die Welt entdecken', 'Diäten, Ernährung & gesunde Ernährung', 'Domestic Thriller', 'Drachen & Fabelwesen', 'Dramatisierungen',
    'Dystopien', 'Dänisch', 'Ehe & Familie', 'Ehe & Langzeitbeziehungen', 'Ein- & Auswanderer', 'Ein- & Auswanderung',
    'Eltern & erwachsene Kinder', 'Elternschaft & Familienleben', 'Emotionen & Gefühle', 'Englisch', 'Entdeckungsreisen',
    'Entführungen & Vermisste Personen', 'Epic Fantasy', 'Erfolg im Beruf', 'Erinnerungen, Tagebücher & Korrespondenzen', 'Erotik',
    'Erster Weltkrieg', 'Erstkontakt', 'Essays', 'Europa', 'Extremsport', 'Fahrzeuge & Transportwesen', 'Familienleben', 'Fantasy',
    'Fantasy & Magie', 'Fantasy Romance', 'Fantasy-Romance', 'Fehlgeburt & Verlust eines Babys', 'Feiertage', 'Feiertage & Festlichkeiten',
    'Ferne Galaxien', 'Fitness, Diät & Ernährung', 'Forensik', 'Fotografie', 'Frankreich', 'Französisch', 'Frauen',
    'Frauen in der Wirtschaft', 'Frauenliteratur', 'Freundschaft', 'Fußball', 'Für Hartgesottene', 'Gartenarbeit & Gartenbau',
    'Gastronomie', 'Geburtstage', 'Gedächtnistraining', 'Geführte Touren', 'Geld & Finanzen', 'Genre-Fiction', 'Gentechnik',
    'Gerontologie', 'Geschichte', 'Geschichte & Kultur', 'Geschichten über Spielzeug', 'Geschlechterforschung', 'Geschwister',
    'Geschäftsentwicklung & Unternehmertum', 'Gesundheit', 'Gesundheit & Wellness', 'Gesundheit von Kindern', 'Gewalt in der Gesellschaft',
    'Golf', 'Griechenland', 'Griechisch', 'Großbritannien', 'Großstadt', 'Großstadtleben', 'Gruselgeschichten', 'Gute-Nacht-Geschichten',
    'Gymnastik & Fitness', 'Halloween', 'Haus & Heim', 'Haushalt & Garten', 'Haustier- & Tierpflege', 'Hebräisch', 'Herrschaftshäuser',
    'Hinduismus', 'Historisch', 'Historische Krimis', 'Historische Liebesromane', 'Historische Romane', 'Historische Thriller',
    'Hobbydetektive', 'Hobbys & Handwerk', 'Horror', 'Humangeographie', 'Humor', 'Humor & Satire', 'Hunde', 'Hygiene & gesundes Leben',
    'Hörspiele & Dramatisierungen', 'Immobilien', 'In der freien Natur', 'Informatik', 'Inhaltserstellung & Soziale Medien',
    'Innenausstattung & Dekoration', 'International', 'Internationale Krimis', 'Irland', 'Islam', 'Italien', 'Italienisch', 'Japanisch',
    'Journalisten, Redakteure & Verleger', 'Judentum', 'Jugendliche & Heranwachsende', 'Justiz', 'Karibik', 'Karibik & Lateinamerika',
    'Katastrophenhilfe', 'Katzen', 'Kinder im Schulalter', 'Kinder-Hörbücher', 'Kinderforschung', 'Kinderreime & Gedichte', 'Klassiker',
    'Kleinstadt- & Landleben', 'Koabhängigkeit', 'Kochen', 'Komiker', 'Kommunikation & soziale Kompetenz', 'Komponisten & Musiker',
    'Komödie', 'Konfliktlösung', 'Koreanisch', 'Kreativität', 'Krieg & Militär', 'Kriminologie', 'Krimis', 'Krimis & Thriller',
    'Kulturell & regional', 'Kulturen & Geografie', 'Kunst', 'Kunst & Literatur', 'Kunst & Unterhaltung', 'Köche',
    'Künstler, Architekten & Fotografen', 'LGBT', 'Laufen & Joggen', 'Lebensmittel & Wein', 'Liebe, Partnersuche & Attraktivität',
    'Liebeskomödie', 'Liebesromane', 'Literatur & Belletristik', 'Literatur des Absurden', 'Lyrik', 'Ländlicher Raum',
    'Magischer Realismus', 'Management & Leadership', 'Marketing & Vertrieb', 'Massenmord', 'Mathematik', 'Medienwissenschaften',
    'Medizin', 'Medizin & Forensik', 'Menschen mit Behinderung', 'Methoden', 'Militär', 'Missbrauch',
    'Mit Videospiel-, Film- & Fernsehbezug', 'Mittel- & Südamerika', 'Mittelalter', 'Modedesigner', 'Modern', 'Moderne', 'Mord',
    'Motorsport', 'Multikulturell', 'Multikulturelle Geschichten', 'Musik', 'Musik & darstellende Künste', 'Märchen', 'Märchen & Mythen',
    'Nachhaltige & umweltfreundliche Lebensweise', 'Nachhaltigkeit & Umweltbewusstsein', 'Naher Osten', 'Naturgeographie',
    'Naturwissenschaften', 'Neuere', 'Niederländisch', 'Noir', 'Nord-, Mittel- & Südamerika', 'Nordamerika', 'Nordisch', 'Obst & Gemüse',
    'Organisiertes Verbrechen', 'Ostern', 'Paranormal', 'Paranormal & Urban Fantasy', 'Persönliche Entwicklung', 'Persönliche Finanzen',
    'Persönlicher Erfolg', 'Pessach', 'Pferde', 'Pferdesport', 'Philanthropie & Wohltätigkeit', 'Philosophen', 'Philosophie', 'Politik',
    'Politik & Aktivismus', 'Politik & Regierungen', 'Politik & Sozialwissenschaften', 'Politik & Spionage',
    'Politik, Gesellschaft & Zeitgeschehen', 'Polizei', 'Polnisch', 'Popularkultur', 'Portugiesisch', 'Postapokalyptisch',
    'Privatdetektive', 'Programmieren & Softwareentwicklung', 'Präsidenten & Staatsoberhäupter', 'Psychologie', 'Psychothriller',
    'Putzen & Ordnen', 'Radfahren', 'Rassismus & Diskriminierung', 'Raub & Diebstahl', 'Recht', 'Recht & Gesetz', 'Regionalkrimis',
    'Reiseliteratur & Erläuterungen', 'Reisen', 'Reisen & Tourismus', 'Religion', 'Religion & Spiritualität', 'Religiöse Studien',
    'Renaissance', 'Romanbiografien', 'Romanbiographien', 'Romanze', 'Russisch', 'Russland', 'Saga', 'Sammelbände & Kurzgeschichten',
    'Sammlungen', 'Satire', 'Schauspiel & Theater', 'Schauspieler', 'Scheidung & Trennung', 'Schreiben & Veröffentlichen',
    'Schwarzer Humor', 'Schwerter & Magie', 'Schwierige Gespräche', 'Science Fiction', 'Science Fiction & Fantasy',
    'Seelische & Geistige Gesundheit', 'Selbstwertgefühl', 'Serbokroatisch', 'Serienmörder', 'Sexpraktiken', 'Sexualverbrechen',
    'Sexuelle & reproduktive Gesundheit', 'Sicherheit & Verschlüsselung', 'Skandinavien', 'Skandinavienkrimis', 'Skandinavische Sprachen',
    'Slawische Sprachen', 'Soziale Aktivisten', 'Soziale Klassen & wirtschaftliche Ungleichheit', 'Soziale Kompetenz', 'Sozialtheorie',
    'Sozialwissenschaften', 'Sozialwissenschaftler & Psychologen', 'Soziologie', 'Space Opera', 'Spanisch', 'Spionage', 'Spiritualität',
    'Sport', 'Sport & Freizeit', 'Sprache, Vokabeln & Grammatik', 'Sprachen lernen', 'Stadtleben', 'Steampunk', 'Stressmanagement',
    'Studienführer & Prüfungsvorbereitung', 'Sucht & Suchtprävention', 'Superhelden', 'Säuglinge & Kleinkinder',
    'Südostasiatische Sprachen', 'Tagebücher & Korrespondenzen', 'Technik', 'Technothriller', 'Tennis', 'Terrorismus', 'Thanksgiving',
    'Thriller', 'Tiere', 'Tod & Sterben', 'Traditionelle Krimis', 'Tragikomödie', 'Tragödie', 'Trauer & Verlust', 'Traumdeutung',
    'Triathlon', 'Trickbetrüger, Hoaxes & Betrugsfälle', 'True Crime', 'Tudor', 'Türkisch', 'Umweltschützer & Naturforscher', 'Ungarisch',
    'Unterhaltung & Darstellende Künste', 'Unterhaltung & Stars', 'Ur- & Frühzeit', 'Urban Fantasy', 'Ureinwohner Amerikas',
    'Valentinstag', 'Vietnamkrieg', 'Viktorianisch', 'Vorstadt', 'Vögel', 'Wassersport', 'Weibliche Detektive', 'Weihnachten',
    'Wein & Getränke', 'Welt', 'Weltraumerkundung', 'Western', 'Wirtschaft', 'Wirtschaft & Karriere', 'Wirtschaftliche Ungleichheit',
    'Wirtschaftskriminalität', 'Wissenschaft', 'Wissenschaft & Technik', 'Wohndesign & Renovierung', 'Zeitgenössische Fantasy',
    'Zeitgenössische Liebesromane', 'Zeitgenössische Literatur', 'Zeitmanagement', 'Zeitreisen', 'Zukunftsstudien', 'Zweiter Weltkrieg',
    'Ökonomie', 'Österreich & Ungarn', 'Übernatürliches',
]
GERMAN = re.compile(r"(?i)[äöüß]|\b(?:und|für|der|die|das|krimis?|romane?|geschichten?|hörspiele?|abenteuer|literatur|klassiker|mittelalter|"
                    r"historische[nr]?|jugend|kinder|liebe|spannung|ratgeber|sachbuch|biografien?|erinnerungen|gesundheit|wissenschaft|"
                    r"technik|bildung|reisen|tiere|frauen|sprachen?|kunst|musik|recht|politik|wirtschaft|geld|haus|garten|sozial\w*)\b")


def test_every_de_node_maps_to_english():
    bad = []
    for n in DE_NODES:
        g = A._map_genre(n, 'www.audible.de')
        if GERMAN.search(g or '') or (g == n and n.lower() not in A.GENRE_MAP_DE and GERMAN.search(n)):
            bad.append((n, g))
        c = S.canonical_genre(g)
        if c and GERMAN.search(c): bad.append((n, c))
    assert not bad, bad
    assert len(DE_NODES) >= 410


def test_com_names_and_library_names():
    m = lambda x: A._map_genre(x, 'www.audible.de')
    assert m('Zeitgenössische Liebesromane') == 'Contemporary Romance' and m('Liebeskomödie') == 'Romantic Comedy'
    assert m('Säuglinge & Kleinkinder') == 'Infants & Toddlers' and m('Informatik') == 'Computer Science'
    assert m('Weibliche Detektive') == 'Women Sleuths' and m('Banken & Bankwesen') == 'Banks & Banking'
    assert m('Beziehungen, Elternschaft & persönliche Entwicklung') == 'Relationships, Parenting & Personal Development'
    assert m('Kinder-Hörbücher') == "Children's Audiobooks" and m('Jugendliche & Heranwachsende') == 'Teen & Young Adult'
    assert m('Zeitgenössische Fantasy') == 'Urban Fantasy'  # the library's name (_GENRE_SYN), not .com's Contemporary Fantasy
    assert m('Historische Krimis') == 'Historical Mystery' and m('Psychologie') == 'Psychological'  # F639 / F640 kept
    assert m('Humor') == 'Humorous' and m('Belletristik') == 'Genre Fiction'
    assert m('Fantasy') == 'Fantasy' and m('Noir') == 'Noir' and m('Religion') == 'Religion'  # same in both languages: no entry
    assert A._map_genre('Zeitgenössische Liebesromane', 'www.audible.com') == 'Zeitgenössische Liebesromane'  # only audible.de


def test_ladders_like_com():
    m = lambda lad: [A._map_genre(x, 'www.audible.de') for x in lad]
    # .de 'Fantasy > Humor' was 'Comedy & Humor' (an umbrella node): the leaf was lost
    assert 'Humorous' in S.rebuild_genres([], [m(['Science Fiction & Fantasy', 'Fantasy', 'Humor'])])
    # 'Belletristik' = .com's 'Genre Fiction' slot: 'Stadtleben' is no Urban Fantasy
    g = S.rebuild_genres([], [m(['Literatur & Belletristik', 'Belletristik', 'Stadtleben'])])
    assert 'Urban Fantasy' not in g and not any(GERMAN.search(x) for x in g)
    g = S.rebuild_genres([], [m(['Liebesromane', 'Zeitgenössische Liebesromane'])])
    assert g == S.rebuild_genres([], [['Romance', 'Contemporary']])
    # a non-fiction root is a non-fiction root (NF_ROOTS) for a .de book too
    assert m(['Geld & Finanzen'])[0] in S.NF_ROOTS and m(['Sport & Freizeit'])[0] in S.NF_ROOTS
    assert m(['Wissenschaft & Technik'])[0] in S.NF_ROOTS and m(['Computer & Technologie'])[0] in S.NF_ROOTS
    assert m(['Kulturen & Geografie'])[0] in S.TOPIC_PARENTS and m(['Märchen & Mythen'])[0] in S.TOPIC_PARENTS


def test_bypass_paths():
    assert A.de_genre_en('Krimis & Thriller') == 'Mystery, Thriller & Suspense'
    assert A.de_genre_en('Weltraumerkundung') == 'Space Exploration'
    assert A.de_genre_en('Western') == 'Western' and A.de_genre_en('Humor') == 'Humor'  # also .com / English names: kept
    assert A.de_genre_en('LitRPG') == 'LitRPG' and A.de_genre_en(None) is None
    old = [['Liebesromane', 'Zeitgenössische Liebesromane'], ['History', 'Europe', 'Western']]
    assert A.de_ladders_en(old) == [['Romance', 'Contemporary Romance'], ['History', 'Europe', 'Western']]
    assert A.de_ladders_en({'ladders': old, 'x': 1})['ladders'][0] == ['Romance', 'Contemporary Romance']
    # Hardcover tags
    add = A.hc_fill_genres(['Mystery'], [('Weibliche Detektive', 50)], 6)
    assert add == ['Women Sleuths']
    # the genre cleanup (existing genres from ABS's own audible.de match / file tags)
    rec = {'id': 'i1', 'lib': 'L', 'title': 'T', 'genres': ['Krimis & Thriller', 'Weibliche Detektive', 'Traditionelle Krimis'], 'tags': set(),
           'language': 'German', 'series': [], 'media_tags': []}
    w = []
    ctx = {'abs_update': lambda *a, **k: w.append((a, k)) or True, 'dry_run': False, 'genre_de_en': A.de_genre_en, 'genre_max': 6}
    S.normalize_genres(ctx, [rec])
    out = rec['genres']
    assert w and out and not any(isinstance(x, str) and GERMAN.search(x) for x in out), (out, w)
    assert "'genre_de_en': de_genre_en" in open(A.__file__, encoding='utf-8').read()
