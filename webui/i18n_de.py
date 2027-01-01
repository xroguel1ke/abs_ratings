"""German translation of the web UI (English source text -> German). Missing entries are shown in English."""
from webui.i18n import add

# --- settings: field labels + help, groups, sections, providers (webui/core.py FIELDS/SECTIONS/PROVIDERS) ---
add({
    'Connection': 'Verbindung', 'Run': 'Lauf', 'Sources': 'Quellen', 'Metadata': 'Metadaten', 'Series & authors': 'Reihen & Autoren',
    'Logs': 'Logs', 'Schedule': 'Zeitplan', 'Notifications': 'Benachrichtigungen', 'Interface': 'Oberfläche',
    'Audiobookshelf URL': 'Audiobookshelf-URL', 'e.g. http://192.168.50.16:13378': 'z.B. http://192.168.50.16:13378',
    'ABS API token': 'ABS-API-Token', 'ABS: Settings → Users → API token': 'ABS: Einstellungen → Benutzer → API-Token',
    'Libraries': 'Bibliotheken', 'Which ABS libraries are processed': 'Welche ABS-Bibliotheken bearbeitet werden', 'E-book libraries': 'E-Book-Bibliotheken', 'Manga libraries': 'Manga-Bibliotheken', 'Volumes of manga series: title, number, year, publisher, description and cover from Wikipedia, Apple Books and AniList. Nothing else touches these libraries': 'Bände von Manga-Reihen: Titel, Nummer, Jahr, Verlag, Beschreibung und Cover von Wikipedia, Apple Books und AniList. Sonst fasst nichts diese Bibliotheken an', 'Graphic Audio libraries': 'Graphic-Audio-Bibliotheken', 'Dramatized audiobooks (GraphicAudio): book data from the publisher, Audible and your other libraries. Their own step after every scan; the rules and lists of the other libraries do not see them': 'Hörspielfassungen (GraphicAudio): Buchdaten vom Verlag, von Audible und aus deinen anderen Bibliotheken. Eigener Schritt nach jedem Scan; die Regeln und Listen der anderen Bibliotheken sehen sie nicht', 'Missing volumes: also series held only as e-books': 'Fehlende Bände: auch Reihen, die nur als E-Book da sind', "Their audiobooks count as missing (all volumes Audible has in the e-books' language). Needs e-book libraries": 'Ihre Hörbücher gelten als fehlend (alle Bände, die Audible in der Sprache der E-Books hat). Braucht E-Book-Bibliotheken', 'Processed after every scan: ratings from Hardcover and Goodreads only (no Audible), book data from the matching audiobook, first-publication year': 'Nach jedem Scan bearbeitet: Bewertungen nur von Hardcover und Goodreads (kein Audible), Buchdaten vom passenden Hörbuch, Jahr der Erstveröffentlichung',
    'ABS timeout (s)': 'ABS-Timeout (s)',
    'Scheduled scans as test run only': 'Geplante Scans nur als Testlauf',
    'On = nothing is written to ABS, changes are only planned': 'An = nichts wird in ABS geschrieben, Änderungen werden nur geplant',
    'Books per scan': 'Bücher pro Scan', 'Picked at random from all due books of all libraries': 'Zufällig aus allen fälligen Büchern aller Bibliotheken',
    'Refresh after (days)': 'Auffrischen nach (Tage)', '0 = every book is due (one complete pass, also in maintenance mode)': '0 = jedes Buch ist fällig (ein kompletter Durchlauf, auch im Wartungsmodus)',
    'Refresh new releases more often': 'Neue Releases öfter auffrischen',
    'New releases gain many ratings at first: Audible, Hardcover and Goodreads are refreshed sooner (also after 5 misses)': 'Neue Releases bekommen anfangs viele Bewertungen dazu: Audible, Hardcover und Goodreads werden früher aufgefrischt (auch nach 5 Fehlversuchen)',
    'New release = released within (days)': 'Neues Release = erschienen innerhalb von (Tagen)', 'Release date from Audible': 'Erscheinungsdatum von Audible',
    'Refresh new releases after (days)': 'Neue Releases auffrischen nach (Tagen)',
    # F922
    'Mass-change brake': 'Massenänderungs-Bremse', 'Empty entry': 'Leerer Eintrag',
    'The same book stands at: %(p)s': 'Dasselbe Buch steht hier: %(p)s', 'The folder of this book is there, ABS still calls it missing.': 'Der Ordner dieses Buchs ist da, ABS führt es trotzdem als fehlend.',
    'The folder of this book is gone, only its empty entry is left in ABS.': 'Der Ordner dieses Buchs ist weg, in ABS steht nur noch der leere Eintrag.',
    'It was not removed: %(u)s would lose the reading or listening progress. Set the progress at the other entry of the book, then this one goes by itself; or delete it in ABS.':
        'Er wurde nicht entfernt: %(u)s würde den Lese- oder Hörfortschritt verlieren. Setz den Fortschritt beim anderen Eintrag des Buchs, dann verschwindet dieser von selbst; oder lösch ihn in ABS.',
    'It was not removed: it is in %(u)s. Put the other entry of the book there, then this one goes by itself; or delete it in ABS.':
        'Er wurde nicht entfernt: Er steht in %(u)s. Nimm den anderen Eintrag des Buchs dort auf, dann verschwindet dieser von selbst; oder lösch ihn in ABS.',
    'Your own values belong to one of several entries of this book, the tool cannot tell which one. Delete the empty entry in ABS when they are right.':
        'Deine eigenen Angaben gehören zu einem von mehreren Einträgen dieses Buchs, das Tool kann nicht erkennen, zu welchem. Lösch den leeren Eintrag in ABS, wenn dort alles stimmt.',
    'Your own values could not be written to the other entry of the book. The tool tries it again.': 'Deine eigenen Angaben konnten nicht in den anderen Eintrag des Buchs geschrieben werden. Das Tool versucht es wieder.',
    'It was a single file without a folder of its own. ABS cannot check that: please delete the entry in ABS.': 'Es war eine einzelne Datei ohne eigenen Ordner. Das kann ABS nicht prüfen: Bitte lösch den Eintrag in ABS.',
    'Please look into the folder: %(p)s': 'Bitte schau in den Ordner: %(p)s', 'It lies in the folder of another book, ABS takes both for one: %(p)s': 'Es liegt im Ordner eines anderen Buchs, ABS hält beide für eines: %(p)s',
    'The ABS access of the tool may not delete entries: give its user the right to delete, or delete the entry in ABS.': 'Der ABS-Zugang des Tools darf keine Einträge löschen: Gib seinem Benutzer das Recht zu löschen, oder lösch den Eintrag in ABS.',
    'The tool cannot read the progress of all users: its ABS access needs an administrator. Nothing is removed until then.': 'Das Tool kann den Fortschritt der Benutzer nicht vollständig lesen: Sein ABS-Zugang braucht einen Administrator. Bis dahin wird nichts entfernt.',
    '%(n)s books of this library have no folder and stand nowhere else. Perhaps a disk is not there. Nothing is removed until fewer are missing.':
        '%(n)s Bücher dieser Bibliothek haben keinen Ordner und stehen auch sonst nirgends. Vielleicht fehlt eine Festplatte. Es wird nichts entfernt, bis weniger fehlen.',

    'Stops a rule that suddenly overwrites a field of very many older books (within 24 h: title, series, narrators, ASIN from 40 books, other fields from 100, more in big libraries). The rest waits for you on the review list. For big changes you want, untick it when you start that scan':
        'Stoppt eine Regel, die plötzlich ein Feld bei sehr vielen älteren Büchern überschreibt (in 24 Stunden: Titel, Reihe, Sprecher, ASIN ab 40 Büchern, andere Felder ab 100, in großen Bibliotheken mehr). Der Rest wartet auf der Prüfliste auf dich. Für große Änderungen, die du willst, beim Start dieses Scans den Haken entfernen',
    'Untick it for a wave of changes you start on purpose: this scan then writes everything and releases what is held back': 'Für eine gewollte Änderungswelle den Haken entfernen: dieser Scan schreibt dann alles und gibt Zurückgehaltenes frei',
    'Released: the next scans write these changes.': 'Freigegeben: Die nächsten Scans schreiben diese Änderungen.',
    'The changes stay held back.': 'Die Änderungen bleiben zurückgehalten.', 'all fields': 'alle Felder',
    'The rule "%(r)s" wants to change the field "%(f)s" of %(n)s more books (%(l)s were changed already, stopped %(s)s).': 'Die Regel "%(r)s" will das Feld "%(f)s" bei weiteren %(n)s Büchern ändern (%(l)s sind schon geändert, gestoppt am %(s)s).',
    'That is far more than usual, so the rest was stopped: a source may deliver nonsense or a rule may be wrong. Examples: %(e)s': 'Das sind viel mehr als üblich, deshalb wurde der Rest gestoppt: Vielleicht liefert eine Quelle Unsinn oder eine Regel ist falsch. Beispiele: %(e)s',
    'Apply: the changes are right - the next scans write them. Discard: they stay held back for 30 days; the ones already written can be undone in the history. Without an answer they are dropped after 7 days.':
        'Übernehmen: Die Änderungen sind richtig, die nächsten Scans schreiben sie. Verwerfen: Sie bleiben 30 Tage zurückgehalten; schon geschriebene lassen sich im Verlauf rückgängig machen. Ohne Antwort werden sie nach 7 Tagen verworfen.',
    'ABS backup before real scans': 'ABS-Backup vor echten Scans',
    'Creates an ABS backup before a scan without DRY_RUN (at most one per 24 h); if it fails nothing is written': 'Legt vor einem Scan ohne DRY_RUN ein ABS-Backup an (höchstens eins pro 24 h); schlägt es fehl, wird nichts geschrieben',
    'Extra pause between books (s)': 'Zusätzliche Pause zwischen Büchern (s)',
    'Every source has its own minimum interval, so 0 is safe and fastest': 'Jede Quelle hat ihren eigenen Mindestabstand, 0 ist daher sicher und am schnellsten',
    'Re-check books without ratings (days)': 'Bücher ohne Bewertungen erneut prüfen (Tage)',
    'Log level': 'Log-Level', 'DEBUG only for troubleshooting (much bigger logs)': 'DEBUG nur zur Fehlersuche (viel größere Logs)',
    'Keep logs (days)': 'Logs aufbewahren (Tage)', 'Older logs and planning files are deleted': 'Ältere Logs und Planungsdateien werden gelöscht',
    'Audible stores': 'Audible-Shops', 'An ASIN is searched in these stores': 'In diesen Shops wird eine ASIN gesucht',
    'Use the Audible API': 'Audible-API verwenden', 'Off = read web pages only (not recommended)': 'Aus = nur Webseiten lesen (nicht empfohlen)',
    'Interval Audible API (s)': 'Abstand Audible-API (s)', 'Interval Audible web page (s)': 'Abstand Audible-Webseite (s)',
    'Same-book runtime tolerance (%)': 'Laufzeit-Toleranz gleiches Buch (%)',
    'Only decides whether the ASIN still names the same BOOK (another recording can be 12-16 % longer). Lower values lose correct matches. Narrator, publisher, year and cover need the runtime within 10 min anyway': 'Entscheidet nur, ob die ASIN noch dasselbe BUCH meint (eine andere Aufnahme kann 12-16 % länger sein). Kleinere Werte verlieren richtige Treffer. Sprecher, Verlag, Jahr und Cover brauchen ohnehin eine Laufzeit auf 10 min genau',
    'Same-book runtime tolerance (min)': 'Laufzeit-Toleranz gleiches Buch (min)', 'Both limits must be exceeded': 'Beide Grenzen müssen überschritten sein',
    'Use Hardcover': 'Hardcover verwenden',
    'Paid Hardcover plan': 'Bezahltes Hardcover-Abo',
    'Off = free plan: at most 5000 requests per day. On = 50000 per day. Both 60 per minute': 'Aus = Free-Plan: höchstens 5000 Anfragen pro Tag. An = 50000 pro Tag. Beide 60 pro Minute',
    'Hardcover API token': 'Hardcover-API-Token', 'hardcover.app → Settings → API': 'hardcover.app → Settings → API',
    'Interval Hardcover (s)': 'Abstand Hardcover (s)', 'Hardcover allows 60 requests per minute': 'Hardcover erlaubt 60 Anfragen pro Minute',
    'Use Goodreads': 'Goodreads verwenden',
    'Experimental: Goodreads blocks bots quickly. At the first block Goodreads is stopped for the scan': 'Experimentell: Goodreads sperrt Bots schnell. Bei der ersten Sperre wird Goodreads für den Scan beendet',
    'Goodreads searches per scan': 'Goodreads-Suchen pro Scan',
    'Goodreads book pages per scan': 'Goodreads-Buchseiten pro Scan',
    'Goodreads: imitate a browser signature': 'Goodreads: Browser-Signatur nachahmen',
    'Sends the network signature of Chrome (curl_cffi, no browser). Your choice and risk: Goodreads does not want bots. Budgets and the stop at a block stay': 'Sendet die Netzwerk-Signatur von Chrome (curl_cffi, kein Browser). Deine Entscheidung und dein Risiko: Goodreads will keine Bots. Budgets und der Stopp bei einer Sperre bleiben',
    'Book page first (allowed by Goodreads robots.txt), but a bot check comes after 3-7 pages; then only the search is used for the rest of the scan': 'Zuerst die Buchseite (laut robots.txt von Goodreads erlaubt), nach 3-7 Seiten kommt aber eine Bot-Prüfung; danach nur noch die Suche für den Rest des Scans',
    'Fallback when no book page helps. Remembered books do not count. Safe so far: about 25 per night': 'Ausweichweg, wenn keine Buchseite hilft. Gemerkte Bücher zählen nicht. Bisher sicher: etwa 25 pro Nacht',
    'Interval Goodreads (s)': 'Abstand Goodreads (s)', 'Pause after a Goodreads block (s)': 'Pause nach einer Goodreads-Sperre (s)',
    'Pauses before Goodreads is skipped': 'Pausen, bevor Goodreads übersprungen wird', '0 = stop at the first block (recommended)': '0 = bei der ersten Sperre aufhören (empfohlen)',
    'Re-check books without Goodreads (days)': 'Bücher ohne Goodreads erneut prüfen (Tage)',
    'Goodreads book page first': 'Goodreads: zuerst die Buchseite',
    'Off = read the rating from the search list only': 'Aus = Bewertung nur aus der Suchliste lesen',
    'Order in the rating block': 'Reihenfolge im Bewertungsblock', 'Comma separated, e.g. audible,hardcover,goodreads': 'Kommagetrennt, z.B. audible,hardcover,goodreads',
    'Set missing covers': 'Fehlende Cover setzen', 'Only for a verified ASIN': 'Nur bei verifizierter ASIN',
    'When ABS has no cover: for every ASIN the match accepted (as for ratings)': 'Wenn ABS kein Cover hat: bei jeder akzeptierten ASIN (wie bei den Bewertungen)',
    'Replace existing covers': 'Vorhandene Cover ersetzen',
    'Only for a verified ASIN (same recording); the old cover is backed up and can be restored': 'Nur bei verifizierter ASIN (gleiche Aufnahme); das alte Cover wird gesichert und kann wiederhergestellt werden',
    'Genre language': 'Genre-Sprache', 'en = translate German Audible genres, keep = unchanged': 'en = deutsche Audible-Genres übersetzen, keep = unverändert',
    'Merge series automatically': 'Reihen automatisch zusammenführen', 'Only safe cases; uncertain ones go to the review list': 'Nur sichere Fälle; unsichere kommen in die Prüfliste',
    'Unify author spellings': 'Autoren-Schreibweisen vereinheitlichen', 'Keep only real authors': 'Nur echte Autoren behalten', 'Clean up genres': 'Genres bereinigen',
    'One spelling per genre (the most used one); number-only and foreign-script genres are removed from English/German books':
        'Eine Schreibweise pro Genre (die häufigste); reine Zahlen und Genres in fremder Schrift werden bei englischen/deutschen Büchern entfernt',
    'Removes illustrators, translators, editors, forewords … from the author field (only when a real author remains); never taken from Audible': 'Entfernt Illustratoren, Übersetzer, Herausgeber, Vorworte … aus dem Autorenfeld (nur wenn ein echter Autor bleibt); werden nie von Audible übernommen',
    'Remove empty authors': 'Leere Autoren entfernen',
    'Deletes only ABS authors without a single book (left-overs after merges); books are never deleted': 'Löscht nur ABS-Autoren ohne ein einziges Buch (Reste nach Zusammenführungen); Bücher werden nie gelöscht',
    'Create the library report': 'Bibliotheks-Report erstellen', 'Set lock_series after a merge': 'lock_series nach Zusammenführung setzen',
    'Old variant, not recommended': 'Alte Variante, nicht empfohlen',
    'Language': 'Sprache', 'English (default) or Deutsch': 'English (Standard) oder Deutsch',
    'Main source: ASIN, ratings, metadata, cover': 'Hauptquelle: ASIN, Bewertungen, Metadaten, Cover',
    'Ratings and print ISBN': 'Bewertungen und Print-ISBN', 'Ratings – experimental': 'Bewertungen – experimentell',
})

# --- statuses, labels, coverage rows, caches (app.py / core.py) ---
add({
    'Not found': 'Nicht gefunden', 'Error': 'Fehler', 'Other edition': 'Andere Ausgabe', 'No ratings yet': 'Noch keine Bewertungen',
    'OK': 'OK', 'Ignored': 'Ignoriert',
    'Scan': 'Scan', 'Series & report only': 'Nur Reihen & Report', 'Single book': 'Einzelnes Buch', 'Apply test run': 'Testlauf übernehmen',
    'ASIN': 'ASIN', 'Cover': 'Cover', 'Series': 'Reihe', 'Narrators': 'Sprecher', 'Description': 'Beschreibung', 'Author': 'Autor',
    'Genres': 'Genres', 'Publisher': 'Verlag', 'Year': 'Jahr', 'ISBN': 'ISBN', 'Ratings': 'Bewertungen',
    'Audible ratings': 'Audible-Bewertungen', 'Goodreads ratings': 'Goodreads-Bewertungen', 'Hardcover': 'Hardcover',
    'Hardcover IDs': 'Hardcover-IDs', 'Goodreads pages': 'Goodreads-Seiten', 'Audible series': 'Audible-Reihen',
    'Audible authors': 'Audible-Autoren', 'Rating history': 'Bewertungsverlauf',
    'unknown': 'unbekannt', 'blocked (last scan)': 'gesperrt (letzter Scan)', 'ok (last scan)': 'ok (letzter Scan)',
    'Books': 'Bücher', 'Authors': 'Autoren', 'Other': 'Sonstiges',
})

# --- flash messages and API answers ---
add({
    'Wrong password.': 'Falsches Passwort.', 'Too many wrong passwords - please wait %(s)s seconds.': 'Zu viele falsche Passwörter – bitte %(s)s Sekunden warten.', 'Old password is wrong.': 'Altes Passwort ist falsch.',
    'At least 6 characters and not "admin".': 'Mindestens 6 Zeichen und nicht „admin“.', 'The passwords do not match.': 'Die Passwörter stimmen nicht überein.',
    'Password changed.': 'Passwort geändert.', 'Book is ignored.': 'Buch wird ignoriert.', 'No longer ignored.': 'Wird nicht mehr ignoriert.',
    'Please enter an ASIN or a link.': 'Bitte eine ASIN oder einen Link eingeben.', 'Nothing selected.': 'Nichts ausgewählt.',
    "'%(a)s' → '%(b)s' confirmed.": "„%(a)s“ → „%(b)s“ bestätigt.", 'Merge discarded (it was only planned).': 'Zusammenführung verworfen (sie war nur geplant).',
    'ASIN %(a)s saved: it is written for this book with the next scan (and locked). Use "Test run first" on the book page to check it before.':
        'ASIN %(a)s gespeichert: sie wird beim nächsten Scan für dieses Buch geschrieben (und gesperrt). Mit „Erst als Testlauf“ auf der Buchseite vorher prüfen.',
    'Proposal confirmed: %(c)s. This kind is not written automatically yet - please change it in ABS.':
        'Vorschlag bestätigt: %(c)s. Diese Art wird noch nicht automatisch geschrieben – bitte in ABS ändern.',
    'Proposal rejected: the book stays unchanged.': 'Vorschlag verworfen: das Buch bleibt unverändert.',
    'Decision saved. It is applied with the next scan.': 'Entscheidung gespeichert. Sie wird beim nächsten Scan angewendet.',
    'The scan is being stopped.': 'Der Scan wird abgebrochen.', 'Please choose at least one task.': 'Bitte mindestens eine Aufgabe wählen.',
    'No books for this selection (%(n)s).': 'Keine Bücher für diese Auswahl (%(n)s).', '%(l)s: invalid value': '%(l)s: ungültiger Wert',
    'Unknown section.': 'Unbekannter Bereich.', '%(s)s: saved.': '%(s)s: gespeichert.',
    'A scan is already running.': 'Es läuft bereits ein Scan.', 'ABS URL and token are missing (settings).': 'ABS-URL und Token fehlen (Einstellungen).',
    'Not recognised. Expected: ASIN, Audible, Goodreads or Hardcover link.': 'Nicht erkannt. Erwartet: ASIN, Audible-, Goodreads- oder Hardcover-Link.',
    'Connected. %(n)s libraries found.': 'Verbunden. %(n)s Bibliotheken gefunden.', 'ABS answers with HTTP %(c)s': 'ABS antwortet mit HTTP %(c)s',
    'wrong token?': 'Token falsch?', 'No connection: %(e)s': 'Keine Verbindung: %(e)s', 'Connected as %(n)s.': 'Verbunden als %(n)s.',
    'Hardcover answers with HTTP %(c)s': 'Hardcover antwortet mit HTTP %(c)s', 'Notifications work.': 'Benachrichtigungen funktionieren.',
    'Test message sent.': 'Testnachricht gesendet.', 'Sending failed (check the URL).': 'Senden fehlgeschlagen (URL prüfen).',
    'Next run: %(t)s': 'Nächste Ausführung: %(t)s', 'Invalid cron expression': 'Ungültiger Cron-Ausdruck',
})

# --- templates + app.js ---
add({
    # navigation / base
    'Overview': 'Übersicht', 'Review list': 'Prüfliste', 'Status': 'Status', 'Scans': 'Scans', 'History': 'Verlauf', 'Settings': 'Einstellungen',
    'Menu': 'Menü', 'manual': 'manuell', 'search': 'Suche', 'ABS (confirmed)': 'ABS (bestätigt)', 'Book in a series of another author': 'Buch in der Reihe eines anderen Autors', 'in the series': 'in der Reihe', '%(n)s books, otherwise by %(a)s': '%(n)s Bücher, sonst von %(a)s',
    "the book's authors look like its narrators": 'die Autoren des Buchs sehen aus wie seine Sprecher', 'book of another author in this series': 'Buch eines anderen Autors in dieser Reihe',
    'Remove the series from this book? (can be undone in the History)': 'Die Reihe von diesem Buch entfernen? (im Verlauf rückgängig machbar)', 'Remove from series': 'Aus der Reihe entfernen', 'Keep': 'So lassen', 'Check these %(n)s books again (test run)': 'Diese %(n)s Bücher neu prüfen (Testlauf)', 'Target name': 'Zielname', 'Merge, but keep this name': 'Zusammenführen, aber diesen Namen behalten', 'Merge as': 'Zusammenführen als', 'Quick mode: look for new books every (minutes)': 'Schnellmodus: alle (Minuten) nach neuen Büchern sehen', '0 = off. New books in ABS are checked right away instead of waiting for the next scheduled scan': '0 = aus. Neue Bücher in ABS werden sofort geprüft, statt auf den nächsten geplanten Scan zu warten', 'Genre rules': 'Genre-Regeln', 'One per line: "Old => New" renames, "Old => -" never adds that genre (only genres coming from Audible)': 'Eine pro Zeile: „Alt => Neu“ benennt um, „Alt => -“ fügt dieses Genre nie hinzu (nur Genres von Audible)', 'All books as CSV': 'Alle Bücher als CSV', '🌕🌕🌕🌕🌗 or ★★★★★': '🌕🌕🌕🌕🌗 oder ★★★★★', 'Sources in the rating block': 'Quellen im Bewertungsblock', 'Ticked sources are shown, top to bottom (all enabled sources are still asked)': 'Angehakte Quellen werden angezeigt, von oben nach unten (alle eingeschalteten Quellen werden weiter abgefragt)',
    'Rating symbols': 'Bewertungssymbole', 'Rating block language': 'Sprache des Bewertungsblocks', 'Overall / Performance / Story or Gesamt / Sprecher / Geschichte': 'Overall / Performance / Story oder Gesamt / Sprecher / Geschichte',
    'Rating block position': 'Position des Bewertungsblocks', 'Rating icons link to the book page': 'Bewertungssymbole verlinken die Buchseite',
    'Click 🏆 / 🎙️ / 📖 to open the book on Audible, Goodreads or Hardcover. Existing blocks follow on their next update':
        'Klick auf 🏆 / 🎙️ / 📖 öffnet das Buch bei Audible, Goodreads oder Hardcover. Vorhandene Blöcke folgen bei ihrer nächsten Aktualisierung',  # F637
    'Above or below the book description': 'Über oder unter der Buchbeschreibung', 'Minimum number of ratings': 'Mindestanzahl an Bewertungen', 'A source with fewer ratings is not shown (0 = all)': 'Eine Quelle mit weniger Bewertungen wird nicht angezeigt (0 = alle)', 'Update available': 'Update verfügbar', 'Export / import': 'Export / Import', 'Export': 'Exportieren', 'Import': 'Importieren',
    'All settings as a file - without tokens, password and notification URL.': 'Alle Einstellungen als Datei – ohne Tokens, Passwort und Benachrichtigungs-URL.',
    'This is no settings file.': 'Das ist keine Einstellungsdatei.', '%(n)s settings imported (tokens and password are never part of an export).': '%(n)s Einstellungen importiert (Tokens und Passwort sind nie Teil eines Exports).',
    'Overwrite the settings with this file? Tokens and password stay as they are.': 'Die Einstellungen mit dieser Datei überschreiben? Tokens und Passwort bleiben wie sie sind.', 'Locked books': 'Gesperrte Bücher', 'Tag': 'Tag', 'Lock tags in ABS (lock_all, lock_title, ...) stop the script from changing these fields. Counted from the last check of each book.': 'Lock-Tags in ABS (lock_all, lock_title, …) hindern das Skript daran, diese Felder zu ändern. Gezählt aus der letzten Prüfung jedes Buchs.', 'Same ASIN twice': 'Gleiche ASIN mehrfach', 'Several books in the library carry the same ASIN - usually one book twice (other format, copy). Nothing is changed automatically.': 'Mehrere Bücher der Bibliothek tragen dieselbe ASIN – meist ein Buch doppelt (anderes Format, Kopie). Es wird nichts automatisch geändert.', 'Hardcover link saved: it is used for this book from the next scan on.': 'Hardcover-Link gespeichert: er wird ab dem nächsten Scan für dieses Buch verwendet.', '%(c)s is no valid ISBN - nothing written.': '%(c)s ist keine gültige ISBN – nichts geschrieben.', 'ABS not reachable.': 'ABS nicht erreichbar.', 'Run mode': 'Lauf-Modus', 'Random books per maintenance scan': 'Zufällige Bücher pro Pflege-Scan', 'Besides new and changed books': 'Zusätzlich zu neuen und geänderten Büchern',
    'auto = build-up until every book was checked once, then maintenance. Maintenance: new and changed books always, plus a few random due books': 'auto = Aufbau, bis jedes Buch einmal geprüft ist, dann Pflege. Pflege: neue und geänderte Bücher immer, dazu einige zufällige fällige',
    'Lock tag for fields you changed in ABS': 'Lock-Tag für Felder, die du in ABS geändert hast', 'Fields you change yourself in ABS are never overwritten anyway; this also sets the lock_<field> tag in ABS': 'Felder, die du selbst in ABS änderst, werden ohnehin nie überschrieben; das setzt zusätzlich den lock_<Feld>-Tag in ABS',
    'Changed by you in ABS': 'Von dir in ABS geändert', 'After the script wrote these fields you (or another tool) changed them in ABS. They are respected and never overwritten again.': 'Nachdem das Skript diese Felder geschrieben hatte, hast du (oder ein anderes Werkzeug) sie in ABS geändert. Sie werden respektiert und nie wieder überschrieben.', 'Remove ratings': 'Bewertungen entfernen', 'instead of a normal scan': 'statt eines normalen Scans', 'all books': 'alle Bücher',
    'Removes the chosen lines from the rating block of all books (or the list under "Which books"). Every change can be undone in the History. The source is paused for these books until the refresh time; switch it off in the settings to keep it away for good.':
        'Entfernt die gewählten Zeilen aus dem Bewertungsblock aller Bücher (oder der Liste unter „Welche Bücher“). Jede Änderung lässt sich im Verlauf rückgängig machen. Die Quelle wird für diese Bücher bis zur Auffrischzeit pausiert; damit sie dauerhaft weg bleibt, in den Einstellungen abschalten.',
    'Please choose at least one source.': 'Bitte mindestens eine Quelle wählen.', 'Remove the chosen ratings from this book? (can be undone in the History)': 'Die gewählten Bewertungen von diesem Buch entfernen? (im Verlauf rückgängig machbar)', 'Remove': 'Entfernen', 'ABS backup before a real scan': 'ABS-Backup vor echtem Scan', 'Ask ABS for a backup before anything is written (takes a few minutes for big libraries)': 'ABS legt ein Backup an, bevor etwas geschrieben wird (dauert bei großen Bibliotheken einige Minuten)', 'yes': 'ja', 'no': 'nein', 'Scan running': 'Scan läuft', 'Search…': 'Suchen…', 'Search': 'Suchen', 'running': 'läuft', 'next scan': 'nächster Scan', 'Light / dark': 'Hell / dunkel',
    'Password': 'Passwort', 'Log out': 'Abmelden',
    # overview
    'Not set up yet: please enter the ABS URL, token and libraries under': 'Noch nicht eingerichtet: bitte ABS-URL, Token und Bibliotheken eintragen unter',
    'To review': 'Zu prüfen', '%(a)s books · %(b)s uncertain series/authors · %(c)s merges to confirm': '%(a)s Bücher · %(b)s unsichere Reihen/Autoren · %(c)s Zusammenführungen zum Bestätigen',
    'Open the review list': 'Zur Prüfliste', 'Last scan': 'Letzter Scan', 'Test run': 'Testlauf', 'no scan yet': 'noch kein Scan',
    'Next scan': 'Nächster Scan', 'no schedule': 'kein Zeitplan', 'off': 'aus', 'on': 'an', 'Start a scan': 'Scan starten',
    'Library': 'Bibliothek', 'books checked': 'Bücher geprüft', 'with ratings': 'mit Bewertungen', 'not found': 'nicht gefunden',
    'other edition': 'andere Ausgabe', 'no ratings yet': 'noch keine Bewertungen', 'Coverage of all fields': 'Abdeckung aller Felder',
    'Library report': 'Bibliotheks-Report', 'Books without ratings': 'Bücher ohne Bewertungen', 'all': 'alle', 'Title or author': 'Titel oder Autor',
    'Filter': 'Filtern', 'Book': 'Buch', 'Reason': 'Grund', 'from a test run': 'aus einem Testlauf', 'None.': 'Keine.',
    'The list fills after the first scan.': 'Die Liste füllt sich nach dem ersten Scan.', 'First 300 of %(n)s - please filter.': 'Erste 300 von %(n)s – bitte filtern.',
    # scans
    'Cancel': 'Abbrechen', 'Metadata & ratings': 'Metadaten & Bewertungen', 'Normalize authors': 'Autoren vereinheitlichen', 'Merge series': 'Reihen zusammenführen',
    'Remove illustrators, translators, editors, forewords … from the author field (only when a real author remains)': 'Illustratoren, Übersetzer, Herausgeber, Vorwort … aus dem Autorenfeld entfernen (nur wenn ein echter Autor bleibt)',
    'Only real authors': 'Nur echte Autoren', 'Delete ABS authors without a single book': 'ABS-Autoren ohne ein einziges Buch löschen',
    'Test run (write nothing)': 'Testlauf (nichts schreiben)', 'Start scan': 'Scan starten',
    'A test run only plans; afterwards you can review the planned changes and apply them selectively. Series and authors are always checked across the whole library.':
        'Ein Testlauf plant nur; die geplanten Änderungen kannst du danach prüfen und gezielt übernehmen. Reihen und Autoren werden immer über die ganze Bibliothek geprüft.',
    'Options for this scan only': 'Optionen nur für diesen Scan', 'does not change saved settings': 'ändert keine gespeicherten Einstellungen',
    '0 = all books are due': '0 = alle Bücher sind fällig', 'experimental': 'experimentell', 'Which books': 'Welche Bücher',
    'for metadata & ratings': 'für Metadaten & Bewertungen', 'all due': 'alle fälligen', 'problems only': 'nur Probleme',
    'new only (never checked)': 'nur neue (nie geprüft)', 'own list': 'eigene Liste',
    'One book per line: title (as in the book list), ABS item id or key': 'Ein Buch pro Zeile: Titel (wie in der Bücherliste), ABS-Item-ID oder Schlüssel',
    'Scheduled scans use the saved settings. Next scheduled scan:': 'Geplante Scans nutzen die gespeicherten Einstellungen. Nächster geplanter Scan:',
    'Start': 'Start', 'Kind': 'Art', 'Result': 'Ergebnis', 'scheduled': 'geplant', 'manual': 'manuell', 'Details': 'Details', 'No scans yet.': 'Noch keine Scans.',
    'Real scan: the changes are written to ABS (ABS backup first). Continue?': 'Echter Scan: die Änderungen werden in ABS geschrieben (vorher ABS-Backup). Fortfahren?',
    'Start real scan': 'Echten Scan starten',
    # review list
    '%(n)s more': '%(n)s weitere', 'Volumes': 'Bände', 'Sections': 'Bereiche',
    'Only what needs a decision from you, plus the automatically merged series and authors to confirm or undo. Nothing uncertain is written without you.':
        'Hier steht nur, was eine Entscheidung von dir braucht, plus die automatisch zusammengeführten Reihen und Autoren zum Bestätigen oder Zurücknehmen. Nichts Unsicheres wird ohne dich geschrieben.',
    'New ASIN, title suggestion or Hardcover match where the evidence is not enough for an automatic change. "Apply" writes the suggestion (can be undone in the history), "Discard" leaves the book as it is - the suggestion does not come back.':
        'Neue ASIN, Titelvorschlag oder Hardcover-Zuordnung, bei denen die Belege für eine automatische Änderung nicht reichen. „Übernehmen“ schreibt den Vorschlag (danach im Verlauf rückgängig machbar), „Verwerfen“ lässt das Buch wie es ist – der Vorschlag kommt nicht wieder.',
    'Title': 'Titel', 'Apply': 'Übernehmen', 'Discard': 'Verwerfen', 'Suggestion': 'Vorschlag', 'Evidence': 'Belege', 'current': 'aktuell',
    'Suggestion on Audible': 'Vorschlag auf Audible', 'No open books.': 'Keine offenen Bücher.',
    'Series are merged automatically only when the names are equal after cleaning (or almost equal and the volume numbers complement or interleave), every book shares an author, the edition is the same and no numbers overlap.':
        'Zusammengeführt wird automatisch nur, wenn die Namen nach dem Bereinigen gleich sind (oder fast gleich und sich die Bandnummern ergänzen bzw. verzahnen), jedes Buch einen gemeinsamen Autor hat, die Ausgabe gleich ist und sich keine Nummern überschneiden.',
    'Authors are normalized automatically only with evidence for the same person: spelling (initials, spaces, accents), the same Audible author id or identical books. The goal is one spelling in Latin script.':
        'Vereinheitlicht wird automatisch nur bei Beleg für dieselbe Person: Schreibweise (Initialen, Leerzeichen, Akzente), dieselbe Audible-Autor-ID oder identische Bücher. Ziel ist eine Schreibweise in lateinischer Schrift.',
    'Uncertain - your decision': 'Unsicher – deine Entscheidung', 'Candidate': 'Kandidat', 'Target': 'Ziel', 'Why uncertain': 'Warum unsicher',
    'Merge': 'Zusammenführen', 'Keep separate': 'Getrennt lassen', 'No uncertain cases.': 'Keine unsicheren Fälle.',
    'Merged automatically': 'Automatisch zusammengeführt', 'before': 'vorher', 'now': 'jetzt', 'applied': 'übernommen',
    'planned (test run)': 'geplant (Testlauf)', '%(n)s book(s)': '%(n)s Buch/Bücher', 'same name after cleaning': 'gleicher Name nach Bereinigung',
    'almost the same name, numbers complement': 'fast gleicher Name, Nummern ergänzen sich', 'same person, different spelling': 'gleiche Person, andere Schreibweise',
    'Correct': 'Passt', 'Undo': 'Rückgängig',
    'Undo this merge? The old names are restored and these will not be merged again.': 'Zusammenführung rückgängig machen? Die alten Namen werden wiederhergestellt und hier wird künftig nicht mehr zusammengeführt.',
    'Nothing open.': 'Nichts offen.', 'As of': 'Stand',
    'The same recording twice in the library (same author, same narrator, runtime equal to 2 seconds). The script changes nothing here - clean up in ABS itself.':
        'Gleiche Aufnahme zweimal in der Bibliothek (gleicher Autor, gleicher Sprecher, Laufzeit auf 2 Sekunden gleich). Das Skript ändert hier nichts – in ABS selbst aufräumen.',
    'No duplicates found.': 'Keine Doppelungen gefunden.',
    # logs
    'All as ZIP': 'Alle als ZIP', 'for troubleshooting': 'für Fehlersuche', 'File': 'Datei', 'Modified': 'Geändert', 'Size': 'Größe', 'No logs yet.': 'Noch keine Logs.',
    'Filter (e.g. WARNING, Rejected, title)': 'Filter (z.B. WARNING, Rejected, Titel)', 'follow live': 'live mitlaufen', 'Download': 'Herunterladen',
    'showing the last 400 KB': 'es werden die letzten 400 KB angezeigt',
    # books
    'Search title or author': 'Titel oder Autor suchen', 'Sort': 'Sortierung', 'by certainty': 'nach Sicherheit', 'by title': 'nach Titel',
    'by author': 'nach Autor', 'by status': 'nach Status', 'Direction': 'Richtung', 'ascending': 'aufsteigend', 'descending': 'absteigend',
    'Certainty ≤': 'Sicherheit ≤', 'Show': 'Anzeigen',
    'The certainty (0-100) says how sure the script is that the Audible product behind the ASIN is exactly this book: title 25, author 20, runtime 20, narrator 12, series/volume number 10, publisher+year 8, Hardcover confirmation 5; deductions for ASIN search (-5), other edition (-20), open review entry (-15). Check low values first.':
        'Die Sicherheit (0–100) sagt, wie sicher das Skript ist, dass das Audible-Produkt hinter der ASIN genau dieses Buch ist: Titel 25, Autor 20, Laufzeit 20, Sprecher 12, Reihen-/Bandnummer 10, Verlag+Jahr 8, Hardcover-Bestätigung 5; Abzüge für ASIN-Suche (−5), andere Ausgabe (−20), offenen Prüfeintrag (−15). Niedrige Werte zuerst prüfen.',
    'Certainty': 'Sicherheit', 'No results yet.': 'Noch keine Ergebnisse.', 'First 1000 of %(n)s shown - please filter.': 'Erste 1000 von %(n)s angezeigt – bitte filtern.',
    # settings
    'Library ids, comma separated (the list appears after a successful connection)': 'Bibliotheks-IDs, kommagetrennt (Liste erscheint nach erfolgreicher Verbindung)',
    '•••••••• saved - leave empty = unchanged': '•••••••• gespeichert – leer lassen = unverändert', 'not set': 'nicht gesetzt',
    'Test connection': 'Verbindung testen', 'Test': 'Testen', 'Advanced': 'Erweitert', 'View and download logs': 'Logs ansehen und herunterladen',
    'Save %(s)s': '%(s)s speichern', 'Onboarding': 'Einführung',
    'The tour explains the pages of the app in a few steps. It starts automatically on the first visit.': 'Der Rundgang erklärt in wenigen Schritten die Seiten der App. Er startet beim ersten Besuch automatisch.',
    'Start the tour': 'Einführungstour starten',
    'Switch between light and dark with the moon button at the top right (on the first visit the system setting applies, afterwards your choice in this browser).':
        'Hell oder dunkel wechselst du oben rechts mit dem Mond-Knopf (beim ersten Besuch gilt die Systemeinstellung, danach deine Wahl in diesem Browser).',
    'Schedule active': 'Zeitplan aktiv', 'Cron mode': 'Cron-Modus', 'Off = weekdays + time': 'Aus = Wochentage + Uhrzeit', 'Weekdays': 'Wochentage',
    'Mon': 'Mo', 'Tue': 'Di', 'Wed': 'Mi', 'Thu': 'Do', 'Fri': 'Fr', 'Sat': 'Sa', 'Sun': 'So', 'Time': 'Uhrzeit', 'Cron expression': 'Cron-Ausdruck',
    'Check': 'Prüfen', 'minute hour day month weekday, e.g.': 'Minute Stunde Tag Monat Wochentag, z.B.', 'daily at 02:30': 'täglich 02:30',
    'Scheduled scans use the "Test run" setting under Run.': 'Geplante Scans verwenden die Einstellung „Testlauf“ unter Lauf.',
    'Apprise URL': 'Apprise-URL', 'e.g. ntfy://ntfy.sh/my-topic or discord://webhook_id/token': 'z.B. ntfy://ntfy.sh/mein-topic oder discord://webhook_id/token',
    'Empty = off. Supports ntfy, Discord, Telegram, Gotify, e-mail and many more': 'Leer = aus. Unterstützt ntfy, Discord, Telegram, Gotify, E-Mail u.v.m.',
    'formats': 'Formate', 'Notify on': 'Benachrichtigen bei', 'errors only': 'nur Fehlern', 'every scan': 'jedem Scan',
    # book page
    'title': 'Titel', 'author': 'Autor', 'runtime': 'Laufzeit', 'narrator': 'Sprecher', 'series/volume': 'Reihe/Band', 'publisher+year': 'Verlag+Jahr',
    'found by search': 'per Suche gefunden', 'open review entry': 'offener Prüfeintrag', 'Subtitle': 'Untertitel', 'Runtime': 'Laufzeit', 'Narrator': 'Sprecher',
    'Open in ABS': 'In ABS öffnen', 'checked': 'geprüft', 'test run': 'Testlauf', 'Manual overrides': 'Manuelle Vorgaben', 'Reasoning': 'Begründung',
    'made up of': 'so setzt sie sich zusammen', 'Source of the ASIN': 'Quelle der ASIN', 'Hardcover found via': 'Hardcover gefunden über',
    'Evidence of the ASIN search': 'Belege der ASIN-Suche', 'Comparison': 'Vergleich', 'Field': 'Feld', 'Audible only': 'nur Audible',
    '"≠" does not mean wrong: ABS values are only filled when they are empty (exceptions: broken file-name titles, cover for a verified ASIN).':
        '„≠“ heißt nicht falsch: ABS-Werte werden nur gefüllt, wenn sie leer sind (Ausnahmen: kaputte Dateinamen-Titel, Cover bei verifizierter ASIN).',
    'Changes to this book': 'Änderungen an diesem Buch', 'Old': 'Alt', 'New': 'Neu', '%(n)s characters': '%(n)s Zeichen', 'Image': 'Bild',
    'undone': 'rückgängig', 'written': 'geschrieben', 'No changes recorded.': 'Keine Änderungen protokolliert.', 'Repair manually': 'Manuell reparieren',
    'ASIN or link': 'ASIN oder Link', 'ASIN, Audible, Goodreads or Hardcover link (detected automatically)': 'ASIN, Audible-, Goodreads- oder Hardcover-Link (wird automatisch erkannt)',
    'or separate fields': 'oder getrennte Felder', 'Audible ASIN / link': 'Audible-ASIN / Link', 'Goodreads link': 'Goodreads-Link', 'Hardcover link': 'Hardcover-Link',
    'Apply & process': 'Übernehmen & bearbeiten', 'Test run first': 'Erst als Testlauf', 'Check again without override': 'Ohne Vorgabe neu prüfen',
    'Stop ignoring': 'Nicht mehr ignorieren', 'Ignore': 'Ignorieren',
    'A manual ASIN is written to ABS and never replaced automatically afterwards. A Goodreads or Hardcover link is used permanently for this book.':
        'Eine manuelle ASIN wird in ABS geschrieben und danach nie automatisch ersetzt. Ein Goodreads- oder Hardcover-Link wird fest für dieses Buch verwendet.',
    'Log of the last check': 'Log der letzten Prüfung', 'no log': 'kein Log',
    # history
    'Abridged': 'Gekürzt', 'Empty author': 'Leerer Autor',
    'All changes really written to ABS (test runs do not appear here, they are listed under': 'Alle Änderungen, die wirklich in ABS geschrieben wurden (Testläufe erscheinen hier nicht, die stehen unter',
    'Every change can be undone on its own, per book or for the whole scan; replaced covers are restored from the backup.':
        'Jede Änderung lässt sich einzeln, pro Buch oder für den ganzen Scan rückgängig machen; ersetzte Cover werden aus der Sicherung wiederhergestellt.',
    'Changes': 'Änderungen', 'Fields': 'Felder', 'Undone': 'Rückgängig', 'Nothing written to ABS yet.': 'Noch nichts in ABS geschrieben.',
    'Filter books': 'Buch filtern', 'all fields': 'alle Felder',
    'Undo the WHOLE scan? All %(n)s still active changes are reset in ABS.': 'Den GANZEN Scan rückgängig machen? Alle %(n)s noch aktiven Änderungen werden in ABS zurückgesetzt.',
    'whole scan': 'ganzer Scan', 'Undo whole scan': 'Ganzen Scan rückgängig', 'available without filter': 'ohne Filter verfügbar',
    'backup available': 'Sicherung vorhanden', 'no cover': 'kein Cover', 'cannot be undone': 'nicht rückgängig machbar', 'Undo this change?': 'Diese Änderung rückgängig machen?',
    'only this field': 'nur dieses Feld', 'Undo all changes of this book in this scan?': 'Alle Änderungen dieses Buches in diesem Scan rückgängig machen?',
    'whole book': 'ganzes Buch', 'all fields of this book': 'alle Felder dieses Buches', 'No changes': 'Keine Änderungen', 'for this filter': 'für diesen Filter',
    # run page
    'back to the book': 'zurück zum Buch', 'End': 'Ende', 'Download log': 'Log herunterladen', 'Apply this test run': 'Diesen Testlauf übernehmen',
    'Review and select changes': 'Änderungen prüfen und auswählen', 'grouped, risky ones first, with checkboxes': 'gruppiert, riskante zuerst, mit Häkchen',
    'Writes exactly the %(n)s planned changes to ABS - but only where the ABS value is still the same as in the test run. If a book was changed in the meantime (by you or another scan) or locked, that change is skipped and named in the log. An ABS backup is made first (if enabled); everything then appears under History and can be undone.':
        'Schreibt genau die %(n)s geplanten Änderungen in ABS – aber nur dort, wo der ABS-Wert noch derselbe ist wie beim Testlauf. Wurde ein Buch inzwischen geändert (von dir oder einem anderen Scan) oder gesperrt, wird diese Änderung übersprungen und im Log genannt. Vorher wird ein ABS-Backup angelegt (falls eingestellt); alles erscheint danach unter Verlauf und lässt sich rückgängig machen.',
    'Check first (write nothing)': 'Erst prüfen (nichts schreiben)', 'Really write %(n)s changes to ABS now?': '%(n)s Änderungen jetzt wirklich in ABS schreiben?',
    'Planned changes': 'Geplante Änderungen', 'Changes made': 'Durchgeführte Änderungen', 'Before': 'Vorher', 'After': 'Nachher', 'No changes.': 'Keine Änderungen.',
    '%(n)s more in the log / planned_changes.': '%(n)s weitere im Log / planned_changes.',
    'Starting …': 'Startet …', 'Library tasks (series, authors, report) …': 'Bibliotheksaufgaben (Reihen, Autoren, Bericht) …', 'on Audible, no ratings yet': 'bei Audible, noch ohne Bewertung', 'recording not on Audible': 'Aufnahme nicht bei Audible', 'ABS is creating its backup …': 'ABS erstellt seine Sicherung …', 'Audiobooks': 'Hörbücher', 'E-books': 'E-Books', 'Looking through known e-books': 'Bekannte E-Books werden durchgesehen', 'this step is done around': 'dieser Schritt ist fertig gegen', 'Time left in this step': 'Restzeit dieses Schritts', 'Checking missing volumes …': 'Prüfe fehlende Bände …', 'Time left': 'Restzeit', 'ready at about': 'fertig gegen', 'books/min': 'Bücher/min', 'Titles': 'Titel', 'Covers': 'Cover', 'Audible found': 'Audible gefunden', 'without Audible data': 'ohne Audible-Daten',
    'blocked': 'gesperrt', 'new ASIN': 'neue ASIN',
    # run review
    'Review test run': 'Testlauf prüfen', 'risky change: check carefully': 'riskante Änderung: genau prüfen', 'back to the test run': 'zum Testlauf',
    '%(n)s changes': '%(n)s Änderungen', 'Clear filter': 'Filter aufheben',
    'Checked changes are written - but only if the ABS value is still the same as in the test run (otherwise skipped and named in the log). No new Audible requests. ABS backup first, afterwards everything can be undone under':
        'Angehakte Änderungen werden geschrieben – aber nur, wenn der ABS-Wert noch derselbe ist wie beim Testlauf (sonst übersprungen und im Log genannt). Keine neuen Audible-Anfragen. Vorher ABS-Backup, danach alles rückgängig machbar unter',
    'Write the selected changes to ABS now?': 'Die ausgewählten Änderungen jetzt in ABS schreiben?', 'Write': 'Schreiben', 'select all': 'alle wählen', 'none': 'keine',
    'Check selection (write nothing)': 'Auswahl prüfen (nichts schreiben)', 'Apply selection': 'Auswahl übernehmen', 'Check risky changes first': 'Riskante Änderungen zuerst prüfen',
    'ASIN change or new ASIN, title, language, new series, authors, ISBN replacement: they change which book is meant or what it is called. Look at each one (a click on the title shows comparison and reason).':
        'ASIN-Wechsel oder neue ASIN, Titel, Sprache, neue Reihe, Autoren, ISBN-Ersatz: Sie ändern, welches Buch gemeint ist oder wie es heißt. Jede einzeln ansehen (Klick auf den Titel zeigt Vergleich und Begründung).',
    'whole group': 'ganze Gruppe', '%(a)s of %(b)s selected': '%(a)s von %(b)s ausgewählt',
    # login / password
    'Set password': 'Passwort festlegen', 'Change password': 'Passwort ändern', 'Please choose your own password before first use.': 'Bitte vergib vor dem ersten Benutzen ein eigenes Passwort.',
    'Old password': 'Altes Passwort', 'New password (min. 6 characters)': 'Neues Passwort (min. 6 Zeichen)', 'Repeat': 'Wiederholen', 'Save': 'Speichern',
    'Log in': 'Anmelden', 'First password:': 'Erstes Passwort:', 'changed afterwards': 'wird danach geändert',
    # status
    'Hardcover requests left (account)': 'Hardcover-Anfragen übrig (Account)', 'Own budget: %(n)s of %(m)s used today (UTC)': 'Eigenes Budget: %(n)s von %(m)s heute verbraucht (UTC)', 'as of': 'Stand', 'Reset': 'Reset',
    'daily (Hardcover does not report the time)': 'täglich (Uhrzeit meldet Hardcover nicht)', 'Entries in the review list': 'Einträge in der Prüfliste',
    'The Hardcover daily limit resets every day; the scan stops automatically shortly before it (reserve 25). Goodreads is stopped at the first block and tried again in the next scan.':
        'Das Hardcover-Tageslimit setzt sich täglich zurück; der Scan stoppt automatisch kurz davor (Reserve 25). Goodreads wird bei der ersten Sperre sofort beendet und beim nächsten Scan neu versucht.',
    'Library coverage': 'Abdeckung der Bibliothek', 'present': 'vorhanden', 'Share': 'Anteil', 'Trend': 'Verlauf',
    'counted from the next scan on': 'wird ab dem nächsten Scan gezählt', '%(n)s without': '%(n)s ohne',
    'No library report yet (made by the series task).': 'Noch kein Bibliotheks-Report vorhanden (entsteht beim Reihen-Task).',
    'trend since %(t)s (%(n)s data points)': 'Verlauf seit %(t)s (%(n)s Messpunkte)', 'the trend appears from the second report on': 'Verlauf erscheint ab dem zweiten Bericht',
    'ISBN field wrong, no replacement found': 'ISBN-Feld fehlerhaft, kein Ersatz gefunden',
    'The ISBN field holds e.g. an ASIN. It is only replaced with a verified ISBN (print edition via Hardcover, otherwise the audiobook ISBN from Audible); if there is none, the value stays. Nothing to decide - the next scan tries again':
        'Im ISBN-Feld steht z.B. eine ASIN. Ersetzt wird nur mit einer geprüften ISBN (Print-Ausgabe über Hardcover, sonst die Hörbuch-ISBN von Audible); gibt es keine, bleibt der Wert stehen. Nichts zu entscheiden – der nächste Scan versucht es wieder',
    'Hardcover was not available in the last scan': 'Hardcover war im letzten Scan nicht verfügbar', 'Show %(n)s books': '%(n)s Bücher anzeigen',
    'ISBN field': 'ISBN-Feld', 'Caches': 'Zwischenspeicher', '%(n)s entries': '%(n)s Einträge',
    # app.js: theme, tour, dialog
    'Switch to dark': 'Zu dunkel wechseln', 'Switch to light': 'Zu hell wechseln', 'Follow the system setting': 'Der Systemeinstellung folgen', 'Welcome to ABS Ratings': 'Willkommen bei ABS Ratings',
    'A short tour in 9 steps. You can skip it at any time and restart it under Settings.': 'Ein kurzer Rundgang in 9 Schritten. Du kannst ihn jederzeit überspringen und unter Einstellungen neu starten.',
    'What needs you, the last and the next scan, and the state of the library.': 'Was dich braucht, der letzte und der nächste Scan und der Stand der Bibliothek.',
    'All checked books, sorted by how certain the match is. With search, ABS ↔ Audible comparison and the reasoning of every decision.':
        'Alle geprüften Bücher, sortiert danach, wie sicher die Zuordnung ist. Mit Suche, Vergleich ABS ↔ Audible und der Begründung jeder Entscheidung.',
    'Everything that needs your decision: uncertain book matches, series and authors (left menu), plus merged series/authors to confirm or undo.':
        'Alles, was deine Entscheidung braucht: unsichere Buch-Zuordnungen, Reihen und Autoren (linkes Menü), dazu zusammengeführte Reihen/Autoren zum Bestätigen oder Zurücknehmen.',
    'Coverage of every metadata field and the state of the sources (Audible, Hardcover, Goodreads).': 'Abdeckung jedes Metadatenfelds und der Zustand der Quellen (Audible, Hardcover, Goodreads).',
    'Start a scan here: metadata & ratings, authors, series - each a checkbox. Start with a test run: nothing is written and you check the changes first.':
        'Hier startest du einen Scan: Metadaten & Bewertungen, Autoren, Reihen – jeweils ein Häkchen. Beginne mit einem Testlauf: es wird nichts geschrieben und du prüfst die Änderungen zuerst.',
    'Everything that was really written to ABS - per scan, book and field. Every change can be undone on its own, per book or for the whole scan.':
        'Alles, was wirklich in ABS geschrieben wurde – pro Scan, Buch und Feld. Jede Änderung lässt sich einzeln, pro Buch oder für den ganzen Scan rückgängig machen.',
    'ABS connection, schedule, sources, notifications, logs and the language. You can restart this tour here.':
        'ABS-Verbindung, Zeitplan, Quellen, Benachrichtigungen, Logs und die Sprache. Hier kannst du diesen Rundgang neu starten.',
    'Design': 'Design', 'Light or dark. On the first visit the system setting is used, then the browser remembers your choice.':
        'Hell oder dunkel. Beim ersten Besuch gilt die Systemeinstellung, danach merkt sich der Browser deine Wahl.',
    'Skip': 'Überspringen', 'Back': 'Zurück', 'Done': 'Fertig', 'Next': 'Weiter', 'Please confirm': 'Bitte bestätigen',
})
add({  # overview with status + library check, scans with history tab (2026-11-08)
    '%(a)s books · %(b)s series/authors · %(c)s merges': '%(a)s Bücher · %(b)s Reihen/Autoren · %(c)s Zusammenführungen',
    'Appears after the next scan.': 'Erscheint nach dem nächsten Scan.', 'Changes written': 'Geschriebene Änderungen', 'Coverage': 'Abdeckung',
    'Library check': 'Bibliotheks-Check', 'Limits and caches': 'Limits und Caches', 'More': 'Mehr',
    'Replaced only with a verified ISBN; the next scan tries again.': 'Wird nur durch eine geprüfte ISBN ersetzt; der nächste Scan versucht es erneut.',
    'Trend since %(t)s': 'Trend seit %(t)s', 'Written to ABS. Each change can be undone - per field, book or scan.': 'In ABS geschrieben. Jede Änderung lässt sich rückgängig machen – pro Feld, Buch oder Scan.',
    'from the next scan on': 'ab dem nächsten Scan', 'left': 'übrig', 'own budget %(n)s / %(m)s today': 'eigenes Budget %(n)s / %(m)s heute', 'show': 'anzeigen',
    'Without ASIN': 'Ohne ASIN', 'Duplicate ASIN': 'ASIN doppelt', 'ASIN from another store': 'ASIN aus anderem Shop',
    'Foreign series name': 'Fremdsprachiger Reihenname', 'Series number used 3+ times': 'Reihennummer mehrfach vergeben',
    'Folder names another volume': 'Ordner nennt anderen Band', 'Series spelled differently': 'Reihe uneinheitlich geschrieben',
})
add({  # shorter help texts (2026-11-08)
    'Removes the chosen lines from the rating block. Can be undone; the source stays paused for these books until the refresh time.': 'Entfernt die gewählten Zeilen aus dem Bewertungsblock. Rückgängig machbar; die Quelle bleibt für diese Bücher bis zur Auffrischung pausiert.',
    'A test run only plans; you can review and apply the changes afterwards.': 'Ein Testlauf plant nur; die Änderungen kannst du danach prüfen und übernehmen.',
    'Suggestions without enough evidence for an automatic change. Apply writes it (can be undone), Discard keeps the book as it is.': 'Vorschläge ohne genug Belege für eine automatische Änderung. Übernehmen schreibt sie (rückgängig machbar), Verwerfen lässt das Buch wie es ist.',
    'Merged automatically only with equal names (or matching numbers), a shared author, the same edition and no overlapping numbers.': 'Automatisch zusammengeführt nur bei gleichen Namen (oder passenden Nummern), gemeinsamem Autor, gleicher Ausgabe und ohne doppelte Nummern.',
    'Unified only with evidence for the same person (spelling, Audible author id, identical books).': 'Vereinheitlicht nur mit Belegen für dieselbe Person (Schreibweise, Audible-Autoren-ID, gleiche Bücher).',
    'The same recording twice (author, narrator and runtime equal). Clean up in ABS itself.': 'Dieselbe Aufnahme doppelt (Autor, Sprecher und Laufzeit gleich). Bitte in ABS selbst aufräumen.',
    'How sure the script is that the ASIN is exactly this book (0-100), from title, author, runtime, narrator, number, publisher.': 'Wie sicher das Skript ist, dass die ASIN genau dieses Buch ist (0-100) – aus Titel, Autor, Laufzeit, Sprecher, Nummer, Verlag.',
    'Writes the checked changes where ABS still has the test-run value. ABS backup first; everything can be undone under': 'Schreibt die angehakten Änderungen, wo ABS noch den Wert aus dem Testlauf hat. Vorher ABS-Backup; alles rückgängig machbar unter',
    'These change which book is meant or its name - check each one (click the title for details).': 'Diese ändern, welches Buch gemeint ist oder wie es heißt – bitte einzeln prüfen (Klick auf den Titel zeigt Details).',
})
add({'%(n)s entries done.': '%(n)s Einträge erledigt.', 'Apply all %(n)s?': 'Alle %(n)s übernehmen?', 'Apply all': 'Alle übernehmen',
     'Discard all %(n)s?': 'Alle %(n)s verwerfen?', 'Discard all': 'Alle verwerfen'})
add({'In ABS': 'In ABS', 'Authors': 'Autoren', 'Narrators': 'Sprecher', 'Runtime': 'Laufzeit'})
add({'Above the description': 'Über der Beschreibung', 'Below the description': 'Unter der Beschreibung', 'Keep as delivered': 'Unverändert lassen',
     'Automatic': 'Automatisch', 'Build-up (whole library)': 'Aufbau (ganze Bibliothek)', 'Maintenance (new and changed books)': 'Wartung (neue und geänderte Bücher)',
     'Normal': 'Normal', 'Debug (detailed)': 'Debug (ausführlich)', 'Audible.de genres are translated to English': 'Genres von Audible.de werden ins Englische übersetzt'})
add({  # onboarding tour 2026-11-08
    'Welcome to ABS Ratings': 'Willkommen bei ABS Ratings', 'ABS Ratings writes Audible and Hardcover ratings into your book descriptions and repairs metadata: ASIN, series, authors, titles, covers. This tour shows the pages (10 steps). You can restart it under Settings.': 'ABS Ratings schreibt Bewertungen von Audible und Hardcover in deine Buchbeschreibungen und repariert Metadaten: ASIN, Reihen, Autoren, Titel, Cover. Diese Tour zeigt die Seiten (10 Schritte). Du kannst sie unter Einstellungen erneut starten.',
    'Overview': 'Übersicht', 'Your start page: what needs a decision, the last and the next scan, the library tiles (click one to filter), the library check after every scan and the coverage of every field.': 'Deine Startseite: was eine Entscheidung braucht, der letzte und der nächste Scan, die Bibliotheks-Kacheln (ein Klick filtert), der Bibliotheks-Check nach jedem Scan und die Abdeckung jedes Feldes.',
    'Library check': 'Bibliotheks-Check', 'Orange dots mark problems the script found but could not fix safely: missing ASIN, an ASIN on several books, series names in another language, folder and volume that disagree. Open a line to see the books.': 'Orange Punkte markieren Probleme, die das Skript gefunden, aber nicht sicher lösen konnte: fehlende ASIN, eine ASIN bei mehreren Büchern, Reihennamen in anderer Sprache, Ordner und Band passen nicht. Eine Zeile aufklappen zeigt die Bücher.',
    'Scans': 'Scans', 'Start a scan here and follow it live: progress, time left, expected end and what changed. Start with a test run: nothing is written, you review the planned changes and apply only what you want.': 'Hier startest du einen Scan und verfolgst ihn live: Fortschritt, Restzeit, voraussichtliches Ende und was sich geändert hat. Beginne mit einem Testlauf: Es wird nichts geschrieben, du prüfst die geplanten Änderungen und übernimmst nur, was du willst.',
    'Changes written': 'Geschriebene Änderungen', 'The second tab of Scans lists everything that was really written to ABS. Every change can be undone - one field, one book or a whole scan; replaced covers come back from the backup.': 'Der zweite Reiter von Scans listet alles, was wirklich in ABS geschrieben wurde. Jede Änderung lässt sich rückgängig machen - ein Feld, ein Buch oder ein ganzer Scan; ersetzte Cover kommen aus dem Backup zurück.',
    'Books': 'Bücher', 'Every checked book with its status and how certain the match is. A book page shows ABS next to Audible and Hardcover, why each decision was made, and lets you set an ASIN by hand or test one book.': 'Jedes geprüfte Buch mit Status und Sicherheit der Zuordnung. Die Buchseite zeigt ABS neben Audible und Hardcover, warum jede Entscheidung fiel, und erlaubt eine ASIN von Hand oder einen Testlauf für ein einzelnes Buch.',
    'Review list': 'Prüfliste', 'Only what the script could not verify on its own. Each suggestion shows ABS next to the suggestion (title, authors, narrators, runtime, series) - green dots agree. Apply or discard, also for all entries of one kind at once. Done entries disappear by themselves.': 'Nur was das Skript nicht selbst belegen konnte. Jeder Vorschlag zeigt ABS neben dem Vorschlag (Titel, Autoren, Sprecher, Laufzeit, Reihe) - grüne Punkte stimmen überein. Übernehmen oder verwerfen, auch für alle Einträge einer Art auf einmal. Erledigtes verschwindet von selbst.',
    'Settings': 'Einstellungen', 'Connection to ABS, schedule, sources (Audible, Hardcover, Goodreads), how the rating block looks, series and author rules, notifications and the language.': 'Verbindung zu ABS, Zeitplan, Quellen (Audible, Hardcover, Goodreads), Aussehen des Bewertungsblocks, Regeln für Reihen und Autoren, Benachrichtigungen und die Sprache.',
    'Protect what you curated': 'Eigenes schützen', 'Lock tags in ABS keep the script away from a field: lock_series, lock_title, lock_asin, lock_authors ... or lock_all for the whole book. Everything else the script may correct.': 'Lock-Tags in ABS halten das Skript von einem Feld fern: lock_series, lock_title, lock_asin, lock_authors ... oder lock_all für das ganze Buch. Alles andere darf das Skript korrigieren.',
    'Design': 'Design', 'Light or dark. On the first visit the system setting is used, then the browser remembers your choice.': 'Hell oder dunkel. Beim ersten Besuch gilt die Systemeinstellung, danach merkt sich der Browser deine Wahl.',
})
add({  # page tour 2026-11-08
    'Welcome to ABS Ratings': 'Willkommen bei ABS Ratings', 'ABS Ratings writes Audible and Hardcover ratings into your book descriptions and repairs metadata. This tour walks through every page and points at the important parts. You can restart it under Settings.': 'ABS Ratings schreibt Bewertungen von Audible und Hardcover in deine Buchbeschreibungen und repariert Metadaten. Diese Tour geht durch alle Seiten und zeigt die wichtigen Stellen. Du kannst sie unter Einstellungen erneut starten.',
    'Overview: at a glance': 'Übersicht: auf einen Blick', 'What waits for your decision, the last scan and the next scheduled one. A click on a card opens the page behind it.': 'Was auf deine Entscheidung wartet, der letzte Scan und der nächste geplante. Ein Klick auf eine Karte öffnet die Seite dahinter.',
    'Library check': 'Bibliotheks-Check', 'After every scan the whole library is checked: books without ASIN, an ASIN on several books, series names in another language, folder and volume that disagree. Orange = something to look at; open a line to see the books.': 'Nach jedem Scan wird die ganze Bibliothek geprüft: Bücher ohne ASIN, eine ASIN bei mehreren Büchern, Reihennamen in anderer Sprache, Ordner und Band passen nicht. Orange = anschauen; eine Zeile aufklappen zeigt die Bücher.',
    'Coverage': 'Abdeckung', 'How many books have each field (ASIN, series, narrators, cover …) and how that changed. "without" lists the books and can check them again in a test run.': 'Wie viele Bücher jedes Feld haben (ASIN, Reihe, Sprecher, Cover …) und wie sich das entwickelt. „ohne“ listet die Bücher und kann sie in einem Testlauf erneut prüfen.',
    'Start a scan': 'Scan starten', 'Choose the tasks (metadata & ratings, authors, series …) and start. Keep "test run" ticked at first: nothing is written, you see every planned change and apply only what you want.': 'Aufgaben wählen (Metadaten & Bewertungen, Autoren, Reihen …) und starten. Lass „Testlauf“ anfangs angehakt: Es wird nichts geschrieben, du siehst jede geplante Änderung und übernimmst nur, was du willst.',
    'Scans and changes written': 'Scans und geschriebene Änderungen', 'The list of all scans with live progress (time left, expected end, changes so far). The second tab shows what was really written to ABS.': 'Die Liste aller Scans mit Live-Fortschritt (Restzeit, voraussichtliches Ende, bisherige Änderungen). Der zweite Reiter zeigt, was wirklich in ABS geschrieben wurde.',
    'Undo': 'Rückgängig machen', 'Every written change, per scan. Open a scan to undo one field, one book or the whole scan; replaced covers come back from the backup.': 'Jede geschriebene Änderung, pro Scan. Einen Scan öffnen, um ein Feld, ein Buch oder den ganzen Scan rückgängig zu machen; ersetzte Cover kommen aus dem Backup zurück.',
    'Books': 'Bücher', 'Every checked book. Search, filter by status and sort by certainty - how sure the script is that the ASIN is exactly this book.': 'Jedes geprüfte Buch. Suchen, nach Status filtern und nach Sicherheit sortieren - wie sicher das Skript ist, dass die ASIN genau dieses Buch ist.',
    'Book page': 'Buchseite', 'A click on a title shows ABS next to Audible and Hardcover, the reasoning of every decision, and lets you set an ASIN by hand or test this one book.': 'Ein Klick auf einen Titel zeigt ABS neben Audible und Hardcover, die Begründung jeder Entscheidung, und erlaubt eine ASIN von Hand oder einen Test nur für dieses Buch.',
    'Review list': 'Prüfliste', 'Only what the script could not verify on its own, in sections: books, series, authors. Done entries disappear by themselves after the next scan.': 'Nur was das Skript nicht selbst belegen konnte, in Bereichen: Bücher, Reihen, Autoren. Erledigtes verschwindet nach dem nächsten Scan von selbst.',
    'Deciding': 'Entscheiden', 'Each suggestion shows ABS next to the suggestion - green dots agree, orange ones differ. Apply or discard; "Apply all" / "Discard all" handles every entry of one kind at once.': 'Jeder Vorschlag zeigt ABS neben dem Vorschlag - grüne Punkte stimmen überein, orange weichen ab. Übernehmen oder verwerfen; „Alle übernehmen“ / „Alle verwerfen“ erledigt alle Einträge einer Art auf einmal.',
    'Settings': 'Einstellungen', 'Sections on the left: connection, run and schedule, sources (Audible, Hardcover and the Goodreads background mode), metadata and rating block, series & authors, notifications, calendar, language. Each section has its own save button.': 'Bereiche links: Verbindung, Lauf und Zeitplan, Quellen (Audible, Hardcover und der Goodreads-Hintergrundmodus), Metadaten und Bewertungsblock, Reihen & Autoren, Benachrichtigungen, Kalender, Sprache. Jeder Bereich hat einen eigenen Speichern-Knopf.',
    'Protect what you curated': 'Eigenes schützen', 'Lock tags in ABS keep the script away from a field: lock_series, lock_title, lock_asin, lock_authors … or lock_all for the whole book. Everything else the script may correct.': 'Lock-Tags in ABS halten das Skript von einem Feld fern: lock_series, lock_title, lock_asin, lock_authors … oder lock_all für das ganze Buch. Alles andere darf das Skript korrigieren.',
    'Design': 'Design', 'Light or dark. On the first visit the system setting is used, then the browser remembers your choice.': 'Hell oder dunkel. Beim ersten Besuch gilt die Systemeinstellung, danach merkt sich der Browser deine Wahl.',
    'Only what needs a decision from you. Nothing uncertain is written without you; automatic merges are in the History (with undo).':
        'Nur was eine Entscheidung von dir braucht. Unsicheres wird nie ohne dich geschrieben; automatische Zusammenführungen stehen im Verlauf (mit Rückgängig).',
    'Audible suggests the ASIN %(a)s for this book, but "%(o)s" in your library already has it.': 'Audible schlägt für dieses Buch die ASIN %(a)s vor, aber „%(o)s“ in deiner Bibliothek hat sie schon.',
    'One ASIN belongs to one recording: either one of the two books is a duplicate, or one of them has the wrong ASIN.': 'Eine ASIN gehört zu genau einer Aufnahme: Entweder ist eines der beiden Bücher doppelt, oder eines hat die falsche ASIN.',
    'Audible has a recording with the same runtime and the same narrator, but under the title "%(t)s".': 'Audible hat eine Aufnahme mit gleicher Laufzeit und gleichem Sprecher, aber unter dem Titel „%(t)s“.',
    'Title and author differ too much for an automatic change. It can be the same audiobook under another title - or another book. Compare below.': 'Titel und Autor weichen für eine automatische Änderung zu stark ab. Es kann dasselbe Hörbuch unter anderem Titel sein – oder ein anderes Buch. Vergleich unten.',
    'Note: "%(o)s" in your library already has this ASIN - this book may be a second copy of it.': 'Hinweis: „%(o)s“ in deiner Bibliothek hat diese ASIN schon – dieses Buch ist vielleicht eine zweite Kopie davon.',
    'Audible suggests the ASIN %(a)s.': 'Audible schlägt die ASIN %(a)s vor.',
    'A Hardcover page was found for the rating, but it does not match the Audible book well enough.': 'Für die Bewertung wurde eine Hardcover-Seite gefunden, sie passt aber nicht gut genug zum Audible-Buch.',
    'Series "%(s)s" looks wrong for this book.': 'Die Reihe „%(s)s“ sieht für dieses Buch falsch aus.',
    'Suggestion: %(c)s': 'Vorschlag: %(c)s',
    'The recording itself names %(a)s as narrator(s).': 'Die Aufnahme selbst nennt %(a)s als Sprecher.',
    'Apply: these narrators are written right away (can be undone). Discard: the narrators stay.': 'Übernehmen: Diese Sprecher werden sofort geschrieben (lässt sich rückgängig machen). Verwerfen: Die Sprecher bleiben.',
    'Apply: the ASIN is written with the next scan and locked. Discard: the book stays as it is and is not suggested again.': 'Übernehmen: Die ASIN wird beim nächsten Scan geschrieben und gesperrt. Verwerfen: Das Buch bleibt wie es ist, der Vorschlag kommt nicht wieder.',
    'Apply: this Hardcover page is used for the rating. Discard: no Hardcover rating for this book.': 'Übernehmen: Diese Hardcover-Seite wird für die Bewertung genutzt. Verwerfen: keine Hardcover-Bewertung für dieses Buch.',
    'Apply: the title is written right away (can be undone). Discard: the title stays.': 'Übernehmen: Der Titel wird sofort geschrieben (rückgängig machbar). Verwerfen: Der Titel bleibt.',
    'Apply: the ISBN is written right away (can be undone). Discard: the ISBN stays.': 'Übernehmen: Die ISBN wird sofort geschrieben (rückgängig machbar). Verwerfen: Die ISBN bleibt.',
    'Discard: the book stays as it is.': 'Verwerfen: Das Buch bleibt wie es ist.',
    'Several books in the library carry the same ASIN. Folder and runtime show what it is. Nothing is changed automatically.': 'Mehrere Bücher der Bibliothek haben dieselbe ASIN. Ordner und Laufzeit zeigen, was dahintersteckt. Automatisch wird nichts geändert.',
    'ABS lists the same folder twice (a scan duplicate): remove one entry in ABS, the files are there only once.': 'ABS führt denselben Ordner doppelt (Scan-Duplikat): einen Eintrag in ABS entfernen, die Dateien gibt es nur einmal.',
    'The audiobook is stored twice (two folders, same runtime): delete one copy.': 'Das Hörbuch liegt doppelt vor (zwei Ordner, gleiche Laufzeit): eine Kopie löschen.',
    'Two different recordings (runtimes differ) share one ASIN: one of them has the wrong ASIN.': 'Zwei verschiedene Aufnahmen (Laufzeit unterschiedlich) teilen sich eine ASIN: eine davon hat die falsche ASIN.',
    'Could not check ABS - compare the books.': 'ABS konnte nicht geprüft werden – bitte die Bücher vergleichen.',
    'Hardcover lists it under another title than Audible (titles agree to %(p)s %%; author: %(a)s). Open both links and check that it is the same book.':
        'Hardcover führt es unter einem anderen Titel als Audible (Titel stimmen zu %(p)s %% überein; Autor: %(a)s). Beide Links öffnen und prüfen, ob es dasselbe Buch ist.',
    'same': 'gleich', 'different': 'anders', 'unknown': 'unbekannt',
    'Languages of your books': 'Sprachen deiner Bücher',
    'Comma list, e.g. English, German. Audible editions in other languages are never taken; empty = any language': 'Mit Komma getrennt, z. B. English, German. Audible-Ausgaben in anderen Sprachen werden nie übernommen; leer = jede Sprache',
    'Wrong language': 'Falsche Sprache', 'read by': 'gelesen von', 'language': 'Sprache',
    'The language of these books is unknown or not one of your book languages (Settings → Audible), and the script could not prove the right one. Set it in ABS; the entry disappears with the next scan.':
        'Die Sprache dieser Bücher ist unbekannt oder keine deiner Buchsprachen (Einstellungen → Audible), und das Skript konnte die richtige nicht sicher belegen. Bitte in ABS setzen; der Eintrag verschwindet mit dem nächsten Scan.',
    'Missing volumes': 'Fehlende Bände', 'Missing': 'Fehlende Bände', 'Hide not yet released': 'Noch nicht erschienene ausblenden',
    'Volumes of your series that Audible lists but your library does not have. Another edition of a volume counts as present; box sets, dramatized editions, numberless entries and other languages are left out.':
        'Bände deiner Reihen, die Audible führt, die in deiner Bibliothek aber fehlen. Eine andere Ausgabe eines Bandes zählt als vorhanden; Box-Sets, Hörspielfassungen, Einträge ohne Nummer und andere Sprachen werden nicht gezählt.',
    '%(n)s volumes in %(s)s series': '%(n)s Bände in %(s)s Reihen', '%(n)s in your library': '%(n)s in deiner Bibliothek', 'releases %(d)s': 'erscheint %(d)s',
    'Nothing missing - or no scan has made the list yet.': 'Nichts fehlt – oder noch kein Scan hat die Liste erstellt.',
    'List missing volumes of your series': 'Fehlende Bände deiner Reihen auflisten', 'Checked at the end of every scan against Audible series lists (a few hundred requests per refresh)': 'Wird am Ende jedes Scans mit den Audible-Reihenlisten abgeglichen (einige hundert Anfragen pro Aktualisierung)',
    'Missing volumes: refresh Audible series lists after (days)': 'Fehlende Bände: Audible-Reihenlisten neu laden nach (Tagen)', 'New volumes on Audible show up at the latest after this time (1 = daily)': 'Neue Bände bei Audible erscheinen spätestens nach dieser Zeit (1 = täglich)',
    'Missing volumes: include novellas (0.5, 2.5 ...)': 'Fehlende Bände: Novellen einbeziehen (0.5, 2.5 …)',
    'announced': 'angekündigt',
    'Audible names %(a)s as author(s) of exactly this recording (same runtime and narrator).': 'Audible nennt %(a)s als Autor(en) genau dieser Aufnahme (gleiche Laufzeit und gleicher Sprecher).',
    'A person is never replaced automatically (pen names, editors, translations).': 'Eine Person wird nie automatisch ersetzt (Pseudonyme, Herausgeber, Übersetzungen).',
    "Apply: Audible's authors are written right away (can be undone). Discard: the authors stay.": 'Übernehmen: Die Autoren von Audible werden sofort geschrieben (rückgängig machbar). Verwerfen: Die Autoren bleiben.',
    'Saved. A scan is running right now: it is written for this book with the next scan.': 'Gespeichert. Gerade läuft ein Scan: es wird für dieses Buch mit dem nächsten Scan geschrieben.',
    'Saved - written after the running scan.': 'Gespeichert - wird nach dem laufenden Scan geschrieben.',  # F547
    'Apply: the ASIN is written right away (one scan of this book, locked). Discard: the book stays as it is and is not suggested again.': 'Übernehmen: Die ASIN wird sofort geschrieben (ein Scan nur dieses Buchs, gesperrt). Verwerfen: Das Buch bleibt wie es ist, der Vorschlag kommt nicht wieder.',
    'Apply: this Hardcover page is used for the rating right away. Discard: no Hardcover rating for this book.': 'Übernehmen: Diese Hardcover-Seite wird sofort für die Bewertung genutzt. Verwerfen: keine Hardcover-Bewertung für dieses Buch.',
    'Set %(l)s': '%(l)s setzen',
    'The language of these books is unknown or not one of your book languages (Settings → Audible), and the script could not prove the right one. A button sets it right away (can be undone).':
        'Die Sprache dieser Bücher ist unbekannt oder keine deiner Buchsprachen (Einstellungen → Audible), und das Skript konnte die richtige nicht sicher belegen. Ein Knopf setzt sie sofort (rückgängig machbar).',
    'Scan this book': 'Dieses Buch scannen', 'Test run': 'Testlauf', 'after Apply': 'nach Übernehmen', 'unchanged': 'unverändert', 'now': 'jetzt',
    'Open cover': 'Cover groß öffnen',
    'ABS backup': 'ABS-Backup', 'Metadata': 'Metadaten', 'Empty authors': 'Leere Autoren', 'Chapter check': 'Kapitelprüfung', 'E-book files (night)': 'E-Book-Dateien (nachts)',
    'Compare every book with Audible and set missing or wrong chapters on the pauses of the audio file': 'Jedes Buch mit Audible vergleichen und fehlende oder falsche Kapitel an den Pausen der Audiodatei setzen', 'Real authors': 'Echte Autoren', 'the chain is looking for a better file': 'die Kette sucht eine bessere Datei', 'file replaced, waits for the next chapter check': 'Datei ersetzt, wartet auf den nächsten Kapitel-Check', 'another edition swap is running': 'ein anderer Ausgaben-Tausch läuft', 'no better file found': 'keine bessere Datei gefunden', 'the chain cannot check it (no ASIN)': 'die Kette kann es nicht prüfen (keine ASIN)', 'The audiobook chain found no better file': 'Die Hörbuch-Kette hat keine bessere Datei gefunden', 'Its audio file is the problem (incomplete, damaged or chapters that fit no Audible edition). A redownload did not help: set the chapters in ABS (Edit > Chapters) or replace the file yourself.': 'Das Problem ist die Audiodatei (unvollständig, beschädigt oder Kapitel, die zu keiner Audible-Ausgabe passen). Ein Neudownload hat nicht geholfen: Kapitel in ABS setzen (Bearbeiten > Kapitel) oder die Datei selbst ersetzen.', 'The audiobook chain takes care of these': 'Darum kümmert sich die Hörbuch-Kette', 'the audio file is the problem; a redownload replaces it, nothing to do for you': 'das Problem ist die Audiodatei; ein Neudownload ersetzt sie, für dich nichts zu tun', 'waits for the chain': 'wartet auf die Kette', 'Clean up authors: unify spellings, remove illustrators, translators etc. (if a real author remains), delete authors without a single book - each step as set in the settings': 'Autoren aufräumen: Schreibweisen vereinheitlichen, Illustratoren, Übersetzer usw. entfernen (wenn ein echter Autor bleibt), Autoren ohne ein einziges Buch löschen - jeder Schritt wie in den Einstellungen gesetzt', 'Authors': 'Autoren', 'Series': 'Reihen',
    '"≠" is not an error: ABS values are only filled when empty.': '„≠“ ist kein Fehler: ABS-Werte werden nur gefüllt, wenn sie leer sind.',
    'A manual ASIN or link stays for good and is never replaced.': 'Eine manuelle ASIN oder ein Link bleibt dauerhaft und wird nie ersetzt.',
    'How sure the ASIN is this exact book (0–100).': 'Wie sicher die ASIN genau dieses Buch ist (0–100).',
    'Merged only when clearly the same series.': 'Zusammengeführt wird nur, was eindeutig dieselbe Reihe ist.',
    'Only what needs your decision. Nothing uncertain is written without you.': 'Nur was deine Entscheidung braucht. Unsicheres wird nie ohne dich geschrieben.',
    'Removes the chosen lines from the rating block (undoable).': 'Entfernt die gewählten Zeilen aus dem Bewertungsblock (rückgängig machbar).',
    'Books sharing one ASIN. Folder and runtime show why.': 'Bücher mit derselben ASIN. Ordner und Laufzeit zeigen warum.',
    'Not enough evidence for an automatic change: your call.': 'Zu wenig Belege für eine automatische Änderung: deine Entscheidung.',
    'Language unknown or not one of your book languages. A button sets it right away.': 'Sprache unbekannt oder keine deiner Buchsprachen. Ein Knopf setzt sie sofort.',
    'Volumes Audible lists for your series that you do not have yet. Other editions count as present.': 'Bände deiner Reihen, die Audible führt und dir noch fehlen. Andere Ausgaben zählen als vorhanden.',
    'Every series with its books. Completeness counts released volumes only.': 'Alle Reihen mit ihren Büchern. Vollständigkeit zählt nur erschienene Bände.',
    'Filter series': 'Reihen filtern', 'All': 'Alle', 'Incomplete': 'Unvollständig', 'Complete': 'Vollständig', 'Problems': 'Auffällig', 'Reload': 'Neu laden',
    '%(n)s books': '%(n)s Bücher', 'Same number twice': 'Gleiche Nummer doppelt', '%(n)s missing': '%(n)s fehlen',
    'Later volumes not checked: Audible has no list of this series': 'Spätere Bände nicht geprüft: Audible hat keine Liste dieser Reihe',
    'Later volumes not checked: Audible did not answer': 'Spätere Bände nicht geprüft: Audible hat nicht geantwortet',
    'Later volumes not checked: neither English nor German': 'Spätere Bände nicht geprüft: weder Englisch noch Deutsch',
    'Not checked: a collection of the publisher': 'Nicht geprüft: eine Sammelreihe des Verlags',
    'Audible does not list this series': 'Audible kennt diese Reihe nicht', 'Not checked: Audible only has a series of this name by another author': 'Nicht geprüft: Audible hat unter diesem Namen nur eine Reihe eines anderen Autors', 'Rename this series on all its books? (can be undone in the History)': 'Diese Reihe bei allen Büchern umbenennen? (im Verlauf rückgängig machbar)',
    'Rename / merge': 'Umbenennen / zusammenführen', 'An existing name merges the series.': 'Ein bestehender Name führt die Reihen zusammen.', 'No series found.': 'Keine Reihen gefunden.',
    'Select all': 'Alle auswählen', 'Apply selected': 'Auswahl übernehmen', 'Discard selected': 'Auswahl verwerfen', 'Select': 'Auswählen',
    'Keys: J/K next/previous · A apply · D discard · X select': 'Tasten: J/K weiter/zurück · A übernehmen · D verwerfen · X auswählen',
    'Hide hidden': 'Ausgeblendete verbergen', 'Show hidden (%(n)s)': 'Ausgeblendete zeigen (%(n)s)', 'Not interested: hide this series': 'Kein Interesse: Reihe ausblenden',
    'Show again': 'Wieder zeigen', 'Hide series': 'Reihe ausblenden', 'Not interested: hide this volume': 'Kein Interesse: Band ausblenden', 'show': 'zeigen', 'hide': 'ausblenden', 'new': 'neu',
    'new ASIN': 'neue ASIN', 'series': 'Reihen', 'titles': 'Titel', 'covers': 'Cover', 'review list': 'Prüfliste', 'errors': 'Fehler', 'done around': 'fertig gegen', 'books/min': 'Bücher/min',
    'switched off': 'abgeschaltet', 'blocked': 'blockiert', 'not used': 'nicht genutzt', '%(n)s requests left today': 'noch %(n)s Anfragen heute', 'last scan': 'letzter Scan',
    '%(a)s books · %(b)s series/authors · %(c)s other': '%(a)s Bücher · %(b)s Reihen/Autoren · %(c)s Sonstiges',
    'Search all changes': 'Alle Änderungen durchsuchen', 'Book title': 'Buchtitel', 'All fields': 'Alle Felder', 'Everyone': 'Alle', 'Script': 'Skript',
    'You (review list, book page, manual)': 'Du (Prüfliste, Buchseite, manuell)', 'from': 'von', 'to': 'bis', 'Filter': 'Filtern', '%(n)s changes': '%(n)s Änderungen',
    'showing %(n)s': '%(n)s angezeigt', 'Undo all %(n)s shown changes?': 'Alle %(n)s angezeigten Änderungen rückgängig machen?', 'Undo all shown': 'Alle angezeigten rückgängig',
    'No changes found.': 'Keine Änderungen gefunden.', 'Nothing to undo.': 'Nichts rückgängig zu machen.', 'Book': 'Buch',
    'Take the Audible value for this field? (can be undone)': 'Den Audible-Wert für dieses Feld übernehmen? (rückgängig machbar)', 'Take Audible': 'Audible übernehmen',
    'unlock': 'entsperren', 'lock': 'sperren', 'Locked fields are never changed by the script.': 'Gesperrte Felder ändert das Skript nie.',
    'Locked: the script never changes this field.': 'Gesperrt: Das Skript ändert dieses Feld nie.', 'Unlocked.': 'Entsperrt.',
    'Back to the default value (save to keep it)': 'Zurück auf den Standardwert (zum Behalten speichern)', 'default': 'Standard', 'on': 'an', 'off': 'aus',
    'Show the expert settings (intervals, tolerances, fine tuning)': 'Experten-Einstellungen zeigen (Intervalle, Toleranzen, Feinabstimmung)', 'Expert settings': 'Experten-Einstellungen',
    'books changed': 'Bücher geändert', 'new on the review list': 'neu auf der Prüfliste', 'new volumes released': 'neue Bände erschienen', 'Since your last visit': 'Seit deinem letzten Besuch',
    'Change the rating symbols of ALL books to the saved choice? (values stay, can be undone)': 'Bewertungssymbole ALLER Bücher auf die gespeicherte Auswahl ändern? (Werte bleiben, rückgängig machbar)',
    'Year of audiobooks': 'Jahr der Hörbücher', 'First publication of the book': 'Erstveröffentlichung des Buches', 'Release of the audiobook': 'Erscheinen des Hörbuchs', 'Year (audiobook)': 'Jahr (Hörbuch)',
    'The year ABS shows for audiobooks. Both years are kept, so switching is quick; e-books always show the first publication. For new books; "Change now" changes all existing ones':
        'Dieses Jahr zeigt ABS bei Hörbüchern. Beide Jahre bleiben gespeichert, das Umstellen geht deshalb schnell; E-Books zeigen immer die Erstveröffentlichung. Für neue Bücher; „Jetzt ändern“ stellt alle vorhandenen um',
    'Show the chosen year for ALL audiobooks? Only the year changes. A locked or hand-set first publication is kept and comes back when you switch back. Can be undone.': 'Das gewählte Jahr bei ALLEN Hörbüchern zeigen? Nur das Jahr ändert sich. Eine gesperrte oder von Hand gesetzte Erstveröffentlichung bleibt gespeichert und kommt beim Zurückschalten wieder. Rückgängig machbar.',
    'The existing audiobooks keep their year until you press "Change now" beside the choice.': 'Die vorhandenen Hörbücher behalten ihr Jahr, bis du neben der Auswahl auf „Jetzt ändern“ drückst.',
    'Year of the audiobooks: release of the audiobook': 'Jahr der Hörbücher: Erscheinen des Hörbuchs', 'Year of the audiobooks: first publication': 'Jahr der Hörbücher: Erstveröffentlichung', 'set by hand': 'von Hand gesetzt',
    "Audible's release date": 'Erscheinungsdatum bei Audible', 'the (P) year of the recording in the text': 'das (P)-Jahr der Aufnahme im Text', 'given by its own source': 'von der eigenen Quelle',
    'Change now': 'Jetzt ändern', 'Move the ratings of ALL books to the chosen position? (only the place changes, can be undone)': 'Die Bewertungen ALLER Bücher an die gewählte Stelle setzen? (nur die Stelle ändert sich, rückgängig machbar)',
    'For new and newly checked books; "Change now" moves the ratings of all existing ones': 'Für neue und neu geprüfte Bücher; „Jetzt ändern“ setzt die Bewertungen aller vorhandenen um',
    'The ratings of the existing books stay where they are until you press "Change now" beside the position.': 'Die Bewertungen der vorhandenen Bücher bleiben, wo sie sind, bis du neben der Position auf „Jetzt ändern“ drückst.',
    'Ratings below the description (all books)': 'Bewertungen unter die Beschreibung (alle Bücher)', 'Ratings above the description (all books)': 'Bewertungen über die Beschreibung (alle Bücher)',
    'Change all rating symbols': 'Alle Bewertungssymbole ändern', 'Save the new choice first.': 'Neue Auswahl vorher speichern.',
    'New and refreshed ratings use these; "Change all rating symbols" rewrites the existing ones': 'Neue und aufgefrischte Bewertungen nutzen diese; „Alle Bewertungssymbole ändern“ schreibt die bestehenden um',
    'missing': 'fehlen', 'Nothing found': 'Nichts gefunden',
    'Scan finished': 'Scan fertig', 'Errors': 'Fehler', 'Source switched off': 'Quelle abgeschaltet', 'New review entries': 'Neue Prüflisten-Einträge',
    'New volume released': 'Neuer Band erschienen', 'Weekly summary (Monday)': 'Wochenzusammenfassung (Montag)',
    'Several targets: separate the Apprise URLs with a space or comma.': 'Mehrere Ziele: Apprise-URLs mit Leerzeichen oder Komma trennen.',
    'ntfy: the server redirects http to https - use ntfys:// (nothing arrived).': 'ntfy: Der Server leitet http auf https um – bitte ntfys:// verwenden (es kam nichts an).',
    'ntfy: the server did not store the message - no permission for this topic? (with a login: user:password@ or tk_token@ before the host)': 'ntfy: Der Server hat die Nachricht nicht gespeichert – keine Berechtigung für dieses Thema? (mit Login: benutzer:passwort@ oder tk_token@ vor den Host)',
    'open on Audible': 'auf Audible öffnen',
    'Take Audible chapters': 'Kapitel von Audible übernehmen',
    "For files without proper chapters (none, one, only numbers) and only when they fit reliably: same length to 5 s, or the file's own chapter marks / Audible's intro-outro explain a difference up to 2 min. lock_chapters protects a book": 'Nur für Dateien ohne richtige Kapitel (keine, eines, nur Nummern) und nur, wenn sie zuverlässig passen: gleiche Länge auf 5 s, oder die Kapitelmarken der Datei bzw. Audibles Intro/Outro erklären eine Abweichung bis 2 Min. lock_chapters schützt ein Buch',
    'The audio file seems to lack about %(m)s minutes.': 'Der Audiodatei scheinen etwa %(m)s Minuten zu fehlen.',
    "Its chapters and Audible's runtime of the same book are longer than the file - an incomplete download or another (shorter) edition. Check the end of the book.": 'Kapitel und Audibles Laufzeit desselben Buchs sind länger als die Datei – ein unvollständiger Download oder eine andere (kürzere) Ausgabe. Prüfe das Ende des Buchs.',
    'ABS gave the newly added folder "%(n)s" the entry of another book ("%(t)s", folder "%(o)s").': 'ABS hat dem neu hinzugefügten Ordner „%(n)s“ den Eintrag eines anderen Buchs gegeben („%(t)s“, Ordner „%(o)s“).',
    'Title, author and all other data shown for this folder belong to the other book. The script does not touch it. Look up the right ASIN for this folder and set it as "another book" (book page > ASIN); the other folder gets a new entry from the library scan.': 'Titel, Autor und alle anderen Daten dieses Ordners gehören zum anderen Buch. Das Skript fasst den Eintrag nicht an. Suche die richtige ASIN für diesen Ordner und setze sie als „anderes Buch“ (Buchseite > ASIN); der andere Ordner bekommt beim Bibliotheks-Scan einen neuen Eintrag.',
    'A temporary file lies next to the real audio file: %(f)s': 'Neben der eigentlichen Audiodatei liegt eine temporäre Datei: %(f)s',
    'It is a half-written copy of an aborted conversion or download. It was excluded from playback (the duration is correct again), but the file is still in the book folder: delete it there.': 'Das ist eine halb geschriebene Kopie einer abgebrochenen Umwandlung oder eines Downloads. Sie wurde von der Wiedergabe ausgeschlossen (die Dauer stimmt wieder), liegt aber noch im Buchordner: lösche sie dort.',
    'Schedule: invalid cron expression "%(c)s" - not saved. It needs 5 fields separated by spaces: minute hour day month weekday, e.g. 0 */6 * * *': 'Zeitplan: ungültiger Cron-Ausdruck „%(c)s“ – nicht gespeichert. Er braucht 5 durch Leerzeichen getrennte Felder: Minute Stunde Tag Monat Wochentag, z. B. 0 */6 * * *',
    'Missing volumes as of %(d)s': 'Fehlende Bände, Stand %(d)s', 'New': 'Neu', 'Tiles': 'Kacheln', 'List': 'Liste', 'Released only': 'Nur erschienene',
    'Nothing missing.': 'Nichts fehlt.',
    'Every series with its books and the volumes you are missing. Tiles show covers, List only the gaps. Hide what does not interest you.': 'Jede Reihe mit ihren Büchern und den Bänden, die dir fehlen. Kacheln zeigen Cover, Liste nur die Lücken. Blende aus, was dich nicht interessiert.',
    "Audible's chapters for files without real chapters, when the runtime fits (no chapters at all: up to 60 s off)": 'Audible-Kapitel für Dateien ohne echte Kapitel, wenn die Laufzeit passt (ganz ohne Kapitel: bis 60 s Abweichung)',
    'Max. runtime difference for the ASIN to still count as this book. Lower = fewer matches': 'Max. Laufzeitabweichung, damit die ASIN noch als dieses Buch gilt. Niedriger = weniger Treffer',
    'Looks like Chrome to Goodreads (no real browser). At your own risk': 'Tritt bei Goodreads wie Chrome auf (kein echter Browser). Auf eigenes Risiko',
    'Book pages per scan; then only the search is used (bot check after 3-7 pages)': 'Buchseiten pro Scan; danach nur noch die Suche (Bot-Prüfung nach 3–7 Seiten)',
    'auto: every book once, then only new and changed books plus a few random ones': 'auto: jedes Buch einmal, danach nur neue und geänderte plus ein paar zufällige',
    'Removes illustrators, translators etc. from the author field if a real author remains': 'Entfernt Illustratoren, Übersetzer usw. aus dem Autorfeld, wenn ein echter Autor bleibt',
    'One spelling per genre; drops number-only and foreign-script genres': 'Eine Schreibweise pro Genre; entfernt reine Zahlen und Genres in fremder Schrift',
    'e.g. English, German. Editions in other languages are never used. Empty = all': 'z. B. English, German. Ausgaben in anderen Sprachen werden nie genommen. Leer = alle',
    'ABS backup before writing (at most once a day). If it fails, nothing is written': 'ABS-Backup vor dem Schreiben (höchstens einmal täglich). Schlägt es fehl, wird nichts geschrieben',
    'One per line: "Old => New" renames, "Old => -" blocks a genre': 'Eine Regel pro Zeile: „Alt => Neu“ benennt um, „Alt => -“ sperrt ein Genre',
    'Compares your series with Audible after every scan': 'Vergleicht deine Reihen nach jedem Scan mit Audible',
    'Deletes ABS authors without books (left over after merges)': 'Löscht ABS-Autoren ohne Bücher (Reste nach Zusammenführungen)',
    'Experimental: Goodreads blocks bots quickly; then it is skipped for the rest of the scan': 'Experimentell: Goodreads sperrt Bots schnell; dann wird es für den Rest des Scans übersprungen',
    'Searches per scan when no book page helps (about 25 a night are safe)': 'Suchen pro Scan, wenn keine Buchseite hilft (etwa 25 pro Nacht sind sicher)',
    'Looks for new books every N minutes and processes them at once. 0 = off': 'Sucht alle N Minuten nach neuen Büchern und bearbeitet sie sofort. 0 = aus',
    'For new ratings; "Change all rating symbols" updates existing ones': 'Für neue Bewertungen; „Alle Bewertungssymbole ändern“ passt vorhandene an',
    'Only for a verified ASIN; the old cover is backed up': 'Nur bei geprüfter ASIN; das alte Cover wird gesichert',
    'Free plan: 5,000 requests a day, paid: 50,000. Both 60 per minute': 'Gratis: 5.000 Anfragen pro Tag, bezahlt: 50.000. Beide 60 pro Minute',
    '1 book': '1 Buch',
    'All data shown belongs to the other book; the script leaves it alone. Set the right ASIN as "another book" on the book page.': 'Alle angezeigten Daten gehören zum anderen Buch; das Skript lässt den Eintrag in Ruhe. Setze auf der Buchseite die richtige ASIN als „anderes Buch“.',
    'A copy left over from an interrupted conversion or embedding. It is excluded from playback. It can be the only whole copy: delete it only when the book itself plays to the end.': 'Eine übrig gebliebene Kopie einer abgebrochenen Umwandlung oder Einbettung. Sie ist von der Wiedergabe ausgeschlossen. Sie kann die einzige vollständige Kopie sein: Lösche sie erst, wenn das Buch selbst bis zum Ende läuft.',
    'Light or dark: moon button at the top right. The first visit follows your system.': 'Hell oder dunkel: Mond-Knopf oben rechts. Beim ersten Besuch gilt die Systemeinstellung.',
    'Remove illustrators, translators etc. from the author field (if a real author remains)': 'Illustratoren, Übersetzer usw. aus dem Autorfeld entfernen (wenn ein echter Autor bleibt)',
    'No findings': 'Ohne Befund',
    'This book has no chapters.': 'Dieses Buch hat keine Kapitel.',
    'The chapters of this book run past the end of its audio file.': 'Die Kapitel dieses Buchs laufen über das Ende der Audiodatei hinaus.',
    "They were made for another file. Neither Audible's list nor the file's own marks fit its pauses, so nothing was changed automatically. In ABS: Edit > Chapters.": 'Sie gehören zu einer anderen Datei. Weder die Liste von Audible noch die Marken der Datei selbst passen zu ihren Sprechpausen, deshalb wurde nichts automatisch geändert. In ABS: Bearbeiten > Kapitel.',
    'The audio file was replaced; its %(n)s chapters no longer fit the new file (only %(p)s %% sit on its pauses).': 'Die Audiodatei wurde ersetzt; ihre %(n)s Kapitel passen nicht mehr zur neuen Datei (nur %(p)s %% liegen auf ihren Pausen).',
    "The chapters still belong to the old file, so they now start in the middle of sentences. Audible's chapter list does not fit the new file either, so nothing was changed automatically. In ABS: Edit > Chapters - shift or set the chapters to the new file and check them.": 'Die Kapitel gehören noch zur alten Datei und beginnen jetzt mitten im Satz. Audibles Kapitelliste passt auch nicht zur neuen Datei, deshalb wurde nichts automatisch geändert. In ABS: Bearbeiten > Kapitel - die Kapitel an die neue Datei anpassen oder neu setzen und prüfen.',
    "Audible's chapters could not be matched to the file reliably, so none were set. In ABS: Edit > Chapters > look up chapters, and check them.": 'Audibles Kapitel ließen sich der Datei nicht zuverlässig zuordnen, deshalb wurden keine gesetzt. In ABS: Bearbeiten > Kapitel > Kapitel suchen, und prüfen.',
    'Genres per book (max.)': 'Genres pro Buch (max.)', "Audible's genres stay first; genres only one book has go. 0 = no limit": 'Audibles Genres bleiben vorne; Genres, die nur ein Buch hat, fallen weg. 0 = ohne Grenze',
    "Other book folders lie inside this book's folder: %(f)s": 'Im Ordner dieses Buchs liegen weitere Buchordner: %(f)s',
    'ABS counts their audio as part of this book (wrong length). Move them next to this folder, or delete them if they are copies.': 'ABS zählt deren Audio zu diesem Buch (falsche Länge). Verschiebe sie neben diesen Ordner oder lösche sie, wenn es Kopien sind.',
    "The audio is %(m)s minutes longer than Audible's edition.": 'Das Audio ist %(m)s Minuten länger als Audibles Ausgabe.',
    'The content may be in the file twice, or it is a collection or another edition. Listen to the middle and the end of the file.': 'Vielleicht ist der Inhalt doppelt in der Datei, oder es ist eine Sammlung bzw. andere Ausgabe. Hör in die Mitte und das Ende der Datei.',
    'warning': 'Warnung', 'error': 'Fehler', 'stopped': 'abgebrochen', 'running': 'läuft', 'ok': 'ok',
    # scan result line (run_summary)
    "%(n)s checked": "%(n)s geprüft", "%(n)s rated": "%(n)s bewertet", "%(n)s changed by hand": "%(n)s von Hand geändert",
    "%(n)s with new metadata": "%(n)s mit neuen Metadaten", "%(n)s ASINs found": "%(n)s ASINs gefunden", "%(n)s ASINs replaced": "%(n)s ASINs ersetzt",
    "%(n)s ISBNs added": "%(n)s ISBNs ergänzt", "%(n)s ISBNs fixed": "%(n)s ISBNs korrigiert", "%(n)s without ratings yet": "%(n)s noch ohne Bewertungen",
    "%(n)s not on Goodreads": "%(n)s nicht auf Goodreads", "%(n)s covers": "%(n)s Cover", "%(n)s series merged": "%(n)s Reihen zusammengeführt",
    "next/previous": "weiter/zurück", "apply": "übernehmen", "discard": "verwerfen", "select": "auswählen",
    "%(n)s errors": "%(n)s Fehler", "%(n)s Goodreads lookups deferred": "%(n)s Goodreads-Abfragen verschoben", "nothing changed": "nichts geändert",
    # release calendar (Google)
    "Calendar": "Kalender", "Release calendar in Google Calendar": "Erscheinungskalender in Google Kalender",
    "Announced volumes of your series with a release date become all-day events. Synced after every scan": "Angekündigte Bände deiner Serien mit Erscheinungsdatum werden ganztägige Termine. Abgleich nach jedem Scan",
    "Calendar ID": "Kalender-ID", "Google Calendar → settings of the calendar → Integrate calendar → Calendar ID": "Google Kalender → Einstellungen des Kalenders → Kalender integrieren → Kalender-ID",
    "Service account key (JSON)": "Dienstkonto-Schlüssel (JSON)",
    "Paste the content of the downloaded key file. Only this one calendar is shared with it": "Inhalt der heruntergeladenen Schlüsseldatei einfügen. Nur dieser eine Kalender ist dafür freigegeben",
    "Sync now": "Jetzt abgleichen", "Calendar: %(e)s": "Kalender: %(e)s", "Access OK.": "Zugriff OK.", "A sync would write:": "Ein Abgleich würde schreiben:", "Synced.": "Abgeglichen.",
    "%(w)s announced volumes with a date · %(c)s new · %(u)s changed · %(d)s removed · %(k)s unchanged": "%(w)s angekündigte Bände mit Datum · %(c)s neu · %(u)s geändert · %(d)s entfernt · %(k)s unverändert",
    "Last sync": "Letzter Abgleich", "%(c)s new · %(u)s changed · %(d)s removed": "%(c)s neu · %(u)s geändert · %(d)s entfernt",
    "Setup (once, about 10 minutes): see the README, section Release calendar.": "Einrichtung (einmalig, etwa 10 Minuten): siehe README, Abschnitt Release calendar.",
    # Goodreads background mode (2026-11-18)
    'Goodreads background mode': 'Goodreads-Hintergrundmodus',
    'Minutes between two books': 'Minuten zwischen zwei Büchern',
    'With a little jitter. Fewer minutes = faster, but Goodreads blocks sooner': 'Mit etwas Zufallsabweichung. Weniger Minuten = schneller, aber Goodreads sperrt eher',
    'Books per day at most': 'Bücher pro Tag höchstens',
    'Pause after a block (minutes)': 'Pause nach einer Sperre (Minuten)',
    'Doubles with every block in a row, at most 24 hours': 'Verdoppelt sich mit jeder Sperre in Folge, höchstens 24 Stunden',
    'Seconds between two requests of one book': 'Sekunden zwischen zwei Anfragen zu einem Buch',
    'Ratings in their own background mode: one book every few minutes, apart from the scans': 'Bewertungen im eigenen Hintergrundmodus: ein Buch alle paar Minuten, getrennt von den Scans',
    'Goodreads is not part of a scan: it runs in its own background mode.': 'Goodreads gehört nicht zum Scan: Es läuft in einem eigenen Hintergrundmodus.',
    'waits until the scan is over': 'wartet, bis der Scan fertig ist',
    'paused until %(t)s (Goodreads blocked)': 'pausiert bis %(t)s (Goodreads hat gesperrt)',
    'starting …': 'startet …',
    'next book in about %(n)s min': 'nächstes Buch in etwa %(n)s Min.',
    '%(n)s of max. %(m)s books today': '%(n)s von max. %(m)s Büchern heute',
    '%(n)s books with a Goodreads rating': '%(n)s Bücher mit Goodreads-Bewertung',
    'Scans check Audible and Hardcover; Goodreads runs on its own.': 'Scans prüfen Audible und Hardcover; Goodreads läuft eigenständig.',
    'background mode': 'Hintergrundmodus',
    'Two separate modes: scans check Audible and Hardcover; Goodreads runs on its own in the background, one book every few minutes, because Goodreads blocks quick bursts. It pauses while a scan runs.': 'Zwei getrennte Modi: Scans prüfen Audible und Hardcover; Goodreads läuft eigenständig im Hintergrund, ein Buch alle paar Minuten, weil Goodreads schnelle Abfrage-Schübe sperrt. Während eines Scans pausiert es.',
    'Now': 'Jetzt',
    'Two separate modes': 'Zwei getrennte Modi',
    'Scans check Audible and Hardcover - on your schedule or when you start one. Goodreads runs on its own in the background: one book every few minutes, because Goodreads blocks quick bursts. It pauses while a scan runs. Switch it on and set the pace under Settings → Sources → Goodreads.': 'Scans prüfen Audible und Hardcover – nach deinem Zeitplan oder wenn du einen startest. Goodreads läuft eigenständig im Hintergrund: ein Buch alle paar Minuten, weil Goodreads schnelle Abfrage-Schübe sperrt. Während eines Scans pausiert es. Einschalten und Tempo einstellen unter Einstellungen → Quellen → Goodreads.',
    'waits for the scan': 'wartet auf den Scan', 'paused until %(t)s': 'pausiert bis %(t)s',
})
add({  # tour update 2026-11-19: Goodreads, news since the last visit, missing volumes + calendar, fresh ratings, rating tags
    'ABS Ratings writes Audible, Hardcover and Goodreads ratings into your book descriptions and repairs metadata: ASIN, series, authors, titles, genres, chapters, covers. This tour walks through every page and points at the important parts. You can restart it under Settings.':
        'ABS Ratings schreibt Bewertungen von Audible, Hardcover und Goodreads in deine Buchbeschreibungen und repariert Metadaten: ASIN, Reihen, Autoren, Titel, Genres, Kapitel, Cover. Diese Tour geht durch alle Seiten und zeigt die wichtigen Stellen. Du kannst sie unter Einstellungen erneut starten.',
    'Since your last visit': 'Seit deinem letzten Besuch',
    'Books that changed, new entries on the review list and newly released volumes of your series since you last opened the app. Each part is a link.':
        'Geänderte Bücher, neue Einträge in der Prüfliste und neu erschienene Bände deiner Reihen seit du die App zuletzt geöffnet hast. Jeder Teil ist ein Link.',
    'Missing volumes and release calendar': 'Fehlende Bände und Erscheinungskalender',
    'After every scan your series are compared with Audible. "New" shows volumes released since the last look, "Released only" hides announced ones. Announced volumes with a date can go into a Google calendar as all-day events: Settings → Calendar.':
        'Nach jedem Scan werden deine Reihen mit Audible abgeglichen. „Neu“ zeigt seit dem letzten Blick erschienene Bände, „Nur erschienene“ blendet angekündigte aus. Angekündigte Bände mit Datum können als ganztägige Termine in einen Google-Kalender: Einstellungen → Kalender.',
    'Sections on the left: connection, run and schedule, sources (Audible, Hardcover and the Goodreads background mode), metadata and rating block, series & authors, notifications, calendar, language. Each section has its own save button; "Expert settings" at the top shows the fine tuning.':
        'Bereiche links: Verbindung, Lauf und Zeitplan, Quellen (Audible, Hardcover und der Goodreads-Hintergrundmodus), Metadaten und Bewertungsblock, Reihen & Autoren, Benachrichtigungen, Kalender, Sprache. Jeder Bereich hat einen eigenen Speichern-Knopf; „Experten-Einstellungen“ oben zeigt die Feineinstellungen.',
    'Fresh ratings': 'Aktuelle Bewertungen',
    'Every book is checked again after the days set under Run → "Refresh after". New releases gain many ratings at first: switch on "Refresh new releases more often" and they are checked sooner. Quick mode looks for new books every few minutes and processes them at once.':
        'Jedes Buch wird nach den Tagen unter Lauf → „Auffrischen nach“ erneut geprüft. Neuerscheinungen sammeln anfangs viele Bewertungen: Mit „Neue Releases öfter auffrischen“ werden sie früher geprüft. Der Schnellmodus sucht alle paar Minuten nach neuen Büchern und verarbeitet sie sofort.',
    'Tags to filter in ABS': 'Tags zum Filtern in ABS',
    'The script sets tags you can filter by in ABS: "Audible 4.5+", "4.7+", "4.9+" and "Hardcover 4.0+", "4.2+", "4.4+" (only the highest level, at least 50 ratings), "Full Cast" and themes like "Dragons". They follow the rating and go when it drops.':
        'Das Skript setzt Tags, nach denen du in ABS filtern kannst: „Audible 4.5+“, „4.7+“, „4.9+“ und „Hardcover 4.0+“, „4.2+“, „4.4+“ (nur die höchste Stufe, ab 50 Bewertungen), „Full Cast“ und Themen wie „Dragons“. Sie folgen der Bewertung und verschwinden, wenn sie sinkt.',
    'Lock tags in ABS keep the script away from a field: lock_series, lock_title, lock_asin, lock_authors, lock_chapters … or lock_all for the whole book. Everything else the script may correct.':
        'Lock-Tags in ABS halten das Skript von einem Feld fern: lock_series, lock_title, lock_asin, lock_authors, lock_chapters … oder lock_all für das ganze Buch. Alles andere darf das Skript korrigieren.',
})
add({  # tour 2026-11-19: Goodreads trickle mode and release calendar in detail
    "Scans check Audible and Hardcover - on your schedule or when you start one. Goodreads runs on its own in a trickle: one book every few minutes (with a little jitter) up to a daily maximum, because Goodreads blocks quick bursts. It pauses while a scan runs and after a block (the pause doubles with every block in a row). This card shows the state, the next book and the books done today; switch it on and set the pace under Settings → Sources → Goodreads.":
        "Scans prüfen Audible und Hardcover – nach deinem Zeitplan oder wenn du einen startest. Goodreads läuft getrennt im Tröpfchenmodus: ein Buch alle paar Minuten (leicht zufällig gestreut) bis zu einem Tageshöchstwert, weil Goodreads schnelle Abfragen blockt. Er pausiert, solange ein Scan läuft, und nach einer Sperre (die Pause verdoppelt sich mit jeder weiteren Sperre in Folge). Diese Karte zeigt Zustand, nächstes Buch und den Zähler von heute; einschalten und Tempo einstellen unter Einstellungen → Quellen → Goodreads.",
    'Release calendar': 'Erscheinungskalender',
    'Settings → Calendar puts announced volumes of your series with a release date into one Google calendar of yours as all-day events. Set up once with a service account (README, about 10 minutes). It syncs after every scan: changed dates are moved, volumes that arrived in the library or that you hid are removed. Other entries in that calendar are never touched. "Test" shows what a sync would write, "Sync now" writes it.':
        'Einstellungen → Kalender trägt angekündigte Bände deiner Reihen mit Erscheinungsdatum als ganztägige Termine in einen deiner Google-Kalender ein. Einmalig mit einem Dienstkonto einrichten (README, etwa 10 Minuten). Abgeglichen wird nach jedem Scan: geänderte Termine werden verschoben, Bände, die in der Bibliothek angekommen sind oder die du ausgeblendet hast, werden entfernt. Andere Einträge in diesem Kalender werden nie angefasst. „Testen“ zeigt, was ein Abgleich schreiben würde, „Jetzt abgleichen“ schreibt es.',
})
add({'copy in ABS metadata': 'Kopie in ABS-Metadaten', 'image in the book folder': 'Bild im Buchordner', 'same image, only stored on the cache': 'gleiches Bild, nur auf dem Cache gespeichert',
     'ABS keeps the same image in its metadata folder now; the file in the book folder is untouched. ABS copies a folder image there again whenever it is chosen, so there is nothing to restore.':
         'ABS hält dasselbe Bild jetzt in seinem Metadaten-Ordner; die Datei im Buchordner bleibt unverändert. ABS kopiert ein Ordnerbild bei jeder Auswahl wieder dorthin, daher gibt es nichts zurückzusetzen.'})  # cover moved to /metadata 2026-11-19
add({'Quick mode: write metadata into the files of new books': 'Schnellmodus: Metadaten in die Dateien neuer Bücher schreiben',
     'After the check ABS writes the metadata into the audio files (backup kept). Only books added < 24 h ago':
         'Nach der Prüfung schreibt ABS die Metadaten in die Audiodateien (mit Sicherung). Nur Bücher, die vor < 24 h dazukamen'})  # EMBED_NEW_BOOKS 2026-12-06
add({'Keep folder covers in ABS metadata': 'Ordner-Cover in den ABS-Metadaten ablegen',
     'A cover ABS took from the book folder is copied once into its metadata folder (cache), so apps no longer wake the disk. Same image, the folder file stays; also for locked covers':
         'Ein Cover, das ABS aus dem Buchordner übernommen hat, wird einmal in seinen Metadaten-Ordner (Cache) kopiert, damit Apps die Platte nicht mehr wecken. Gleiches Bild, die Datei im Ordner bleibt; auch für gesperrte Cover'})

# review list: mark every entry, process all at once; 'Other' groups hidden as intended (user 2026-11-24)
add({'Mark all: apply': 'Alle markieren: übernehmen',
     'Mark all: discard': 'Alle markieren: verwerfen',
     'Clear marks': 'Markierungen löschen',
     'Mark every entry, then process them all at once.': 'Jeden Eintrag markieren, dann alle auf einmal abarbeiten.',
     'unmark': 'Markierung entfernen',
     'Process marked entries': 'Markierte abarbeiten',
     '%(a)s to apply · %(d)s to discard': '%(a)s übernehmen · %(d)s verwerfen',
     'Hidden': 'Ausgeblendet',
     'Back to the open entries': 'Zurück zu den offenen Einträgen',
     '%(n)s hidden - show': '%(n)s ausgeblendet – anzeigen',
     'Show again': 'Wieder anzeigen',
     'Hide for good': 'Dauerhaft ausblenden',
     'Hide': 'Ausblenden',
     'Shown again.': 'Wird wieder angezeigt.',
     'Hidden. It comes back only when the group changes.': 'Ausgeblendet. Es erscheint nur wieder, wenn sich die Gruppe ändert.',
     'A scan is running right now - nothing was changed. Your marks are kept; process them when it is done.':
         'Gerade läuft ein Scan – es wurde nichts geändert. Deine Markierungen bleiben erhalten; arbeite sie ab, sobald er fertig ist.'})

# overview, shorter (user 2026-11-24: 'das muss deutlich kürzer gehen')
add({'checked': 'geprüft', 'books': 'Bücher', 'series/authors': 'Reihen/Autoren', 'other': 'Sonstiges', 'Nothing open': 'Nichts offen',
     'New books: waits for the conversion of the audiobook chain': 'Neue Bücher: wartet auf die Umwandlung der Kette',
     'New books every %(n)s min': 'Neue Bücher alle %(n)s Min.', 'Scans and history': 'Scans und Verlauf',
     '%(n)s / %(m)s today': '%(n)s / %(m)s heute', 'next in %(n)s min': 'nächstes in %(n)s Min.', 'Background mode is off': 'Hintergrundmodus aus',
     '%(n)s more checks without findings': '%(n)s weitere Prüfungen ohne Befund', 'All %(n)s checks without findings': 'Alle %(n)s Prüfungen ohne Befund',
     'Present': 'Vorhanden'})

# settings, 6 sections + sub-headings (user 2026-11-24)
add({'Scans': 'Scans', 'System': 'System', 'Scope': 'Umfang', 'Refresh': 'Aktualisierung', 'Extras': 'Extras', 'Rating block': 'Bewertungsblock',
     'Covers and chapters': 'Cover und Kapitel', 'Selection': 'Auswahl', 'Genres': 'Genres', 'up': 'nach oben', 'down': 'nach unten'})

add({'The scan stops shortly before the daily limit': 'Der Scan stoppt kurz vor dem Tageslimit', 'Pauses while a scan runs': 'Pausiert, während ein Scan läuft'})

add({'Account and data': 'Konto und Daten', 'Tour': 'Einführung'})

# run names and scan results in the UI language (user 2026-11-24)
add({'Quick mode: %(n)s new books': 'Schnellmodus: %(n)s neue Bücher', 'Quick mode: 1 new book': 'Schnellmodus: 1 neues Buch', 'quick mode': 'Schnellmodus',
     '%(n)s books from the review list': '%(n)s Bücher aus der Prüfliste', '%(n)s × %(k)s from the review list': '%(n)s × %(k)s aus der Prüfliste',
     '%(n)s × from the review list': '%(n)s × aus der Prüfliste', 'Series removed (review list): %(t)s': 'Reihe entfernt (Prüfliste): %(t)s',
     '%(k)s from the review list: %(t)s': '%(k)s aus der Prüfliste: %(t)s', '%(k)s: %(t)s': '%(k)s: %(t)s', 'Series renamed: %(t)s': 'Reihe umbenannt: %(t)s',
     'Change all rating symbols (%(t)s)': 'Alle Bewertungssymbole ändern (%(t)s)', 'Authors': 'Autoren', 'Title': 'Titel', 'Language': 'Sprache',
     '%(n)s ASIN found': '%(n)s ASIN gefunden', '%(n)s ASIN replaced': '%(n)s ASIN ersetzt', '%(n)s ISBN added': '%(n)s ISBN ergänzt',
     '%(n)s ISBN fixed': '%(n)s ISBN korrigiert', '%(n)s series merged (one)': '%(n)s Reihe zusammengeführt', '%(n)s error': '%(n)s Fehler',
     '%(n)s Goodreads lookup deferred': '%(n)s Goodreads-Abfrage verschoben', 'process ended without a summary': 'Prozess ohne Zusammenfassung beendet'})

add({'%(n)s older changes': '%(n)s ältere Änderungen', 'Written to ABS unless marked otherwise.': 'In ABS geschrieben, sofern nicht anders markiert.'})

add({'Chapters': 'Kapitel'})
add({'today %(t)s': 'heute %(t)s', 'tomorrow %(t)s': 'morgen %(t)s', 'Next scheduled scan': 'Nächster geplanter Scan'})
add({'Advanced settings': 'Erweiterte Einstellungen', 'Back to the default: %(v)s (save to keep it)': 'Zurück zum Standard: %(v)s (zum Übernehmen speichern)'})
add({'Genre or tag only this volume has': 'Genre oder Tag, das nur dieser Band hat',
     'Audience genres (Young Adult, Children) or Tie-In on ONE volume of a series, while at least 3 other volumes never have it - often a wrong Audible category. Removed values are never added again.':
     'Zielgruppen-Genres (Young Adult, Kinder) oder Tie-In bei EINEM Band einer Reihe, während mindestens 3 andere Bände es nie haben – oft eine falsche Audible-Kategorie. Entfernte Werte werden nie wieder gesetzt.',
     'none of the other %(n)s volumes': 'keiner der anderen %(n)s Bände'})
add({'Genre or tag removed (review list): %(t)s': 'Genre oder Tag entfernt (Prüfliste): %(t)s'})
add({'ABS lists the same audio file twice: %(f)s': 'ABS führt dieselbe Audiodatei doppelt: %(f)s',
     'A known ABS scan glitch after a folder move: ABS shows twice the length. The file itself is fine; the script counts it once.':
         'Ein bekannter ABS-Scanfehler nach dem Verschieben eines Ordners: ABS zeigt die doppelte Länge. Die Datei selbst ist in Ordnung; das Skript zählt sie nur einmal.'})
add({'%(n)s entries cannot be applied automatically (fix them in ABS or discard them) - they stay on the list.':
         '%(n)s Einträge lassen sich nicht automatisch übernehmen (in ABS korrigieren oder verwerfen) - sie bleiben auf der Liste.',
     'ABS not reachable: %(n)s entries stay on the list - process them again later.':
         'ABS nicht erreichbar: %(n)s Einträge bleiben auf der Liste - später erneut verarbeiten.'})
add({'The page was out of date - nothing was undone. Please check the list and try again.':
         'Die Seite war veraltet - nichts wurde rückgängig gemacht. Bitte die Liste prüfen und erneut versuchen.'})
add({'Closed automatically': 'Automatisch erledigt',  # F698
     'the runs re-check every open entry; these no longer applied (last 7 days)':
         'die Läufe prüfen jeden offenen Eintrag erneut; diese trafen nicht mehr zu (letzte 7 Tage)',
     'It is very probably this recording. The same: %(e)s. Not proven: %(m)s. Listen to the first minute and compare it with the Audible page.':
         'Sehr wahrscheinlich ist es diese Aufnahme. Gleich: %(e)s. Nicht bewiesen: %(m)s. Die erste Minute anhören und mit der Audible-Seite vergleichen.',  # F1119
     'no Audible product of this recording is known, so nobody has its chapters: looked for again with every search for its ASIN':
         'zu dieser Aufnahme ist kein Audible-Produkt bekannt, Kapitel hat also niemand: wird bei jeder ASIN-Suche erneut gesucht',
     'only the listing of ABS is wrong (one file listed twice); the file is fine and is counted once here': 'nur die Liste von ABS ist falsch (eine Datei doppelt); die Datei ist in Ordnung und wird hier einmal gezählt',
     'known: the ASIN is of another recording, Audible does not sell this one; nothing is taken from it': 'bekannt: Die ASIN gehört zu einer anderen Aufnahme, diese verkauft Audible nicht; von dort wird nichts übernommen',
     'a series only Hardcover names, with no other volume here: not taken': 'eine Reihe, die nur Hardcover nennt, ohne weiteren Band hier: nicht übernommen',
     'an e-book: nothing for the list of the audiobooks': 'ein E-Book: gehört nicht auf die Liste der Hörbücher',
     'the book has this Hardcover book now': 'das Buch hat dieses Hardcover-Buch jetzt',
     "refused: Hardcover's book is another volume of the series": 'abgelehnt: Das Hardcover-Buch ist ein anderer Band der Reihe',
     'the same title behind the series name, the same author: taken with the next Hardcover answer': 'gleicher Titel hinter dem Reihennamen, gleicher Autor: wird mit der nächsten Hardcover-Antwort übernommen',
     'the file is complete: the whole text of the book is read in it (checked by the audiobook chain)': 'die Datei ist vollständig: der ganze Text des Buchs wird darin gelesen (von der Hörbuch-Kette geprüft)',
     'the hold has ended: these changes are free, written, or dropped after 7 days (these books keep their values for 30 days)': 'die Sperre ist beendet: diese Änderungen sind freigegeben, geschrieben oder nach 7 Tagen verworfen (diese Bücher behalten ihre Werte 30 Tage lang)',
     'nothing to decide': 'nichts zu entscheiden', 'nothing better yet, the search goes on': 'noch nichts Besseres, die Suche läuft weiter',  # F1118
     'done': 'erledigt', 'merged': 'zusammengeführt', 'accepted': 'akzeptiert'})

# --- F900: self-check of new books (overview + review list) ---
add({
    'New books': 'Neue Bücher', 'Appears after the first new book has been processed.': 'Erscheint, sobald das erste neue Buch bearbeitet ist.',
    'Graphic Audio': 'Graphic Audio', 'Manga': 'Manga', '%(x)s of the last %(y)s came in with a wrong value. Up to 5 is normal; they are corrected already.': '%(x)s der letzten %(y)s kamen mit einem falschen Wert an. Bis zu 5 sind normal; sie sind schon korrigiert.',  # F2261
    # F1350
    'The last 100 new books of each kind': 'Die letzten 100 neuen Bücher jeder Art', 'Audiobooks': 'Hörbücher', 'E-books': 'E-Books', 'Audiobook': 'Hörbuch', 'E-book': 'E-Book',
    'Was wrong': 'War falsch', 'Filled later': 'Später ergänzt', 'Of these changed by you': 'Davon von dir geändert', 'Changed later': 'Später geändert', 'First value': 'Erster Wert', 'Value now': 'Wert jetzt',
    'Changed by': 'Geändert durch', 'By field': 'Nach Feld', 'By week': 'Nach Woche', 'Week from': 'Woche ab', 'Not counted': 'Nicht mitgezählt', 'you': 'du', 'the tool': 'das Programm',
    'Counted: title, author, series with number, and narrator, when they changed within 14 days after the import. Was wrong = another value stood there first. Filled later = it was empty first.':
        'Gezählt werden Titel, Autor, Reihe mit Nummer und Sprecher, wenn sie sich in den ersten 14 Tagen nach dem Import geändert haben. War falsch = zuerst stand dort ein anderer Wert. Später ergänzt = es war zuerst leer.',
    'New audiobooks are getting worse: %(x)s of the last %(y)s came in with a wrong title, author, series or narrator. Up to 5 is normal. You need not do anything for these books, they are corrected already.':
        'Neue Hörbücher werden schlechter: %(x)s der letzten %(y)s kamen mit falschem Titel, Autor, falscher Reihe oder falschem Sprecher an. Bis zu 5 sind normal. Für diese Bücher musst du nichts tun, sie sind schon korrigiert.',
    'New e-books are getting worse: %(x)s of the last %(y)s came in with a wrong title, author, series or narrator. Up to 5 is normal. You need not do anything for these books, they are corrected already.':
        'Neue E-Books werden schlechter: %(x)s der letzten %(y)s kamen mit falschem Titel, Autor, falscher Reihe oder falschem Sprecher an. Bis zu 5 sind normal. Für diese Bücher musst du nichts tun, sie sind schon korrigiert.',
    "the book's other edition (audiobook / e-book)": 'die andere Ausgabe des Buchs (Hörbuch / E-Book)', 'the folder name': 'der Ordnername', 'the step for this library': 'der Schritt für diese Bibliothek', 'the file itself': 'die Datei selbst',
    'a check of the whole series': 'eine Prüfung der ganzen Reihe', 'a rule for spelling and form': 'eine Regel für Schreibweise und Form', 'another rule of the tool': 'eine andere Regel des Programms',
    'subtitle, year or publisher corrected': 'Untertitel, Jahr oder Verlag korrigiert',
    'only the spelling corrected': 'nur die Schreibweise korrigiert', 'series only renamed, joined or added': 'Reihe nur umbenannt, zusammengelegt oder ergänzt',
    'file replaced later': 'Datei später ersetzt', 'the missing fields are filled now': 'die fehlenden Angaben sind jetzt da', 'something is still missing': 'es fehlt noch etwas',
    'Right at once': 'Direkt richtig',
    'Date': 'Datum', 'empty': 'leer', 'Details missing': 'Angaben fehlen', 'Still empty one day after the import: %(f)s': 'Einen Tag nach dem Import noch leer: %(f)s',
    'No source had it so far. Add it in ABS if you know it; the entry goes by itself as soon as it is filled.': 'Bisher hatte es keine Quelle. Trag es in ABS ein, wenn du es weißt; der Eintrag verschwindet von selbst, sobald es ausgefüllt ist.',
    # F1670: authors
    'Photos and biographies of the authors': 'Fotos und Biografien der Autoren',
    'Filled automatically for new authors and those without one, in the manga and Graphic Audio libraries too, only for people your books prove (Audible, Hardcover, Wikipedia, the e-book itself). Yours are never replaced': 'Werden für neue Autoren und solche ohne Foto oder Biografie automatisch ergänzt, auch in den Manga- und Graphic-Audio-Bibliotheken, nur für Personen, die deine Bücher belegen (Audible, Hardcover, Wikipedia, das E-Book selbst). Deine eigenen werden nie ersetzt',
    'Photos and biographies of the authors are switched off. Switch them on and save first.': 'Fotos und Biografien der Autoren sind ausgeschaltet. Schalte sie ein und speichere zuerst.',
    'Look up every author without a photo or biography now? Takes up to an hour; scans wait that long. Can be undone.': 'Jetzt alle Autoren ohne Foto oder Biografie nachschlagen? Dauert bis zu einer Stunde, so lange warten die Scans. Rückgängig machbar.',
    'Fill now': 'Jetzt ergänzen',
    'Why some are missing': 'Warum einige fehlen',
    'Photo': 'Foto',
    'Biography': 'Biografie',
    'Both': 'Beides',
    'The proven sources have none': 'Die belegten Quellen haben nichts',
    'Found, but not usable (too small, a logo, too short)': 'Gefunden, aber nicht brauchbar (zu klein, ein Logo, zu kurz)',
    'Could be another person of the same name': 'Könnte eine andere Person gleichen Namens sein',
    'No source knows the author by your books': 'Keine Quelle kennt den Autor über deine Bücher',
    'Refused by hand': 'Von Hand abgelehnt',
    'A source did not answer, asked again tomorrow': 'Eine Quelle hat nicht geantwortet, morgen neuer Versuch',
    'Not looked at yet': 'Noch nicht nachgesehen',
    'An author counts once per library.': 'Ein Autor zählt je Bibliothek einmal.',
    'Open ones are asked again after 30 and 90 days, then twice a year.': 'Offene werden nach 30 und 90 Tagen erneut gefragt, danach zweimal im Jahr.',
    'Switched off in the settings.': 'In den Einstellungen ausgeschaltet.',
    'E-books and dramatized audiobooks': 'E-Books und Hörspiele',
    'A scan looks at this book alone (for an e-book also at its audiobook), by the same rules as in the daily scan.': 'Ein Scan sieht nur dieses eine Buch an (bei einem E-Book auch sein Hörbuch), nach denselben Regeln wie der tägliche Scan.',
})
