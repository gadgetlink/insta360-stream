# AGENTS.md

## Projekt

- Zweck: Rust-Bibliothek, die die Live-Vorschau einer Insta360 X5 über WLAN empfängt (inoffizielles, per Reverse Engineering ermitteltes Protokoll).
- Sprache und Version: Rust, Edition 2024
- Einstiegspunkt: `src/lib.rs`, API ab `client::Camera`

## Befehle

| Zweck | Befehl |
| --- | --- |
| Bauen | `cargo build --all-targets --locked` |
| Alle Tests | `cargo test --locked` |
| Einzelner Test | `cargo test --locked --test client stream_ends_when_camera_disconnects` |
| Linten | `cargo clippy --all-targets --locked -- -D warnings` |
| Formatieren | `cargo fmt` |
| Formatierung prüfen | `cargo fmt --check` |

## Regeln

- Größere Aufgaben zuerst planen: Module und Funktionen mit Aufgabe und Signatur auflisten und zeigen, dann Funktion für Funktion umsetzen.
- Code modular halten: eine Aufgabe pro Funktion, Berechnung getrennt von Ein-/Ausgabe und Plots.
- Neue Funktionen in der Testumgebung des Projekts testen, wenn es sinnvoll möglich ist. Sonst nennen, was ungetestet bleibt.
- Bei Bibliotheken gehört eine Test-Suite dazu. Jede neue Funktion und jeder behobene Fehler bekommt einen Test.
- Performance messen, nicht raten. Aussagen wie „schneller“ mit Messwerten vorher und nachher belegen.
- Keine Funktionen oder Optionen erfinden. Unsichere APIs in der Dokumentation oder im Quelltext der installierten Version nachschlagen.
- Nach Umbenennungen das ganze Projekt nach dem alten Namen durchsuchen.
- Neue Abhängigkeiten nur nach Rückfrage.
- Nicht ändern: `Cargo.lock` (erzeugt Cargo)

## Bekannte Fallen

- Falsch: Setup-Befehle direkt nacheinander an die Kamera senden. Richtig: `COMMAND_PACING` (80 ms) dazwischen einhalten. Grund: Die X5 bestätigt sonst alle Befehle, startet das Video aber nie.
- Falsch: aus bestandenen Tests schließen, dass es mit der echten X5 funktioniert. Richtig: „nur gegen die simulierte Kamera getestet“ angeben. Grund: Die Tests prüfen nur, ob der Client zur Protokollbeschreibung in der README passt.
- Falsch: das Beispiel `live_view` ungefragt mit `--wifi` starten. Richtig: vorher fragen. Grund: Der Rechner wechselt ins WLAN der Kamera, verliert das Internet und wechselt nicht von selbst zurück.

## Wenn etwas fehlschlägt

1. Anhalten, nichts Neues bauen.
2. Den kleinsten Fall suchen, der noch fehlschlägt.
3. Eine Ursache vermuten, genau eine Sache ändern, erneut prüfen. Hilft es nicht, die Änderung zurücknehmen.
4. Nach drei erfolglosen Versuchen fragen: Was war erwartet, was kam heraus, was ist schon ausgeschlossen, eine konkrete Frage.

Nie Tests löschen, Toleranzen erhöhen oder Erwartungswerte anpassen, nur damit eine Prüfung besteht.

## Fertig, wenn

1. `cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && cargo test --locked` ohne Fehler durchläuft.
2. Nur Dateien geändert sind, die zur Aufgabe gehören.
3. Nicht ausgeführte Prüfungen in der Antwort genannt sind.
