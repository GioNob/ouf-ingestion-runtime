# Ritorno al predecessore di Ingestion (D-080)

Il predecessore per il task 61g è `c91d215202dcfb15ba6688bad912f1e37fb91d0a` (PR #56, schema V23). Per qualificare la coppia esatta occorre passare questo SHA nel parametro manuale `predecessor`. Il default del workflow è ancora `aafeb5683b5b00b7730e6491ff9956a9fb914231`. [Workflow del modulo](../.github/workflows/module-ci.yml)

La seconda pubblicazione perde una ricevuta lake NORMALIZED. Il candidato ripete lo stesso corpo e lascia un handoff da ritentare. Il predecessore deve consegnarlo, elaborare una terza pubblicazione e fornire la scadenza di decisione per una quarta pubblicazione sospesa.

Il ritorno verifica dati e handoff scritti dal candidato con pubblicazioni leggibili da entrambe le revisioni. Il predecessore del 61g include la verifica in batch di PR #56.

## Regola per le migrazioni

Ogni rilascio deve permettere di riavviare il predecessore sul database già migrato e popolato dal candidato. Durante la fase *expand*, il candidato conserva colonne, vincoli, viste e significato dei valori che il predecessore legge o scrive. La fase *contract* e l'abilitazione dei nuovi stati avvengono in un rilascio successivo, quando il codice in esercizio può gestirli.

Ogni task con migrazioni dichiara il predecessore supportato, le sue dipendenze SQL, i nuovi stati persistiti e il rilascio che ne autorizza la scrittura. Il piano di rilascio deve rifiutare i salti di versione privi di prova. Una trasformazione irreversibile richiede un mandato distinto e approvazione HUMAN esplicita. Si dichiara `rollbackCompatible: true` solo dopo la prova riuscita per quella coppia di revisioni.

## Contratto di readiness

Sul PostgreSQL 17 del modulo, la readiness legge la cronologia in ordine di installazione, in una transazione di sola lettura. Ammette il marker iniziale di creazione dello schema Flyway. Ogni migrazione del rilascio deve occupare la posizione attesa, con la stessa versione, lo stesso nome di script e checksum, tipo `SQL` ed esito positivo.

| Cronologia dopo il prefisso atteso | Readiness | Dettagli dell’indicatore |
|---|---|---|
| Nessuna riga | `UP` | `schemaCompatibility=EXACT`, `futureMigrations=0` |
| Da 1 a 16 migrazioni SQL riuscite, ciascuna con versione Flyway superiore all’ultima attesa | `UP` | `schemaCompatibility=FUTURE_MIGRATIONS_PRESENT`, `futureMigrations` indica il conteggio |
| Prefisso incompleto o alterato, coda non conforme o più di 16 righe future | `DOWN` | `reason=ING_SCHEMA_COMPATIBILITY_FAILED` |

L’endpoint `/actuator/health/readiness` espone questi dettagli in `components.ingestionReadiness.details`. Il campo `schemaVersion` identifica l’ultima versione attesa dal binario. Il campo `sqlMigrations` conta tutte le righe SQL accettate, comprese quelle future.

## Prova CI

Il job gira su push e pull request. Nel lancio manuale il parametro `predecessor` accetta uno SHA Git. Il candidato è sempre il `HEAD` del checkout del job. Quando cambia la versione in esercizio, si aggiornano insieme il pin nel workflow e questa pagina.

1. La CI costruisce ogni immagine dall'archivio Git del suo commit con il Dockerfile di quella revisione. Verifica `org.opencontainers.image.revision` e registra SHA e image ID nel log.
2. Il predecessore parte su un PostgreSQL 17 dedicato e vuoto. Flyway installa le migrazioni. Il runtime elabora una pubblicazione CSV e porta run e partizione a `SUCCEEDED`, con handoff `ACKED` e watermark associato.
3. Il candidato parte sullo stesso database, applica le proprie migrazioni e legge il run precedente via API. Elabora una seconda pubblicazione. La fixture risponde HTTP 503 con `Retry-After` alla consegna. La CI attende `FAILED_RETRYABLE` persistito e controlla che il watermark punti ancora al primo handoff.
4. Dopo lo stop del candidato riparte lo stesso container predecessore, con Flyway attivo e `*:future`. La CI richiede readiness `UP` e la stessa cronologia Flyway lasciata dal candidato. Il predecessore deve ritentare la consegna con lo stesso payload, handoff ID e chiave persistita, ottenere l'ACK e avanzare il watermark al secondo handoff.
5. Le API autenticate `status` e `history` devono restituire gli ID delle pubblicazioni e dei run attesi. Una terza pubblicazione deve completarsi sul predecessore. Il totale finale è di tre run, tre partizioni e tre righe di outbox.
6. Sullo stesso database la CI prova il ritorno dopo le scritture verticali descritte sotto. Un container temporaneo applica poi la migrazione sintetica V24.1. La CI controlla la tabella di prova e la cronologia Flyway.
7. Fermato il container temporaneo, riparte lo stesso container candidato del passo 3 con le sole migrazioni del rilascio. Il job richiede HTTP 200, readiness `UP`, `FUTURE_MIGRATIONS_PRESENT`, conteggio 1 e cronologia identica a quella del passo 6.

Le scritture passano dai worker di attivazione, acquisizione e consegna dell'immagine. Le interrogazioni di controllo usano una sessione PostgreSQL in sola lettura. Il Gateway di test riprende il trasporto Bearer di `pairwise/r2b_serving.py`, la fixture CSV di `ManagedRepeatabilityRuntimeTest` e il formato di ricevuta firmata di `GatewayReadReceiptVerifierTest`. I peer di Onboarding, Semantic, object storage, Lake e UDP sono simulati sul runner. Token, chiave e grant di lettura sono locali alla prova.

## Task-61g (V24)

Il candidato aggiunge sei tabelle in V24. Lo scenario pubblica una collezione su un secondo sourceId, attende la conferma del cursore da UDP e la consegna di un avviso per la pagina successiva. Ferma il candidato, fotografa tutte le righe di `api_cursor`, `api_page`, `api_event`, `api_delivery`, `api_occurrence` e `api_schema_notice`, poi confronta la fotografia dopo il riavvio della stessa immagine V23. La prova richiede gli SHA e gli image ID del job. Il predecessore usa le tabelle comuni di run, partizioni, tentativi, lineage, checkpoint e `handoff_outbox`. Le consegne verticali risiedono in `api_delivery`.

## Posizione delta rev4

V27 conserva le chiavi e i vincoli V24–V26. Il predecessore V25 può continuare a leggere e scrivere nelle collezioni `CURSOR` che usano gli stati compatibili. Le nuove ammissioni conservano l'impronta V25 nella colonna precedente e l'impronta rev4 nella busta immutabile. La CI prova questo percorso con il ritorno dopo le scritture del candidato. Un marcatore durevole impedisce al predecessore di prendere la lease di collezioni che hanno iniziato uno snapshot, registrato decisioni rev4 o usato nuovi stati incompatibili. Il riavvio del candidato può riprendere queste collezioni dalla posizione durevole. Le acquisizioni CSV conservano il percorso precedente.
