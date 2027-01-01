# Ritorno al predecessore di Ingestion (D-080)

La reinstallazione da zero parte da `7afff4b9c59d6af18bc2d49a042646b206972af5` (schema V41). Il candidato aggiunge V42, che cambia l’indice delle pagine di copia verticale. Al ritorno la V41 trova una sola migrazione futura. Il ponte storico V25 ne troverebbe 17, oltre il suo limite di 16. [Workflow del modulo](../.github/workflows/module-ci.yml)

## Regola per le migrazioni

Ogni rilascio deve permettere di riavviare il predecessore sul database già migrato e popolato dal candidato. Durante la fase *expand*, il candidato conserva colonne, vincoli, viste e significato dei valori che il predecessore legge o scrive. La fase *contract* e l'abilitazione dei nuovi stati avvengono in un rilascio successivo, quando il codice in esercizio può gestirli.

Ogni task con migrazioni dichiara il predecessore supportato, le sue dipendenze SQL, i nuovi stati persistiti e il rilascio che ne autorizza la scrittura. Il piano di rilascio deve rifiutare i salti di versione privi di prova. Una trasformazione irreversibile richiede un mandato distinto e approvazione HUMAN esplicita. Si dichiara `rollbackCompatible: true` solo dopo la prova riuscita per quella coppia di revisioni.

## Contratto di readiness

Sul PostgreSQL 17 del modulo, la readiness legge la cronologia in ordine di installazione, in una transazione di sola lettura. Ammette il marker iniziale di creazione dello schema Flyway. Ogni migrazione del rilascio deve occupare la posizione attesa, con la stessa versione, lo stesso nome di script e checksum, tipo `SQL` ed esito positivo.

| Cronologia dopo il prefisso atteso | Readiness | Dettagli dell’indicatore |
|---|---|---|
| Nessuna riga | `UP` | `schemaCompatibility=EXACT`, `futureMigrations=0` |
| Da 1 a 64 migrazioni SQL riuscite, ciascuna con versione Flyway superiore all’ultima attesa | `UP` | `schemaCompatibility=FUTURE_MIGRATIONS_PRESENT`, `futureMigrations` indica il conteggio |
| Prefisso incompleto o alterato, coda non conforme o più di 64 righe future | `DOWN` | `reason=ING_SCHEMA_COMPATIBILITY_FAILED` |

L’endpoint `/actuator/health/readiness` espone questi dettagli in `components.ingestionReadiness.details`. Il campo `schemaVersion` identifica l’ultima versione attesa dal binario. Il campo `sqlMigrations` conta tutte le righe SQL accettate, comprese quelle future.

## Prova CI

Il job gira su push e pull request. Nel lancio manuale il parametro `predecessor` accetta uno SHA Git. Il candidato è sempre il `HEAD` del checkout del job. Quando cambia la versione in esercizio, si aggiornano insieme il pin nel workflow e questa pagina.

1. Nei lanci manuali e nei push su `main`, la CI cerca lo ZIP originale nella prerelease `predecessor/ingestion-<commit7>`. Solo in assenza dell'asset cerca l'artefatto del push riuscito su main. Controlla SHA-256, manifest, image ID e revisione. Per il solo ponte storico V25, prodotto su PR e privo di immagine governata su main, in assenza di entrambi ricostruisce da Git come prova di compatibilità, senza attestare il ritorno esatto D-080. Nelle pull request e negli altri push la CI costruisce il predecessore da Git e verifica la compatibilità del codice. In tutti i casi costruisce il candidato da Git e registra SHA e image ID di entrambi.
2. Il predecessore parte su un PostgreSQL 17 dedicato e vuoto. Flyway installa le migrazioni. Il runtime elabora una pubblicazione CSV e porta run e partizione a `SUCCEEDED`, con handoff `ACKED` e watermark associato.
3. Il candidato applica V42, verifica il prefisso della cronologia e legge il run iniziale via API. La CI verifica la separazione delle consegne ROW, il retry con payload e chiave invariati anche dopo la perdita della ricevuta UDP e la continuità del CSV sul predecessore con emissione ROW disabilitata.
4. Esaurita la finestra di una consegna legacy, già la V41 espone in `status` un tentativo automatico a 15 minuti dalla pausa, senza scadenza per una decisione umana. Il candidato conserva lo stesso `retryAt` in `status` e `history` e riprende la consegna con una sola accettazione. Su una pubblicazione distinta il candidato riconcilia la ricevuta Lake NORMALIZED persa. La fixture lascia poi un handoff legacy in `FAILED_RETRYABLE` rispondendo HTTP 503 con `Retry-After`. Dopo il ritorno, il predecessore ritenta con lo stesso payload, handoff ID e chiave persistita, ottiene l'ACK e avanza il watermark.
5. La CI verifica che V41 possa riprendere una lettura ROW lasciata in retry e acquisirne una nuova. Con emissione disabilitata entrambe le consegne restano `READY` nella corsia ROW. La V41 completa anche il CSV di controllo prima della prova verticale.
6. La CI verifica il ritorno dopo le scritture verticali e la nuova salita. A ogni ritorno con Flyway attivo e `*:future` richiede HTTP 200, readiness `UP`, `FUTURE_MIGRATIONS_PRESENT` e il numero di migrazioni aggiunte calcolato dalla cronologia (oggi una). Controlla anche che il ritorno lasci invariata la cronologia.
7. Un container temporaneo applica la migrazione sintetica successiva (oggi V43). Fermato il container temporaneo, riparte lo stesso candidato. Il job richiede HTTP 200, readiness `UP`, `FUTURE_MIGRATIONS_PRESENT`, conteggio 1 e cronologia invariata.

I worker dell'immagine gestiscono attivazione, acquisizione e consegna. La fixture imposta i tempi di ripetizione, le date degli slot e il limite globale nel database di prova e usa una transazione con rollback per verificare i trigger di completamento. Le altre interrogazioni di controllo usano una sessione PostgreSQL in sola lettura. Il Gateway di test riprende il trasporto Bearer di `pairwise/r2b_serving.py`, la fixture CSV di `ManagedRepeatabilityRuntimeTest` e il formato di ricevuta firmata di `GatewayReadReceiptVerifierTest`. I peer di Onboarding, Semantic, object storage, Lake e UDP sono simulati sul runner. Token, chiave e grant di lettura sono locali alla prova.

## Scritture verticali durante il ritorno

La prova fotografa tutte le righe di `api_cursor`, `api_page`, `api_event`, `api_delivery`, `api_occurrence` e `api_schema_notice`, introdotte in V26, e di `api_time_zero`, introdotta in V28. La V41 riscopre una pubblicazione senza conferma THS che resta disabilitata. La CI confronta le fotografie e i contatori di chiamate verticali.

Il candidato esercita la geometria di pagina V27, la conferma iniziale V28, gli esiti delta rev4 V29 e il ciclo dell'avviso V30 attraverso APISIX. La prova abilita i worker verticali e la gestione dei cambi di schema solo nei container `vertical` e `next`. Il container `old` mantiene attiva la scoperta delle pubblicazioni.

Per le pagine miste di `status` e `history` la fixture firma le richieste con un lettore dedicato, autorizzato alla lettura operativa del modulo Ingestion nel tenant di prova. La V41 verifica la copertura della raccolta anche senza `sourceRef`. I permessi sulle singole fonti restano al lettore delle richieste filtrate. Entrambi devono ottenere `AUTHORIZED` e `partial=false`.

La V41 e il candidato contano entrambi le sorgenti in `VERTICAL_DRAINING` nel limite globale. I trigger impediscono il completamento del run e della partizione finché una consegna verticale è priva di ricevuta. La fixture fa rispondere UDP con HTTP 503 e `Retry-After` e satura il limite globale. A limite saturo la prova non attende più l’ammissione di un nuovo CSV, possibile con il ponte V25. Le letture `status` e `history` senza filtro per sorgente devono mostrare sia Cantieri in `DRAINING` sia il CSV già completato in `SUCCEEDED` con ricevuta. Durante il ritorno il run verticale e il retry persistito restano invariati. Al riavvio il candidato riconsegna lo stesso handoff con gli stessi byte, completa il run e conferma la pagina dopo l'esito UDP. Riprende anche l'apertura sospesa dell'avviso Edicole con il payload salvato.

Con i worker verticali disabilitati e il limite saturo, la V41 riscopre lo slot confermato già scaduto e lo lascia in `VERTICAL_ACTIVE` con la stessa data. Dopo la riconciliazione la prova conta un solo run per la data salvata e una sola accettazione UDP della consegna sospesa di Cantieri. Confronta identità e byte di tutti i tentativi con il primo.
