# Ritorno al predecessore di Ingestion (D-080)

Il predecessore del treno V è il merge del ponte Ingestion (#69) su `main`, `0fa4354dbc77d8198c79311bfe195eb0ab2fe06a`, con schema V25. Il candidato aggiunge V26–V30 per i task 61g, 73d, 75a e 76a. Prima di applicare V30, il ponte deve essere distribuito e in esercizio come predecessore effettivo. [Workflow del modulo](../.github/workflows/module-ci.yml)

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

1. La CI cerca lo ZIP originale nella prerelease `predecessor/ingestion-<commit7>`. Solo in assenza dell'asset cerca l'artefatto del push riuscito su main. Controlla SHA-256, manifest, image ID e revisione. Per il solo ponte storico V25, prodotto su PR e privo di immagine governata su main, in assenza di entrambi ricostruisce da Git come prova di compatibilità, senza attestare il ritorno esatto D-080. Costruisce il candidato da Git e registra SHA e image ID di entrambi.
2. Il predecessore parte su un PostgreSQL 17 dedicato e vuoto. Flyway installa le migrazioni. Il runtime elabora una pubblicazione CSV e porta run e partizione a `SUCCEEDED`, con handoff `ACKED` e watermark associato.
3. Il candidato applica V26–V30 e legge il run iniziale via API. La CI verifica la separazione delle consegne ROW, il retry con payload e chiave invariati e la continuità del CSV sul predecessore con l'emissione ROW disabilitata.
4. Il predecessore espone una scadenza stabile in `status` e `history` dopo l'esaurimento di una consegna legacy. Su una pubblicazione distinta il candidato riconcilia la ricevuta Lake NORMALIZED persa. La fixture lascia poi un handoff legacy in `FAILED_RETRYABLE` rispondendo HTTP 503 con `Retry-After`. Dopo il ritorno, il predecessore ritenta con lo stesso payload, handoff ID e chiave persistita, ottiene l'ACK e avanza il watermark.
5. La CI verifica che V25 possa riprendere una lettura ROW lasciata in retry e acquisirne una nuova. Con emissione disabilitata entrambe le consegne restano `READY` nella corsia ROW.
6. La CI verifica il ritorno dopo le scritture verticali e la ripresa del candidato. Durante il ritorno chiede al predecessore V25 con Flyway attivo e `*:future` readiness `UP`, cinque migrazioni future e cronologia invariata.
7. Un container temporaneo applica la migrazione sintetica V31. Fermato il container temporaneo, riparte lo stesso candidato. Il job richiede HTTP 200, readiness `UP`, `FUTURE_MIGRATIONS_PRESENT`, conteggio 1 e cronologia invariata.

I worker dell'immagine gestiscono attivazione, acquisizione e consegna. La fixture imposta il limite globale nel database di prova e usa una transazione con rollback per verificare i trigger di completamento. Le altre interrogazioni di controllo usano una sessione PostgreSQL in sola lettura. Il Gateway di test riprende il trasporto Bearer di `pairwise/r2b_serving.py`, la fixture CSV di `ManagedRepeatabilityRuntimeTest` e il formato di ricevuta firmata di `GatewayReadReceiptVerifierTest`. I peer di Onboarding, Semantic, object storage, Lake e UDP sono simulati sul runner. Token, chiave e grant di lettura sono locali alla prova.

## Scritture verticali (V26–V30)

La prova del 61g fotografa tutte le righe di `api_cursor`, `api_page`, `api_event`, `api_delivery`, `api_occurrence` e `api_schema_notice`, introdotte in V26, e di `api_time_zero`, introdotta in V28. V25 riscopre una pubblicazione senza conferma THS che resta disabilitata e completa una pubblicazione CSV indipendente. La CI confronta le fotografie e i contatori di chiamate verticali.

Il candidato esercita la geometria di pagina V27, la conferma iniziale V28, gli esiti delta rev4 V29 e il ciclo dell'avviso V30 attraverso APISIX. Il flag di schema change è abilitato nella fixture.

La migrazione V30 memorizza i run verticali in drenaggio come `VERTICAL_DRAINING`. Il ponte V25 li esclude dal conteggio globale e li proietta come `DRAINING` nelle letture operative. V30 continua a contarli e a esporli come `DRAINING`. I trigger impediscono il completamento del run e della partizione finché una consegna verticale è priva di ricevuta. La fixture fa rispondere UDP con HTTP 503 e `Retry-After` e satura il limite globale calcolato da V30. Con la ricevuta ancora pendente, il ponte completa il CSV indipendente. Le letture `status` e `history`, senza filtro per sorgente, devono mostrare in ciascuna pagina autorizzata sia il run verticale in `DRAINING` sia il CSV in `SUCCEEDED`. Durante il ritorno il run verticale e il retry persistito restano invariati. Al riavvio il candidato riconsegna lo stesso handoff con gli stessi byte, completa il run e conferma la pagina dopo l'esito UDP. Riprende anche l'apertura sospesa dell'avviso Edicole con il payload salvato.

V30 rappresenta gli slot verticali attivi con lo stato `VERTICAL_ACTIVE`. La riscoperta V25 conserva questa rappresentazione e la data di pianificazione. La prova lascia maturare uno slot già confermato durante il ritorno, verifica che V25 completi il CSV senza prendere quello slot e controlla che il candidato crei un solo run per la data salvata.
