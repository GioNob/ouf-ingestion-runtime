# Task 231 · Ingestion e D-174

## Verifica dei rilievi

Il contratto locale `contracts/ouf.codelist.v1/CONTRATTO.md:122-134` contiene già la decisione D-174. Le copie contrattuali restano invariate. V35 esiste solo nel ramo di sviluppo rispetto ai riferimenti locali main e origin/main. Applicare questa versione su una base che non abbia già installato la V35 sperimentale.

Confermati nel codice di partenza il conteggio oltre soglia (`CodelistRecoveryRepository.java:69-83`), la ripetizione del lavoro dopo una verifica infruttuosa e il rinnovo tramite CHANGE anche quando era fallito Semantic (`CodelistRecoveryWorker.java:73-78`, `CodelistPrepublicationReader.java:50-56`, `CodelistGateway.java:37-40`).

Una precisazione sul run. Nel ramo verticale `VerticalPollWorker.java:42-45` già tratta come transitorio l'errore dentro la lettura. Rimane invariato. La compilazione precedente in `RunExecutionWorker.java:33` e la verifica di `PublicationGatewayClient.java:208-213` passano anche dal classificatore condiviso. Qui `LotRuntime.Transient` ricadeva in CONFIGURATION. Ora `RunCoordinator.java:41` mantiene TRANSIENT_SOURCE e Retry-After, quindi `RunExecutionWorker.java:79-88` può differire il lavoro.

## Soluzione e limiti

La [tabella delle transizioni](codelist-v1.md#d-174-per-recovery-e-first_lot) vale per le due code. `CodelistRecovery.java:12-80` governa limiti, attese e decisione sulla prova. `CodelistRecoveryRepository.java:75-117,130-190` usa acquisizioni brevi con SKIP LOCKED, controllo della fence e storico atomico. `V35__codelist_execution.sql:9-35,42-46` conserva la causa distinta dal riferimento iniziale, i conteggi e l'incidente aperto. Una sonda persa consuma l'ora. Il contatore delle sonde misura prenotazioni, incluse quelle interrotte.

I worker deviano sulle sonde prima della sequenza normale (`CodelistRecoveryWorker.java:59`, `CodelistPrepublicationReader.java:49`). `CodelistGateway.java:39` richiede al proprietario una prova mirata senza effetti. `CodelistSemanticClient.java:47-76` distingue manifesto, pagina e cache. `CodelistIndexCache.java:62` verifica gli artefatti locali. La prova della scrittura in cache usa INSERT a zero righe e non dimostra la capacità residua del disco.

La frequenza è per operazione logica persistita. La vista aggrega l'impatto, senza concedere ad altre richieste l'autorità della prima. L'integrazione con i produttori degli incidenti e la qualificazione sotto carico restano aperte. Gli interruttori restano spenti. Prima di attivarli occorre provare il raccordo PROBE con UDP e fonte, anche per revoca e riconciliazione. Occorre inoltre misurare il costo delle scritture di avanzamento per indici grandi rispetto al lease di 90 secondi.

## Cicli da affidare a un task separato

Riferimenti relativi a `src/main/java/it/comune/trieste/ouf/ingestion/`. Le proposte mantengono autorità, vincoli di versione e controlli di ammissione.

| Ciclo | Punto e condizione osservata | Correzione consigliata |
|---|---|---|
| Verifica periodica | `PeriodicScheduleRepository.java:147-156` imposta il blocco se il tentativo raggiunge il limite o la prossima attesa raggiunge la scadenza | Sondare il verificatore guasto e ottenere una nuova prova valida prima della ripresa |
| Slot | `PeriodicSlotRepository.java:43-51,124-135` blocca al limite di tentativi, 24 ore o fine della validità verificata | Verificare la stessa operazione e riacquisire lo slot con attestazione corrente, senza prolungare il consenso |
| Preflight | `RunStateRepository.java:207-220,229-237` ferma il run gestito o sospende lo schedule se il nuovo tentativo supera la finestra | Distinguere il servizio guasto e riaprire una sessione finita con nuova verifica ACTIVE |
| Partizioni e ripresa run | `RunExecutionRepository.java:165-176` e `RunRecoveryBudget.java:45-54` sospendono per tentativi o tempo. `RunLifecycleService.java:27-50` richiede HUMAN per il rinnovo esplicito | Aggiungere una ripresa tecnica dopo sonda positiva, mantenendo distinte le decisioni umane sui dati |
| Consegne UDP | `VerticalDeliveryDispatcher.java:72-77,111-119` imposta stop_code. `DurablePipelineRepository.java:107-124` passa a FAILED_TERMINAL per esaurimento | Sondare la rotta di consegna senza scrivere. Riconciliare la ricevuta e conservare idempotenza e ordine |
| Giornale lotti | `LotRetry.java:35-49,70-85` continua il lavoro completo dei vocabolari ogni 900 s salvo Retry-After. `LotRuntime.java:133-153` espone il rinnovo HUMAN | Separare tentativi e sonde per operazione, mantenere storico e riprendere automaticamente |
| Cursori | `VerticalCursorRepository.java:194-228,233-239,258-269` continua a 900 s per i vocabolari, azzera al progresso, blocca gli altri a RETRY_EXHAUSTED | Sondare la lettura specifica e conservare sessioni e checkpoint prima del riavvio |
| Promozioni CSV e periodiche | `MappingWorker.java:481-488,563-571` e `PeriodicAssent.java:96-101` verificano la testa UDP. La base invariata nella conferma periodica genera un transitorio, una testa incompatibile impedisce il checkpoint | Sondare la testa attesa, riconciliare l'esito prima di avanzare e mantenere il rifiuto di una versione diversa |

Il ciclo dei lotti indipendenti in `MappingWorker.java:123-169` ruota le partizioni e rimane invariato. La promozione effettiva appartiene a UDP. Ingestion osserva la testa e governa il proprio checkpoint.

## Prove

Sul codice originale sono fallite le quattro prove iniziali di `CodelistRecoveryPolicyTest`. Una successiva prova rossa ha evidenziato la mancata chiusura del mandato revocato durante la sonda. I test sono stati adattati alle nuove interfacce tipizzate e ampliati con il vettore 17, scadenze simulate, identificazione di pagina e cursore, sessione successiva finita e riconciliazione.

L'esecuzione mirata con JDK 21 e Maven offline nella worktree ha superato 24 prove su 24 eseguite. Altre quattro sono state saltate. I casi sui limiti e sulle sonde sono in `CodelistRecoveryPolicyTest.java:18-218`. La riconciliazione dopo arresto è anche in `CodelistRecoveryRuntimeTest.java:14-42`.

```powershell
mvn -o "-Dmaven.repo.local=$PWD/target/m2-locale" '-Dmaven.repo.local.tail=C:/dev/ouf/_strumenti/m2' '-Dtest=CodelistRecoveryPolicyTest,CodelistRecoveryRuntimeTest,CodelistExecutionTest,CodelistResolverTest,CodelistPostgresTest' test
```

Le quattro prove PostgreSQL di `CodelistPostgresTest` richiedono la fixture sintetica isolata e non sono state eseguite. Coprono caduta al tentativo 128 e durante la sonda, fence scaduta, Retry-After, storico, progresso su 128 pagine, altro lotto indipendente, ripresa dal cursore e conservazione dell'effetto preparato dopo 25 ore simulate. Nessuna prova di durata reale o end-to-end con i proprietari esterni.
