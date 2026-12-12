# Sprint 05 · task 34 · qualifica Ingestion

Base `6f4d4a4`. Profilo spento. Prove sintetiche locali. **Linea V e ritorno D-080 non attestati.** Nessun esito di sito, CI, D-129 o D-134.

## Confine di fiducia e vettori per 32, 35, 36 e 37

La [busta](MAPPING_BUNDLE.md) contiene solo publication, mapping ed evidence. Al preflight publication è il documento nativo. Per l'attivazione si usa il JSON decodificato dal bundle runtime. H esclude soltanto evidence.attestations. Il journal vincola l'attestato locale e l'UUID pubblicato. Servono due consumer distinti e validi, la terna congelata, una pratica nuova, i pin e le decisioni native. Un comando esplicito deve corrispondere a commandHash nel grant verificato. Il primo lotto è fissato per scope. SCHEMA da solo non genera comandi.

Il [vettore di scambio](../src/test/resources/exchange34.json) è una proposta sintetica. Congelare i nomi e le impronte sulle uscite effettive prima dell'integrazione.

* Il volume protetto di autorità è di sola lettura. Il produttore pubblica un file intero con sostituzione atomica. Per ogni uso, due GET via Gateway ai path configurati con `?scopeHash=<64 hex di H(scope)>` usano rispettivamente `ouf.onboarding.ingestion-decision.read` e `ouf.authorization.ingestion-decision.read`. Richiedono HTTPS, Client Credentials distinti e mTLS. Risposta chiusa `{producer,recipient,scope,allowed,sequence,version,effectiveAt,expiresAt,grantHash}`. Producer ONBOARDING o AUTHORIZATION, recipient INGESTION_RUNTIME. H del grant intero compresi eventi e comandi per riferimento. Le due verifiche devono risultare valide insieme. I aggiorna atomicamente il controllo locale con gli storici e H. Nessuna autorizzazione offline dal journal. Un diniego esplicito resta memorizzato. La produzione dei file, le risposte autentiche e i permessi di fonte dipendono da 32/36/37.
* POST privato `/api/internal/v1/ingestion/mapping-withdrawals`, capability `ouf.ingestion.mapping-withdrawal.write`, produttore e pin Gateway dal profilo, risorsa fonte, Idempotency-Key uguale a eventId. Nessuna registrazione pubblica. Il file di controllo V61 per tenant e fonte conserva ogni corpo e nega il bundle prima del 200. Un buco sospende la fonte fino al recupero in ordine. Chiave discordante o inversione conflittuale mantengono il blocco. L'UUID version è opaco. Il grant corrente deve attestare la stessa withdrawalSequence. L'ACK con bodyHash è stabile salvo duplicate. Conservare il listener durante il drenaggio.
* RAW da 35 dopo 201 con esattamente objectRef,contentHash,durable,typeCode,state. Richiesti UUID canonico, digest sui byte, tipo del contributo, true e VERIFIED o COMPACTED. COMPACTED richiede che 35 abbia verificato il contenuto. Nessuna deduzione locale di tipo o stato. RAW e ricevuta sono legati al job prima dell'handoff e ricontrollati al replay. CSV con fileProof del grant di 32 contenente onboardingVersionId,unitProfileRef,fileHash. Il digest deve coincidere con il modello, la configurazione e i byte scaricati. L'ordinale parte da zero prima delle esclusioni. API conserva item separato e ID radice. Figli e CSV senza ID stabile usano H con prefisso. itemSha256 nativo rimane senza prefisso. Resta a 35 il controllo indipendente sulla propria copia della prova file.
* La stessa istanza logica di ouf.lot-outcome.v1 va ai due destinatari. Risposta 200 con outcomeHash,receiptRef,duplicate. Handoff 201 con durable,receiptRef,duplicate. Nessuna di queste risposte attesta visibilità. La distribuzione dei riesami a THS compete a 32. Prima dell'apertura provare anche perdita della risposta sul trasporto effettivo, deduplica degli owner e revoca concorrente fra decisione e commit.

## Frontiera e guasti

Il feed inizia da after=0. Il journal registra pagina, poi definitivi, poi cursore. Un conflitto resta pendente fino a conclusione autenticata. TERMINAL_DISCARD richiede decisionRef, occurrenceRef e digest dell'item. RETRY_AUTHORIZED, hasMore=false o 202 non chiudono il job. Il prefisso passa solo righe preparate con tutti gli ACK e i definitivi richiesti. Il checkpoint nel journal indica avanzamento locale.

Per il primo snapshot completo serve il run nativo già autorizzato con scopeId, snapshotGeneration=1 e nativeLease con worker, partitionGeneration e generation. Ingestion verifica schedule, pubblicazione, tenant, fonte, binding, epoca, entrambe le lease e assenza di checkpoint preesistenti. Dopo i due ACK di esito il worker riusa startSnapshot, stageSnapshot e advanceSnapshot. La transazione aggiorna posizione e checkpoint_history insieme. Dopo un ritorno perso, la stessa chiave run/partizione/sequenceNo deve ritrovare la stessa prova. Prima del commit SQL non è possibile chiudere il journal. La prova copre lotto, pagine, ricevute, digest dei messaggi, conclusioni e after. Le prove per contributo restano sul volume dedicato.

Il worker non assegna lease per conto del proprietario. Manca la prova dell'assegnazione e del rinnovo fra scheduler nativo e attivazione v2. Il percorso copre la prima base, senza ricostruire api_event per i successivi delta da contributi multipli. DELTA_PATCH e PROPERTY_EVENTS sono negati prima del run. Restano da qualificare delta continuo, buco e nuova base con 35/39. Tombstone isolata provata. Non abilitare V.

RetryPolicy limita i job e l'ammissione. Il file .pending non conferma un commit. Solo un token in corso per partizione. Le prove con orologio controllato includono tre ore di perdita dell'ACK, stop a 25 ore, rinnovo HUMAN simulato, revoca e due crash del checkpoint simulato. Il volume è singolo, riscritto per intero. Restano da qualificare contesa, quota aggregata, incidenti deduplicati, pressione, ripristino coordinato e riarmo operativo dell'ammissione. Una scrittura concorrente al ritiro su un altro sistema richiede ancora la verifica del fence presso il destinatario.

## Conformità e comandi

[Matrice generata da LotParity](TASK34_MATRIX.md). Prima di ogni confronto, verifica delle 51 H v2 con JSON immutati. Riferimento Python giro 25 f286425 esportato nel pacchetto. Nessuna esecuzione del prototipo. Nessun identificativo di dominio sostituito. Le triple già normalizzate dal produttore sono usate solo per i termini proiettati. A 35 resta il Turtle riletto e ordinato. La lista tecnica e il decimale canonico sono estensioni OUF. I quattro esiti usano il manifesto ridotto del contratto. MappingBoundary verifica separatamente il payload nativo.

Per i casi senza bundle eseguibile la matrice verifica il rifiuto dell'abbinamento improprio. I motivi specifici di modello sono attese del produttore. Per gli esempi negativi di esito si verifica la divergenza dall'esito positivo ricalcolato. Queste prove non equivalgono alla regressione v1 o alla parità completa di Semantic, Onboarding e MCP.

Da radice, Java 21 con Maven, SDK e dipendenze in cache. La suite completa richiede un PostgreSQL di test sacrificabile e isolato, secondo Postgres17RuntimeTest. I test verticali preesistenti azzerano dati della fixture.

```sh
mvn -o -B -ntp test
mvn -o -B -ntp "-Dtest=Lot*Test,Mapping*Test" test
python -B -m unittest discover -s tests
python -B -m unittest discover -s tests -p test_lot_exchange.py
node --check scripts/test-lot-return.mjs
```

Localmente Maven assente, Docker inattivo. Java Temurin 21.0.9, ECJ 3.38, Jackson 2.16.1 con sostituti locali per dipendenze tra cui Spring, SDK web, reader managed e repository SQL. Eseguiti LotVectors, MappingActivation, MappingExchange, LotRecovery, MappingBoundary e LotParity. Non costituisce build applicativa. Python 3.12, nuovi test 3/3. Totale 29 con quattro errori e un fallimento nei test R4A preesistenti su Windows per geteuid, permesso symlink e separatore dei percorsi.

## Carico per 33 e 37 · D-135 §4

[Campioni CSV compressi](task34-samples.csv.gz), correlazione tramite coppia enabled e id, durate in microsecondi. Con classpath di test completo eseguire `java -Xmx512m -cp "$TEST_CLASSPATH" it.comune.trieste.ouf.ingestion.LotLoad 3425 "$OUTPUT_CSV"` verso un file nuovo. JVM unica, 100 thread, 3.000 processi logici per profilo, 3.000 documenti journal prepopolati, pagina di 1.000 campi con tre selezionati. Ritardo deterministico 40–80 ms per pagina e risposta simulata. Spento esegue selezione comune, acceso aggiunge LotCells. Il confronto non avvia due servizi con flag diversi. P99 con rango 2970 su 3000, in ms.

| Tratto locale | Spento | Acceso |
|---|---:|---:|
| Coda esecutore | 19130,180 | 18101,326 |
| Lettura stato | 123,218 | 119,234 |
| Pagina e parsing | 81,186 | 81,102 |
| Selezione e proiezione | 0,010 | 0,456 |
| Risposta simulata e persistenza ricevuta locale | 678,786 | 675,734 |
| Riapertura journal | 126,361 | 127,938 |

Drenaggio 19.729 e 18.884 ms. Zero errori. Nessun HTTP reale, 429 N/D. Riapertura locale senza riavvio di processo. Decisione, ACK durevole effettivo di UDP e prima visibilità autorizzata N/D in assenza delle controparti. Nessun DB PostgreSQL nel benchmark. Il worker conserva queuedMs, sentMs e ackMs per l'ultimo invio confermato. Occorre la misura composta con 33/37 e profili installati. Nessuna soglia di rilascio.

## D-080 · ritorno predisposto e non attestato

Predecessore richiesto per digest in esercizio, indisponibile nel materiale locale. Non usare la base Git come digest. Nessuna migrazione introdotta. Dipendenze V1–V30 per ing_run, ing_schedule, ing_partition, checkpoint_history, recovery, api_cursor, api_page e famiglia api_snapshot. Stati SQL esistenti READING, VALIDATED e COMPLETE. Nuova forma di checkpoint riservata ai run v2 isolati. Abilitazione solo su nuove pratiche dopo prova con gli owner. Non dichiarare rollbackCompatible.

Suite isolata Linux con immagini già locali, PostgreSQL 17 vuoto ad uso esclusivo, client psql, Node, Java 21 e cache Maven. Impostare LOT_PREDECESSOR_IMAGE e LOT_CANDIDATE_IMAGE per digest, LOT_TEST_NAME e LOT_TEST_PORT, PGHOST locale, PGPORT, PGDATABASE, PGUSER e PGPASSWORD effimera da profilo sicuro. Comando `OUF_LOT_RETURN_FIXTURE=synthetic node scripts/test-lot-return.mjs`. Non eseguire su installazioni. Il simulatore usa lo stesso profilo sintetico per le due immagini. Il predecessore scrive v1, il candidato verifica lo storico e Flyway. Fermati i container, la suite JVM candidata prova un primo snapshot vuoto con transazione annullata, commit, ACK perso e replay discordante sullo stesso DB. Disabilita lo scope, riavvia l'immagine precedente e confronta storico, retry 503, identità, posizione e isolamento. Non prova ancora la configurazione equivalente del sito, il percorso v2 nell'immagine né i dinieghi esterni persistenti.

Ritorno operativo da qualificare con 37. Chiudere prima nuovi comandi e opt-in, mantenere revoche e ACK. Drenare oppure isolare publication, schedule, run, checkpoint e code incompatibili, verificare assenza di lease e worker tardivi. Conservare DB e volume insieme. Mantenere la riserva fuori dal predecessore. Riavviare l'immagine esatta senza SQL inverso, verificare dinieghi, letture, scritture, retry e assenza di doppio effetto. In caso di discordanza tenere chiuso lo scope.

## D-082 · riferimenti per il coordinatore

| Matrice Ingestion | Prova locale | Da completare |
|---|---|---|
| PET-ingestion-016, riga 57 | LotRecovery.java 193–215, LotRuntime.java 237–261 e 429 ss. | Stato SQL prima e dopo riavvio reale |
| PET-ingestion-053, riga 99 | LotRuntime.java 269–274, LotLoad.java 53–65 e campioni | Timeline ACK effettivo e frontiera UDP |
| PET-ingestion-071, riga 117 | LotRecovery.java 208–215, VerticalCursorRepository.java 1064 ss. | LotCheckpointPostgresTest.java 80–91 predisposto. Interruzione del processo e verifica owner ancora necessarie |
