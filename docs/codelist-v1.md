# Vocabolari controllati in Ingestion

Il profilo sperimentale usa la copia di ouf.codelist.v1 dal commit 344b292 di Onboarding. Maven include già contracts nel classpath. FrozenContractValidator carica gli schemi da quella copia. Per un handoff esteso CodelistValue valida la parte RC3 e le prove chiuse separatamente. Non occorre riscrivere RC3. Un contributo senza prove conserva la forma precedente perché lo schema richiede almeno una proprietà in codeResolutions quando presente.

## Installazione

Applicare V35 con gli interruttori spenti. Il controllo preventivo richiede ouf.ingestion.codelist-v1-enabled, l'estensione negoziata in preflight, evidenza, grant e pubblicazione nativa e il controllo positivo del lettore UDP. Per LOCAL_KEY occorre anche la relativa abilitazione. Disabilitare la preparazione non revoca i lettori delle pubblicazioni già installate. Nessuna conversione retroattiva di VALUE_MAP_V1, mappe incorporate, LABEL o nativeList. Le vecchie anomalie prive di prova richiedono una rilettura autorizzata per poter essere recuperate.

Il produttore autenticato deve predisporre in codelist_artifact gli artefatti completi della fonte e del tenant. Ogni riga contiene il digest H, i byte JSON UTF-8 e la disponibilità. Gli artefatti sono ricevuta Semantic, indice e, per LOCAL_MAP, mappa locale. La cache è limitata a 64 compilazioni e 64 ricevute per processo. Presuppone contenuti immutabili. Una revoca deve passare dall'autorità della pubblicazione, anche con cache calda.

Il lettore opzionale usa `ouf.ingestion.codelist-semantic-enabled=false`. Per abilitarlo configurare `ouf.ingestion.codelist-semantic-index-url` con la rotta HTTPS completa del Gateway e `ouf.ingestion.codelist-semantic-token-file` con un token dedicato alla lettura. Il tenant deve coincidere con `ouf.ingestion.activation.tenant-id`. Configurare il certificato client tramite il contesto TLS della JVM. Verificare peer, grant e rotazione prima di abilitare. Ricevuta e mappa locale restano di competenza del produttore autenticato.

Il client legge il manifesto con ordinal -1 e conserva in V35 le pagine verificate per tenant, fonte e digest. Ricostruisce l’indice e verifica la proiezione snapshot definita da Semantic. I limiti iniziali sono 10 secondi e 4 MiB per risposta, 4096 pagine e 64 MiB di concetti canonici per indice. Non effettua chiamate in transazioni attive. Il chiamante governa le riprese. Restano da qualificare durata complessiva rispetto al lease, conservazione delle pagine e concorrenza.

La proiezione verticale proposta usa propertyMappings con transform VALUE_MAP_V2, sourceField, targetPropertyIri, valueMapRef, descriptor, dependsOn e codelist pubblicata. Confermare questo raccordo con Onboarding. L'adattatore continua a ricevere eventi di sostituzione completa. Una dipendenza omessa sospende il cursore. Un valore esplicitamente nullo segue la regola dei mancanti. Una cancellazione resta una tombstone. UDP governa il superamento del sospeso e la generazione visibile. Nessuna nuova abilitazione di DELTA_PATCH o PROPERTY_EVENTS.

## Acquisizione e recupero

Abilitare ouf.ingestion.codelist-first-lot-enabled solo dopo aver collegato Source. Il servizio autorizzato chiama accept con mandato FIRST_API_LOT, operationId, tenant, sourceId, generation, lotRef, evidenceRef, expiresAt, collection, epoch, schemaVersion e fieldsSha256. Source deve verificare il mandato e la generazione a ogni lettura, limitare dimensioni e durata e fornire pagine ripetibili. La pagina e il checkpoint con impronta concatenata sono atomici. Non vengono creati handoff o cursori di esercizio. Il trasferimento protetto a Semantic e la gestione della conservazione alla scadenza restano da integrare.

Abilitare ouf.ingestion.codelist-recovery-enabled dopo avere qualificato Owner. L'ingresso accept riceve RECHECK_REQUESTED da UDP. Owner deve verificare identità, provenienza, autorità, revisione, versione dell'occorrenza, pubblicazione e generazione anche al momento dell'effetto. Deve restituire contesto e data dell'osservazione originale. Una risposta vuota di reconcile attesta l'assenza dell'effetto. Una risposta incerta deve sollevare un errore. La richiesta, la risposta preparata e il fence restano in PostgreSQL. Il destinatario deve impedire effetti tardivi e deduplicare con idempotencyKey. Le interfacce Source e Owner non hanno implementazioni di rete in questo modulo. Senza adattatori non c'è acquisizione o recupero operativo.

Nessun canale chatbot aggiunto. Limitare accesso a tabelle, backup, giornale, dati CURATED e handoff ai soggetti esplicitamente autorizzati sulla provenienza. Anche una proprietà OPEN può avere prove riservate. Non inoltrare esiti di lotto, log o prove a MCP. La sola proiezione ammessa è ouf.codelist.summary.v1.

## Ripresa e qualificazione

Il giornale v2 dei lotti resta a volume singolo. Per riconciliare una consegna incerta il lettore interroga UDP per handoffId. Qualificare anche la lettura per UUID CSV con le credenziali dedicate. Solo un'assenza esplicita autorizza un nuovo invio. La coda PostgreSQL separa mandato e recupero e conserva tentativi cumulativi e sessioni. Dopo 128 tentativi o 24 ore continua a 900 secondi salvo Retry-After. verifiedChange deve attestare una variazione reale con identificatore stabile. Il rinnovo HUMAN già presente nei lotti non è esposto per le due nuove code. La vista codelist_pressure è una sorgente di conteggi. Restano da collegare gli incidenti al produttore operativo, qualificare le soglie per dipendenza, il recupero progressivo e la conservazione dei dati. Non sono stati inviati avvisi reali.

Per riprodurre i fallimenti del secondo giro usare il checkout Source Onboarding della revisione CI 0bf7a926e7a348a02f348e2444a020f135769a80. In un container montarlo in sola lettura e passare la variabile con il percorso interno. Il test pairwise controlla un file esterno anche quando lo SDK è già installato.

```powershell
$env:AUTHORIZATION_PAIRWISE_ROOT=(Resolve-Path ../ouf-source-onboarding).Path
mvn -o '-Dtest=AuthorizationIngestionPairwiseTest,CsvOwnerIngressTest,CodelistExecutionTest,CodelistResolverTest' test 2>&1 | Select-Object -Last 30
```

Con JDK 21 e dipendenze disponibili localmente eseguire in PowerShell

```powershell
mvn -o '-Dtest=MappingBundleTest,ConfiguredValueMappingTest,LotRetryTest,CodelistResolverTest,CodelistLotTest,CodelistExecutionTest,CodelistRecoveryRuntimeTest' test 2>&1 | Select-Object -Last 30
```

Per le prove persistenti usare esclusivamente un PostgreSQL sintetico isolato con OUF_ING_DB_URL, OUF_ING_DB_USER e OUF_ING_DB_PASSWORD configurati e nessun worker concorrente esterno.

```powershell
$env:OUF_LOT_RETURN_FIXTURE='synthetic'
mvn -o '-Dtest=CanonicalRecordPipelineRuntimeTest,VerticalCursorRuntimeTest,LotCheckpointPostgresTest,CodelistPostgresTest' test 2>&1 | Select-Object -Last 30
```

I test accelerati simulano il trascorrere delle ore. Prima del rilascio servono prove di durata reale, riavvio di processo, interferenza fra repliche, carico di 5.000 occorrenze, autorizzazioni e revoche in volo, compatibilità dei produttori, rollback e verifica end-to-end con UDP. Il test delle mutazioni verifica il rifiuto, senza asserire la tassonomia completa degli errori degli altri moduli.
