# Vocabolari controllati in Ingestion

Il profilo sperimentale usa la copia di ouf.codelist.v1 dal commit 344b292 di Onboarding. Maven include già contracts nel classpath. FrozenContractValidator carica gli schemi da quella copia. Per un handoff esteso CodelistValue valida la parte RC3 e le prove chiuse separatamente. Non occorre riscrivere RC3. Un contributo senza prove conserva la forma precedente perché lo schema richiede almeno una proprietà in codeResolutions quando presente.

## Installazione

Applicare V35 con gli interruttori spenti. Il controllo preventivo richiede ouf.ingestion.codelist-v1-enabled, l'estensione negoziata in preflight, evidenza, grant e pubblicazione nativa e il controllo positivo del lettore UDP. Per LOCAL_KEY occorre anche la relativa abilitazione. Disabilitare la preparazione non revoca i lettori delle pubblicazioni già installate. Nessuna conversione retroattiva di VALUE_MAP_V1, mappe incorporate, LABEL o nativeList. Le vecchie anomalie prive di prova richiedono una rilettura autorizzata per poter essere recuperate.

Il ritorno supportato è al codice di `main` con i vocabolari disabilitati. Prima del ritorno mantenere spente le quattro opzioni dei vocabolari e usare pubblicazioni compatibili con `main`. Conservare lo schema e lo storico Flyway. V35 aggiunge tabelle dedicate e la colonna `api_cursor.codelist_v1` con valore predefinito falso. Le operazioni di `main` continuano a usare le colonne precedenti.

Il produttore autenticato deve predisporre in codelist_artifact gli artefatti completi della fonte e del tenant. Ogni riga contiene il digest H, i byte JSON UTF-8 e la disponibilità. Gli artefatti sono ricevuta Semantic, indice e, per LOCAL_MAP, mappa locale. La cache è limitata a 64 compilazioni e 64 ricevute per processo. Presuppone contenuti immutabili. Una revoca deve passare dall'autorità della pubblicazione, anche con cache calda.

Il lettore opzionale usa `ouf.ingestion.codelist-semantic-enabled=false`. Per abilitarlo configurare `ouf.ingestion.codelist-semantic-index-url` con la rotta HTTPS completa del Gateway e `ouf.ingestion.codelist-semantic-token-file` con un token dedicato alla lettura. Il tenant deve coincidere con `ouf.ingestion.activation.tenant-id`. Configurare il certificato client tramite il contesto TLS della JVM. Verificare peer, grant e rotazione prima di abilitare. Ricevuta e mappa locale restano di competenza del produttore autenticato.

Il client legge il manifesto con ordinal -1 e conserva in V35 le pagine verificate per tenant, fonte e digest. Ricostruisce l’indice e verifica la proiezione snapshot definita da Semantic. I limiti iniziali sono 10 secondi e 4 MiB per risposta, 4096 pagine e 64 MiB di concetti canonici per indice. Non effettua chiamate in transazioni attive. Il chiamante governa le riprese.

Durante RECOVERY PostgreSQL conserva il manifesto, il prossimo ordinale e il numero di byte verificati. Il worker rinnova la prenotazione di 90 secondi prima di ogni operazione e a ogni avanzamento. Dopo un'interruzione verifica di nuovo l'autorità e i riferimenti della pubblicazione, prosegue dal primo ordinale mancante e legge in gruppi di 32 le pagine già verificate per ricostruire l'indice. Controlla quantità, impronte delle pagine, indice e snapshot prima di usare i concetti.

La proiezione verticale usa propertyMappings con transform VALUE_MAP_V2, sourceField, targetPropertyIri, valueMapRef, descriptor, dependsOn e codelist pubblicata. L'adattatore continua a ricevere eventi di sostituzione completa. Una dipendenza omessa sospende il cursore. Un valore esplicitamente nullo segue la regola dei mancanti. Una cancellazione resta una tombstone. UDP governa il superamento del sospeso e la generazione visibile. Nessuna nuova abilitazione di DELTA_PATCH o PROPERTY_EVENTS.

## Acquisizione e recupero

Con IAM attivo, abilitare separatamente `ouf.ingestion.codelist-first-lot-enabled` e `ouf.ingestion.codelist-recovery-enabled`, entrambi spenti per impostazione predefinita. Gli ingressi POST JSON sotto `/api/internal/v1/ingestion/codelist/` richiedono il certificato Gateway fissato da `ouf.ingestion.mapping-bundle.gateway-certificate-sha256`, tenant di attivazione, identità SERVICE dedicata e decisione IAM sulla fonte e generazione.

| Rotta | Produttore | Scope esclusivo | Corpo |
|---|---|---|---|
| first-lot | Onboarding | ouf.ingestion.codelist.first-lot | Mandato FIRST_API_LOT con operationId UUID, tenant, sourceId, generation, lotRef, evidenceRef, expiresAt, collection, epoch, schemaVersion e fieldsSha256 |
| recheck | UDP | ouf.ingestion.codelist.recheck | RECHECK_REQUESTED v1 |

Configurare per ogni prefisso `ouf.ingestion.codelist-first-lot` e `ouf.ingestion.codelist-recovery` i suffissi `-client` (produttore), `-url` (rotta HTTPS completa del Gateway) e `-token-file` (credenziale dedicata in uscita). Il certificato client usa il contesto TLS della JVM. 429 indica pressione, 202 acquisizione durevole. UDP ripete la stessa richiesta con lo stesso operationId fino al 200 con RECHECK_COMPLETED o al 422 per chiusura definitiva senza ricevuta.

Il raccordo Gateway proposto richiede POST con action, request integrale e fence. La risposta 200 deve attestare authorized=true per la chiamata, requestHash=H(request), generation e fence identici. Il proprietario verifica mandato, provenienza e generazione sulla propria autorità. Fence zero vale solo per MANDATE.

- MANDATE restituisce status CURRENT o REVOKED. SNAPSHOT verifica nuovamente il mandato, riceve e ripete cursor (inizialmente null), restituisce status CURRENT e page ripetibile. Il checkpoint è atomico con la pagina.
- STATUS restituisce CURRENT o esito terminale v1. READ richiede CURRENT e restituisce status, originalRef, origin, target, published, descriptor, original, observedAt e context.
- RECONCILE consulta il registro degli effetti anche dopo superamento, senza rileggere il dato sorgente. Restituisce status APPLIED con receipt o ABSENT provato. APPLY riceve completion e restituisce receipt. UDP deve verificare atomicamente autorità, revisione, versione, generazione e fence e deduplicare per idempotencyKey.
- PROBE chiede allo stesso proprietario una prova senza effetti dell'operazione indicata. Il corpo aggiunge `dependency` (UDP o SOURCE), `operation` (STATUS, READ, RECONCILE, APPLY, MANDATE o SNAPSHOT) e `pin` (oggetto vuoto oppure il cursor di SNAPSHOT, anche nullo). Il proprietario deve esercitare la rotta specifica in sola verifica, senza restituire dati o applicare effetti. Deve ripetere i tre campi, attestare lo stato corrente e restituire il booleano `healthy`. Un controllo generico del servizio o un changeRef non bastano.

Una revoca esplicita nella risposta verificata chiude il mandato. Se esiste già un completamento preparato, anche per gli altri esiti terminali UDP deve riconciliare il suo registro, con `effect=ABSENT` oppure `effect=APPLIED` e la ricevuta. Nel dubbio resta aperto l'incidente.

Le rotte in uscita e le concessioni IAM devono essere qualificate con i proprietari prima dell’attivazione. Il contratto congelato definisce i messaggi di recupero, senza definire queste operazioni di trasporto.

Nessun canale chatbot aggiunto. Limitare accesso a tabelle, backup, giornale, dati CURATED e handoff ai soggetti esplicitamente autorizzati sulla provenienza. Anche una proprietà OPEN può avere prove riservate. Non inoltrare esiti di lotto, log o prove a MCP. La sola proiezione ammessa è ouf.codelist.summary.v1.

## Ripresa

Il giornale v2 dei lotti resta a volume singolo. Per riconciliare una consegna incerta il lettore interroga UDP per handoffId. Solo un'assenza esplicita autorizza un nuovo invio.

### D-174 per RECOVERY e FIRST_LOT

La stessa macchina `CodelistRecovery` governa un'occorrenza o la pagina corrente di un primo lotto. La chiave persistente comprende tenant, fonte e work_key. I tempi sono quelli di PostgreSQL.

| Stato | Evento | Transizione |
|---|---|---|
| READY | Prima acquisizione o ripresa | RUNNING con un tentativo prenotato |
| RUNNING | Errore o lease perso | WAITING con backoff oppure nuova acquisizione dopo scadenza del lease. Al limite passa a EXHAUSTED |
| WAITING | Scadenza | RUNNING entro i limiti, EXHAUSTED se sono trascorse 24 ore |
| EXHAUSTED | Scaduti almeno un'ora e l'eventuale Retry-After | PROBING con nuova fence, contatore separato e prossima ora già prenotata |
| PROBING | Esito negativo, incoerente o assente | EXHAUSTED. Dopo un crash resta PROBING fino alla prossima prenotazione consentita |
| PROBING | Esito positivo sulla stessa causa | Storico e nuova sessione READY nella stessa transazione. L'incidente resta aperto |
| RUNNING | Pagina acquisita | READY per la prossima pagina, DONE per l'ultima |
| RUNNING o PROBING | Esito definitivo provato o fine del mandato | DONE con risultato o motivo, senza altro replay |
| DONE | Riconsegna identica | Restituzione del risultato già registrato |

Il limite è 128 prenotazioni o 24 ore comprese le esecuzioni. Una prenotazione perduta consuma budget. Prima di ogni chiamata il worker registra la dipendenza, l'operazione e i riferimenti protetti. Semantic riceve una sola lettura dell'indice fissato, con ordinale −1 per il manifesto o con l'ordinale della pagina guasta e verifica locale del digest. Gli artefatti locali sono verificati per tenant, fonte e digest. Nessuna sonda compila un indice o invia un effetto. La ripresa usa la stessa richiesta e conserva il checkpoint e l'eventuale completamento preparato. In quel caso si riconcilia con UDP prima di ogni reinvio.

La riga corrente conserva cumulativo e totale sonde. Lo storico salva i valori alla chiusura della finestra. Il progresso chiude l'incidente. La vista `codelist_pressure` espone l'impatto aggregato.

La tabella `codelist_probe` consente una sola sonda all'ora per inquilino, fonte, dipendenza e operazione, anche tra istanze e occorrenze diverse. La prenotazione è persistente e monouso. Prima dell'I/O il servizio ricontrolla la titolarità, la scadenza, la causa e i riferimenti della richiesta. Un Retry-After più lungo estende l'attesa condivisa. La prova vale soltanto per l'occorrenza verificata.

Le sonde di lettura locale ricalcolano l'impronta del contenuto. Per PAGE_STORE la verifica esegue la stessa scrittura in una transazione annullata. Dopo una prova positiva su Semantic o sulla memoria locale, UDP deve confermare lo stato CURRENT dell'occorrenza. Per FIRST_LOT la risposta della fonte attesta autorità, generazione e operazione. La scadenza del mandato è ricontrollata alla risposta e nella transazione che registra la pagina o riapre la sessione.

Dati definitivamente invalidi o contenuti diversi chiudono il lavoro. Una prenotazione scaduta lascia il lavoro alla successiva acquisizione. Se è stato preparato un effetto, la riconciliazione con UDP precede qualsiasi reinvio.
