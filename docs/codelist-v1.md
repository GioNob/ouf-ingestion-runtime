# Vocabolari controllati in Ingestion

## Estensione opzionale v2

Applicare anche V38 e V39 prima di abilitare `ouf.ingestion.codelist-v2-enabled` (default `false`). Il controllo principale v1 e le autorizzazioni della pubblicazione restano necessari. Per la lettura via Gateway serve anche `codelist-semantic-enabled`. Senza questa opzione gli artefatti devono essere già disponibili. Un lettore senza v2 risponde a CHECK con `CODELIST_VERSION_UNSUPPORTED`. Ogni pratica sceglie una sola versione.

Il profilo locale riusa le rotte e i limiti di trasporto descritti sotto. CHECK mantiene `approval` nel bundle ed `evidenceRef` nel modello, esterni al descrittore `published` del [contratto v2](../contracts/ouf.codelist.v2/). Le richieste di lettura selezionano v2 in `extensions`. Le risposte di indice sono il manifesto e la pagina completi, quelle degli artefatti mantengono l’involucro con tipo, impronta e contenuto. Qualificare questa composizione con i produttori prima di attivarla. FIRST_LOT e RECHECK restano v1.

La memoria tiene una sola copia di ogni indice per tenant, qualunque sia il numero delle fonti che lo usano. Anche il motore di ricerca v3 è condiviso, quando le regole pongono la stessa domanda allo stesso indice. Ricevute, prove, decisioni e regole restano di ogni fonte. Per ogni copia che entra in memoria la fonte dimostra di possedere manifesto e pagine ancora disponibili: il ritiro dei suoi artefatti le toglie l’accesso anche se la copia è stata caricata da un’altra.

Il peso è la memoria della JVM che indice e motore possono raggiungere, non i byte JSON. Il limite è la parte `ouf.ingestion.codelist-heap-fraction` (0,4 se non indicata) della memoria massima della JVM, mai oltre `codelist-cache-bytes`. Lo spazio viene riservato prima di riempirlo, quindi il limite vale anche durante i caricamenti contemporanei. Quando più vocabolari non stanno insieme, si alternano a turni di 15 secondi. Un vocabolario che da solo supera il limite è rifiutato subito: CHECK risponde 422 con `ING_CODELIST_MEMORY_LIMIT` e il registro riporta i byte richiesti e quelli disponibili. Lo stesso rifiuto vale per i vocabolari di un file che, sommati, superano il limite: a turni la lettura delle righe non finirebbe in tempi utili. Il controllo avviene nel CHECK, prima dell’attestazione, e conta una volta sola un vocabolario usato da più colonne. Il lavoro già approvato resta in attesa e riprende quando il limite aumenta. Come ordine di grandezza, 35.700 concetti con le etichette chiedono 220 MB: dare alla JVM almeno 1 GB, per esempio con `-XX:MaxRAMPercentage=70` in un contenitore da 1,5 GB. Senza questa opzione la JVM usa un quarto della memoria del contenitore.

Un processo senza memoria termina con codice 3. `ExitOnOutOfMemoryError` vale per l’errore esplicito. `ING_MEMORY_EXHAUSTED` indica invece che per due minuti almeno l’80% del tempo è servito a raccogliere memoria e che le raccolte hanno lasciato occupato almeno l’85% della heap. Il contenitore deve avere una politica di riavvio che riparta dopo un codice diverso da zero. Il lavoro in corso riprende come dopo ogni altro arresto.

`codelist-cache-bytes` limita separatamente anche lo staging persistente, dove contano i byte JSON canonici. Nello staging il manifesto è conservato senza il campo della propria impronta. Ogni pagina è conservata intera.

V38 consente di riprendere una lettura sospesa dopo un riavvio. Il worker ricontrolla il mandato e la generazione prima e dopo la chiamata. Il contatore e la scadenza in `codelist_read` sopravvivono ai tentativi del chiamante. Dopo 128 tentativi o 24 ore `incident_open` resta attivo fino alla ripresa, con intervallo di 900 secondi salvo Retry-After maggiore. L’attestazione rimane riservata a CHECK autenticato.

Per le versioni 2 e 3 le pagine di un indice già conservate da un’altra fonte dello stesso Ente non si chiedono di nuovo. I riferimenti della fonte si registrano con una sola istruzione SQL e il database confronta l’impronta dei byte di ogni pagina, senza che il CHECK le legga. Contratto, ordine e impronta dello snapshot si verificano una volta, alla compilazione. Il riuso segue sempre il manifesto che Semantic ha dato a questa fonte. Ricevute, evidenze e manifesto si chiedono sempre per la propria fonte. Un contenuto danneggiato si richiede a Semantic e la riparazione vale per tutte le fonti.

Un solo lettore per Ente e per indice scarica ciò che manca (`CodelistIndexReading`, prenotazione di 30 secondi rinnovata a ogni pagina). Le pagine si chiedono fino a `ouf.ingestion.codelist-page-reads` insieme (default 4, tetto dell’intero processo). Chi arriva durante la lettura riceve 503 con Retry-After calcolato sul ritmo delle pagine già arrivate, mai oltre 30 secondi. Dopo un’interruzione si chiedono solo le pagine mancanti. La quota `gateway.rateLimits.rowModel` deve ammettere un indice intero nella finestra: 256 voci per pagina, più il manifesto.

Le prove `codeResolutions` e gli originali sono riservati. UDP riceve l’esito intero anche se la proprietà è assente dal contenuto canonico. Un eventuale riferimento stabile richiede la decisione governata e l’abilitazione esplicita della regola esatta in `ouf.ingestion.codelist-v2-identity-rule-hashes`, vuota per default. L’oggetto della relazione resta il periodo.

## Profilo v1

Il trasporto è [ouf.codelist-exchange.v1](../contracts/ouf.codelist-exchange.v1/CONTRATTO.md). La copia da Onboarding comprende manifesto, schemi, rotte, vettori e verificatore. Il manifesto di [ouf.codelist.v1](../contracts/ouf.codelist.v1/manifest.json) coincide con profileManifest. I riferimenti nativi di pubblicazione seguono lo schema di trasporto anche in RECHECK e READ.

## Attivazione e identità

Applicare V37 dopo V36. Il controllo principale resta `ouf.ingestion.codelist-v1-enabled`, disattivato per impostazione predefinita. Conservarlo spento fino alla qualifica con Gateway, IAM e proprietari. I percorsi di installazione e di esecuzione dei lotti conservano i requisiti nativi. Per LOCAL_KEY occorre la relativa abilitazione. Disabilitare la preparazione non revoca pubblicazioni già installate.

I nomi seguenti sono relativi a `ouf.ingestion.`. Ogni prefisso in uscita richiede `-url` HTTPS con il percorso esatto di routes.json e `-token-file` con credenziale dello scope indicato. Per il manifesto e le pagine si conservano i nomi `codelist-semantic-index-url` e `codelist-semantic-token-file`. Il certificato client usa il contesto TLS della JVM. Associare ciascuna credenziale solo alla propria capability.

| Scambio | Prefisso | Scope |
|---|---|---|
| MANDATE | codelist-first-lot | ouf.onboarding.codelist.mandate.read |
| SNAPSHOT | codelist-snapshot | ouf.source.codelist.snapshot.read |
| READ | codelist-recovery | ouf.udp.codelist.original.read |
| PROBE_MANDATE | codelist-probe-mandate | ouf.onboarding.codelist.mandate.probe |
| PROBE_SNAPSHOT | codelist-probe-snapshot | ouf.source.codelist.snapshot.probe |
| PROBE_READ | codelist-probe-read | ouf.udp.codelist.original.probe |
| MANIFEST_I e PAGE_I | codelist-semantic | ouf.semantic.row-model.read |
| ARTIFACT_I | codelist-artifact | ouf.semantic.codelist.artifact.read |

Per gli ingressi servono IAM, tenant di attivazione, certificato Gateway fissato da `mapping-bundle.gateway-certificate-sha256`, client SERVICE distinti `codelist-first-lot-client` e `codelist-recovery-client`, grant sulla fonte e generazione. Abilitare separatamente i rami `codelist-first-lot-enabled` e `codelist-recovery-enabled`. La HEAD del primo lotto richiede l'impronta mTLS `codelist-first-lot-probe-certificate-sha256` assegnata alla capability dedicata e le fonti ammesse in `codelist-first-lot-sources` separate da virgole. Il controllo di capacità precede l'emissione dell'epoch. La sonda di RECHECK usa il grant di UDP con scope esclusivo ouf.ingestion.codelist.recheck.probe.

## Pubblicazione ed esecuzione

Il rinnovo API sostituisce il preflight scaduto solo sullo stesso mandato e conserva le emissioni con ACK, i tentativi e la cadenza. La conferma CSV mantiene il vincolo al comando iniziale. La pratica mista ripete i quattro selettori solo nelle rotte di Onboarding, Semantic e MCP. La suite controlla il gruppo nei vettori. FIRST_LOT e CHECK mantengono le rispettive forme chiuse.

Con `codelist-semantic-enabled` il CHECK acquisisce ricevuta, evidenza, eventuale mappa locale, manifesto e pagine verificate. Altrimenti gli artefatti devono già essere presenti in codelist_artifact. Il limite di ammissione per tenant `codelist-cache-bytes` vale 512 MiB per impostazione predefinita e conta ogni contenuto una volta sola. Le pagine sono riutilizzabili per digest. Solo dopo i controlli si conserva il target di recupero. Il lookup delle celle è locale. Si mantengono le due conferme per riga del task 243.

## Spazio degli indici (V39)

Il contenuto si conserva una volta per Ente e impronta in `codelist_content`. Una pratica è un bundle di una fonte (`codelist_practice`). I suoi riferimenti (`codelist_reference`) nascono solo da ciò che quella fonte ha ottenuto. La macchina a stati è descritta in `CodelistStorage`. Installazione, rilascio e sfratto tengono lo stesso blocco dell’Ente.

- **Ritiro.** Ogni minuto (`ouf.ingestion.codelist-storage-poll-ms`, default 60000) un worker confronta le pratiche con i ritiri registrati e toglie i loro riferimenti. Il contenuto si elimina quando non ne resta nessuno. Un RECHECK di un bundle ritirato riceve 410.
- **Spazio finito.** Si eliminano i contenuti che nessuna pratica necessaria richiede, dal meno usato. Sono necessarie le pratiche con mandato aperto, con pubblicazione in vigore, oppure la cui fonte ha run o lavori sui vocabolari non conclusi. Senza prenotazione vale l’ultimo CHECK nelle 24 ore o la pianificazione attiva della fonte. Il CHECK successivo riscarica per impronta ciò che manca.
- **Incidente.** Se non basta, la pratica attende con la cadenza 5, 15, 60, 300 e 900 secondi e apre `ING_CODELIST_STORAGE_FULL`, uno per Ente. L’incidente riporta byte usati, limite e pratiche in attesa. Si legge in `codelist_storage_alert`, nel riepilogo e negli incidenti operativi, nella metrica `ouf.ingestion.codelist.storage_full` e nel registro. La lettura a cursore (`snapshot`) elenca solo gli incidenti legati a un run e non lo comprende. Le pagine già lette da chi attende si possono cedere, così due indici a metà non si bloccano a vicenda. L’incidente si chiude quando la pratica completa la lettura o decade. Se gli indici in vigore superano il limite occorre alzarlo o ritirare un bundle.

V39 trasforma le righe di V38 senza riscaricare: tra le copie della stessa impronta conserva una copia integra. Durante la migrazione, un’unica transazione, le letture dello stesso archivio attendono. Le righe esistenti restano legate alla sola fonte (pratica vuota) e si rilasciano quando tutti i suoi bundle sono ritirati.

**Ritorno al predecessore V38.** V39 è di sola espansione. Il codice V38 trova la vista `codelist_artifact` con le stesse colonne, una riga per fonte, e può leggere, riparare e installare: le scritture passano da un trigger e tengono un solo contenuto. La somma dei byte che V38 calcola conta ancora ogni fonte. Oltre il limite V38 torna quindi ad attendere per i nuovi CHECK, mentre gli indici già installati restano leggibili. V38 non sfratta e non applica i ritiri: li completa V39 al rientro. Nuovi stati persistiti: `codelist_practice`, `codelist_reference` e `codelist_content`, che V38 non legge. Vista e trigger si tolgono in un rilascio successivo. Le istruzioni SQL di V38 sono provate in `CodelistStorageTest` sul database migrato. Il ritorno dell’immagine completa non è stato provato: `rollbackCompatible` non è dichiarato.

## Ripresa

O e UDP ripetono lo stesso POST fino a 200. Un 202 ha corpo vuoto e Retry-After. Nel primo lotto la chiave è il digest per campo, il vincolo sullo snapshot è comune al lotto. Ogni pagina viene autorizzata prima e dopo la lettura. Il rilascio, anche da cache, prenota un nuovo controllo di mandato. Il worker recupera una prenotazione senza esito. UDP conserva l'autorità esclusiva su effetto e riconciliazione. Ingestion salva il completamento calcolato dalla sola READ, anche per gli stati terminali.

Una scadenza del lease richiede la sonda dell'operazione interrotta. Dopo 128 tentativi o 24 ore il lavoro resta aperto e riprova dopo 900 secondi, salvo un Retry-After maggiore. Una prova positiva apre atomicamente la sessione successiva. Le letture Semantic avvengono alla ripresentazione autorizzata di CHECK, con prenotazione e attesa persistenti sullo stesso digest e ordinale. Nessuna credenziale viene conservata nella coda.

V42 aggiunge `retry_profile` alle letture sospese. La selezione SQL usa i metadati. Il worker decodifica una sola riga e rinvia di 900 secondi quella danneggiata, controllando la generazione. Le righe precedenti vengono classificate alla prima lettura senza azzerare il budget.

**Errori transitori.** Ogni 5xx, compreso il 500 del contratto, e ogni esito di rete ignoto sono un'attesa sulle letture ripetibili. Una risposta con contenuto invalido resta un rifiuto.

Negli scambi dei vocabolari e nella verifica della pubblicazione, un 4xx chiude l'operazione, compreso 422. Fanno eccezione 401 (credenziali da aggiornare), 403 (un servizio che ricarica permessi o identità: non prova una revoca, che ha una risposta o un evento propri), 408 (timeout), 425 (richiesta prematura) e 429 (limite di frequenza). Per le risposte temporanee vale anche un Retry-After superiore a un'ora. Il protocollo batch dei riferimenti Semantic conserva la lettura singola su 404/405 e la suddivisione del batch su 413 con codice SEM_REFERENCE_BATCH_TOO_LARGE.

V37 rimuove una volta i blocchi ING_ACTIVATION_GATEWAY_408, ING_ACTIVATION_GATEWAY_429 e ING_ACTIVATION_GATEWAY_5xx. Il rinnovo autorizzato riconosce gli stessi codici se una replica precedente li registra ancora. Restano validi i vincoli sulla pubblicazione, i contatori e i rinvii pendenti. Anche a vocabolari spenti le verifiche periodiche riprovano entro 900 secondi, salvo Retry-After.

## Verifica e limiti

`CodelistExchangeTest` copre i 100 codici 4xx e confronta i rinvii con il calcolo del ramo base. `CodelistRecoveryRuntimeTest` verifica che RECHECK esaurito interroghi soltanto la sonda READ. `CodelistLotTest` riparte dal giornale serializzato. Le prove PostgreSQL dedicate sono `PeriodicSlotTest` (migrazione da V36, rinnovo e verifica oltre 24 ore), `CodelistPostgresTest` (caduta durante la sonda e letture Semantic) e `VerticalCursorRuntimeTest.spentCodelistCursorKeepsItsQuarterHourDeadlineAcrossClaims` (selezione del lavoro). Il limite di 900 secondi dei lotti, dei cursori e delle verifiche periodiche regola la cadenza dei controlli esistenti. Le sonde dedicate PROBE_READ, PROBE_MANDATE e PROBE_SNAPSHOT appartengono a RECHECK e FIRST_LOT.

Eseguire `node contracts/ouf.codelist-exchange.v1/verify.mjs` e `mvn -o -Dtest=CodelistExchangeTest,CodelistRecoveryRuntimeTest,CodelistExecutionTest,CodelistResolverTest,CodelistLotTest test`. Per PostgreSQL usare CodelistPostgresTest con OUF_LOT_RETURN_FIXTURE=synthetic su database isolato. Le prove accelerate non qualificano mTLS o grant reali, il carico multi-replica, la conservazione dei dati né una lunga indisponibilità reale. Limitare accessi a tabelle, backup, giornale ed evidenze. Restano da qualificare la raccolta degli incidenti operativi e l'integrazione con i produttori. Non inviare avvisi durante le prove.
