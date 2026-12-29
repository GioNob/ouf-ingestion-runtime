# Registro della configurazione di Ingestion

| Risorsa | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `ouf.ingestion.activation.token-file` | File montato con il bearer del workload usato per Gateway. Il percorso proviene dal profilo di installazione. | S? | Acquisire il riferimento al mount, il proprietario, i permessi e la configurazione del servizio emittente. Escludere il bearer da backup, log e snapshot. Al ripristino, ristabilire il mount e far emettere una credenziale fresca. |
| `ouf.ingestion.recovery.human-decision-window` | Parametro dell’installazione D-065. Durata ISO-8601 positiva, default `PT24H` (`OUF_ING_RECOVERY_HUMAN_DECISION_WINDOW`). Limita la finestra garantita per la decisione umana letta in `status` e `history`. | Nessuno. | Registrare il valore effettivo nel profilo dell’installazione e ripristinarlo con lo stesso profilo. |
| `ouf.ingestion.recovery.probe-interval`, `ouf.ingestion.recovery.probe-poll` | Durate ISO-8601 positive, default `PT15M` e `PT1M` (`OUF_ING_RECOVERY_PROBE_INTERVAL`, `OUF_ING_RECOVERY_PROBE_POLL`). La prima è la distanza minima fra due sonde automatiche dello stesso run o della stessa schedulazione dopo l’esaurimento dei tentativi ordinari. Il runtime limita la prima a 15 minuti e rispetta un eventuale `Retry-After` più lungo. La seconda è la frequenza con cui il servizio cerca run da sondare. Attive con `ouf.ingestion.activation.enabled`. | Nessuno. | Registrare i valori effettivi nel profilo dell’installazione e ripristinarli con lo stesso profilo. |
| `ouf_ingestion.lake_write_evidence` | Stato operativo PostgreSQL. La chiave identifica run, partizione, sequenza ed effetto. La riga associa hash, eventuale ricevuta, causa e indicazioni di intervento. | Nessuna credenziale. Gli identificativi restano nel perimetro operativo del tenant. | Acquisire e ripristinare insieme a run, checkpoint, snapshot, sessioni di recupero e outbox nello stesso backup PostgreSQL. |

Il servizio che rinnova il bearer deve scrivere il file completo in un temporaneo nella stessa directory, applicare i permessi previsti, chiuderlo e sostituire il nome di destinazione con una rinomina atomica. Il mount deve rendere visibile la sostituzione. Una stringa opaca troncata pu? avere la stessa sintassi di una credenziale completa. La rinomina ? quindi un requisito di installazione anche con la rilettura del client.

Il profilo di lettura locale v1 ammette tre letture con attese di 25 e 50 ms dopo un errore. Esaurite le letture, il worker rilascia la lease e usa il budget del run. Una risposta di diniego del Gateway mantiene la propria classificazione.

D-085 ritira la chiave `ouf.ingestion.recovery.ths-origin` (`OUF_ING_RECOVERY_THS_ORIGIN`) dal registro D-065. Rimuoverla dai profili Ingestion salvati. Onboarding gestisce l’origine della THS tramite la propria configurazione.

## Parametri Gateway del worker

Proprietà intere positive con prefisso `ouf.ingestion.gateway.`. Registrare e ripristinare ciascun valore nel profilo di installazione. I valori seguenti sono default di sviluppo. Nessun parametro contiene credenziali.

| Proprietà dopo il prefisso | Default | Scopo |
|---|---:|---|
| `reference-batch-bytes` | 262144 | Massimo di byte UTF-8 per corpo POST completo. |
| `reference-batch-items` | 1000 | Numero massimo di tuple per blocco, da 1 a 1000. |
| `reference-fallback-seconds` | 300 | Durata in secondi della ricaduta GET dopo un POST 404 o 405. |
| `lake-per-minute` | quota dichiarata | Ritmo massimo per processo delle scritture lake. |
| `handoff-per-minute` | quota dichiarata | Ritmo massimo per processo delle consegne handoff. |
| `references-per-minute` | quota dichiarata | Ritmo massimo per processo delle richieste di risoluzione GET e POST, separato fra caricamento e risposte ad altri moduli. |
| `other-retry-per-minute` | 60 | Ritmo di ripresa per le rotte Gateway senza dosatore dedicato. Senza header validi, l’intervallo di base è 60 secondi diviso per il ritmo. |
| `server-wait-max-seconds` | 86400 | Tetto in secondi dell’attesa indicata dal Gateway, incluso il jitter, e della finestra usata dal dosatore. Il backoff senza progresso e i budget durevoli si applicano separatamente. |

Per lake, handoff e riferimenti il limite conta le partenze per corsia del
processo. Senza una proprietà esplicita si segue la quota che il Gateway
dichiara a ogni risposta (`X-RateLimit-Limit`, `X-RateLimit-Remaining`,
`X-RateLimit-Reset`). Fino alla prima dichiarazione valgono 60 partenze in 60
secondi. Una proprietà impostata resta un tetto anche quando il Gateway
concede di più: usarla per lasciare margine ad altri utilizzatori della stessa
rotta (200 richieste in 60 secondi, D-118) o per dividere la quota fra
repliche. Le partenze possono essere consecutive fino a esaurimento.
Il residuo intero comunicato dal Gateway limita ulteriormente le partenze
fino al reset. Per crediti frazionari resta il distanziamento prudenziale.
Le verifiche di compatibilità chieste da un altro modulo hanno una corsia
propria. Attendono al massimo 2 secondi, poi rispondono con un termine per
riprovare, e non restano in coda dietro il caricamento.
Il contatore locale è volatile. Dopo un riavvio restano le attese del
journal e il Gateway continua a imporre la quota della rotta.

## Lettura del file approvato da Onboarding

Valgono per ogni lettura di un file da Onboarding (`/internal/object-storage/v1/content`). Un valore fuori intervallo ferma l'avvio con `ING_FILE_READ_LIMIT_INVALID`.

| Proprietà dopo `ouf.ingestion.file-read.` | Variabile d'ambiente | Default | Intervallo | Che cosa limita |
|---|---|---:|---|---|
| `connect-timeout` | `OUF_INGESTION_FILE_READ_CONNECT_TIMEOUT` | PT3S | 1 ms – 80 s | Apertura della connessione. |
| `idle-timeout` | `OUF_INGESTION_FILE_READ_IDLE_TIMEOUT` | PT40S | 1 ms – 80 s per compatibilità | Attesa effettiva di 40 s anche prima del primo byte. |
| `call-timeout` | `OUF_INGESTION_FILE_READ_CALL_TIMEOUT` | PT40S | 1 ms – 80 s per compatibilità | Durata effettiva di 40 s per l'intero scambio CSV, ridotta al tempo residuo della richiesta che lo contiene. |
| `max-bytes` | `OUF_INGESTION_FILE_READ_MAX_BYTES` | 104857600 | 1 – 104857600 | Dimensione del file. Il massimo è quello di `ouf.onboarding.files.csv.max-bytes`: tenere questo valore uguale o maggiore di quello. |

Un tempo scaduto è un guasto passeggero: il lavoro aspetta e riprova. Un file oltre `max-bytes` è rifiutato nel controllo di compatibilità, prima dell'approvazione, con 422 e `ING_FILE_TOO_LARGE`. Sopra 10.000 righe è possibile solo la consegna a gruppi, quindi vale anche `ouf.ingestion.lot-bulk.max-original-bytes`. Un file già approvato aspetta con motivo `CONFIGURATION` e riparte quando il limite torna sufficiente.

## Limiti di `managed-xlsx-v1`

Worker e probe leggono gli stessi default da `managed-xlsx.properties`. La proprietà JVM con prefisso `ouf.ingestion.xlsx.` ha precedenza sulla variabile d’ambiente indicata. Registrare i valori effettivi nel profilo d’installazione e ripristinarli per entrambi i processi. I sei parametri sono pubblici e positivi.

| Proprietà dopo il prefisso | Variabile d’ambiente | Default | Massimo di protocollo |
|---|---|---:|---:|
| `max-file-bytes` | `OUF_ING_XLSX_MAX_FILE_BYTES` | 10485760 | 10485760 |
| `max-total-bytes` | `OUF_ING_XLSX_MAX_TOTAL_BYTES` | 104857600 | 268435456 |
| `max-entry-bytes` | `OUF_ING_XLSX_MAX_ENTRY_BYTES` | 67108864 | 268435456 |
| `min-inflate-ratio` | `OUF_ING_XLSX_MIN_INFLATE_RATIO` | 0.01 | — |
| `max-entries` | `OUF_ING_XLSX_MAX_ENTRIES` | 10000 | 10000 |
| `max-sheets` | `OUF_ING_XLSX_MAX_SHEETS` | 64 | 64 |

Il rapporto è il numero di byte compressi diviso per i byte decompressi della singola voce. Il controllo del totale conta tutti i byte decompressi durante la verifica dell’archivio. Il conteggio dei fogli include i fogli di lavoro nascosti ed esclude i fogli grafico.

Il bundle congela `maxRows`, `maxColumns`, `maxCellChars` e i parametri del foglio in `readParameters.xlsx`. Il solo fuso applicabile alle celle con data e ora è `readParameters.xlsx.timeZone`.

## `vertical-source-v1` (task-61g, `ouf.delta-position.v1`)

| Risorsa | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `ouf.ingestion.vertical.enabled` (`OUF_ING_VERTICAL_ENABLED`) | Parametro d'installazione D-065, default `false`. Accende worker, consegna e avvisi delle sorgenti `VERTICAL_SOURCE_V1`. Richiede `ouf.ingestion.execution.enabled=true`. Da accendere solo con UDP che espone gli esiti (§14, task-61i) e con le rotte Gateway per il workload dell'Ingestion: `POST /internal/sources/v1/fetch` (task-61f), `GET /api/internal/v1/handoffs/*` e `POST /api/onboarding/v1/sources/{sourceId}/schema-surveillance`. Spento, un bundle verticale fallisce chiuso con `ING_API_OUTCOMES_REQUIRED` prima di emettere record. | Nessuno. | Registrare il valore nel profilo d'installazione. |
| `ouf_ingestion.api_cursor` | Una riga per (`tenant_id`, `source_id`, `collection`): epoca, binding, generazione e lease dello scrittore unico, posizione confermata, blocco, incidente, budget di lettura, run da risvegliare a `retry_at` e posizione di rotazione per la lettura degli esiti UDP. | Nessuna credenziale. I cursori della fonte sono token opachi del tenant. | Stesso backup PostgreSQL di run e outbox. Un ripristino a un punto precedente riporta indietro anche la posizione: si rilegge dalla posizione ripristinata e il registro degli eventi scarta i ripetuti. |
| `ouf_ingestion.api_page`, `api_occurrence` | Pagine lette (corpo, `next`, resa, `fieldsSha256`, indice dell'ultimo item ammesso) e occorrenze collegate all'handoff originale. | Il corpo della pagina contiene i dati della fonte, con l'etichetta d'accesso della sorgente. | Come sopra. Non c'è ancora una pulizia: la conservazione minima è la retention della fonte più `maxLateness` più un giorno (`api_event.retain_until`). |
| `ouf_ingestion.api_event`, `api_delivery`, `api_schema_notice` | Registro degli eventi con la busta RC3 della prima ammissione (immutabile per trigger), esito UDP, corsia di trasporto con budget 128 tentativi o 24 ore, avvisi di schema versionati con apertura immutabile e riferimento al run produttore, riprovati finché Onboarding non li riceve. | Nessuna credenziale. | Come sopra. |
| `ouf.ingestion.vertical.copy.enabled` (`OUF_INGESTION_VERTICAL_COPY_ENABLED`) | Default `false`. La fonte API viene scaricata tutta prima dei controlli (D-154, task-489), sia per le letture native sia per i nuovi lotti. Spento, le copie già cominciate finiscono. | Nessuno. | Registrare il valore nel profilo d'installazione. |
| `ouf.ingestion.vertical.copy.max-bytes`, `reserve-bytes`, `retention`, `clean-ms`, `withdrawal-ms` (`OUF_INGESTION_VERTICAL_COPY_MAX_BYTES`, `_RESERVE_BYTES`, `_RETENTION`, `_CLEAN_MS`, `_WITHDRAWAL_MS`) | Spazio massimo di tutte le copie nel database (2 GiB), spazio minimo richiesto prima di uno scarico (64 MiB, anche sul volume dei lotti), durata dopo l'uso (`P7D`), intervallo della pulizia (60 s), intervallo con cui si chiede ai titolari se hanno ritirato un lotto fermo (5 minuti, maggiore di zero o il servizio non parte). `max-bytes` va scelto sotto lo spazio libero del disco di PostgreSQL, che Ingestion non può misurare. | Nessuno. | Come sopra. |
| `ouf_ingestion.api_copy`, `api_copy_page` | Copie delle fonti e loro pagine, con i soli campi approvati. Stati in `VERTICAL_SOURCE_V1.md`. | Le pagine contengono dati della fonte, con la sua etichetta d'accesso. | Stesso backup PostgreSQL. Le pagine si cancellano alla scadenza o al ritiro dell'autorizzazione. |

I parametri dell'estrazione (`pageSize`, `maxInFlightPages`, `retention`, `maxLateness`, `epoch`, `bootstrap`, `deletions`) non sono configurazione del processo: vengono dal bundle approvato (`extractionProfile.sync`, `readParameters.api`).

Per `ouf.delta-position.v1` rev4, il profilo approvato della collezione sceglie `CURSOR`, `WATERMARK` o `SNAPSHOT`. `WATERMARK` richiede `maxLateness` e usa `lookback` di almeno `maxLateness + clockMargin` (margine predefinito `PT1M`). `massDeletionGuard` è una percentuale da 1 a 100 con predefinito 20. `reconcileEvery` abilita la riconciliazione a snapshot quando la fonte la offre. Per la continuità fra epoche, `epochContinuityRef` è il riferimento all'attestazione nel profilo approvato. La scelta di una nuova storia è distinta dalla conferma del manifest o dal nuovo bootstrap.

## Task 34 e 42 · D-065 · configurazione degli scambi di lotto

Le chiavi brevi hanno prefisso `ouf.ingestion.mapping-bundle.`. I profili sono spenti. Ripristinare prima la custodia dei dati e i controlli. Riattivare l'ammissione solo con prove correnti.

| Archivio o binding | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `controls-enabled`, `enabled`, `ouf.ingestion.iam.enabled`, `ouf.ingestion.vertical.enabled` | Booleani, assenza equivalente a false. Ricezione con IAM e controlli. Ammissione con entrambi e enabled. V richiede anche il verticale | No | Versionare lo stato per replica. Ripartire chiusi, verificare ricezione veti e riserva anche in drenaggio |
| `ouf.ingestion.iam.issuer`, `ouf.ingestion.iam.audience`, `ouf.ingestion.activation.tenant-id`, `ouf.ingestion.activation.gateway-url` | URL HTTPS comprensivi di host, porta e realm nell'issuer, audience e tenant del profilo | No | Catturare riferimenti e profilo rete privato. Verificare HTTPS, issuer, audience, tenant e claim source_id dopo restore |
| `onboarding-client`, `authorization-client`, `ingestion-reader`, `udp-reader`, `gateway-certificate-sha256`, `client-certificate-sha256` | ID SERVICE distinti per produttore, due lettori distinti, pin del Gateway entrante e workload uscente | No | Salvare binding e riferimenti PKI. Riassociare truststore e identità correnti. Verificare dinieghi incrociati e rotazione |
| `onboarding-decision-path`, `authorization-decision-path` | Path esatti `/api/internal/v1/onboarding/ingestion-decision` e `/api/internal/v1/authorization/ingestion-decision`. GET in parallelo con una nuova coppia per ogni effetto o blocco di effetti. Vedi [frequenza delle verifiche](MAPPING_BUNDLE.md#frequenza-delle-verifiche). | No | Versionare con le due route private e verificare GET con scopeHash e scope distinti |
| `token-directory` | Percorso assoluto di file di token per scope, compresi decisioni, fonte, datalake.write, consegne e lettura delle prove | Sì | Solo percorso e riferimenti al gestore credenziali. Riottenere token dall'issuer. Esclusi da immagini, log e backup del journal |
| `authority-directory` | Directory assoluta protetta, in sola lettura per il profilo storico. Prove preventive `<H(scope)>.preflight`, grant correnti `<H(scope)>.json`, comandi `<H(lot)>.activation`. H nei nomi senza prefisso. Contiene fileProof, riferimenti di installazione, scope nativo e decisioni HUMAN. Per C4 si applica la custodia descritta sotto | Nessuna credenziale, autorizzazioni riservate | Rigenerare le prove storiche per sostituzione atomica dalle autorità. Verificare storico, veti, due decisioni correnti e attestazioni. Le generazioni di lease provengono dal DB |
| `directory`, `max-partition-bytes`, `poll-ms`, `publication-checksums` | Volume assoluto, limite per documento (un lotto più grande aspetta con `ING_LOT_JOURNAL_FULL`), intervallo ms (maggiore di zero o il servizio non parte), checksum nativi riservati | No | Salvare profilo, quota e riserva. Verificare atomic move, permessi, spazio e singolo volume prima di riavviare |
| Volume `*.control` e `*.lock` | JSON con checksum e lock stabile. Indice destinatario con corpi V61/V62, conflitti, stream, dinieghi e blocchi precedenti. Controlli per scope e budget di ammissione | Nessuna credenziale, metadati riservati | Drenare scrittori precedenti. Cattura cifrata consistente con DB e lotti. Ripristinare intero indice e controlli storici. Isolare scritture pending incerte e riconciliare prima di rispondere ABSENT. Mai cancellare un veto |
| Volume `*.lot`, `*.history` | JSON con checksum. Pagine, RAW, hash file, ricevute, feed, conclusioni, token di lavoro, budget, esiti e checkpoint | Nessuna credenziale, dati fonte sensibili | Stessa cattura dei controlli. Ritrovare il commit tramite H nel DB. Un pending non vale come ACK. Mantenere budget e idempotenza, verificare eventi e ricevute prima del riarmo |
| PostgreSQL `ing_schedule`, `ing_run`, `ing_partition`, `api_cursor`, `api_page`, `api_snapshot`, `api_snapshot_base`, `api_snapshot_seen`, `checkpoint_history` | Tabelle esistenti in ouf_ingestion. Lease e generazioni, posizione iniziale, pagine e ricevuta con proof, lotHash, scopeId | Nessuna credenziale, dati e posizioni riservati | Backup transazionale comune con il volume. Escludere scrittori tardivi, verificare prova e autorità, ottenere nuovi claim dopo scadenza |
| PostgreSQL `processing_attempt`, `ing_lineage`, `api_event`, `api_delivery`, `api_occurrence` | Tabelle esistenti. Evento radice per posizione, busta nativa, ricevuta già acquisita, prove dei contributi in evidence_json | Nessuna credenziale, identificativi e contenuto fonte riservati | Stesso backup del cursore. Verificare per posizione cardinalità, hash e definitivi di ogni contributo, nessun reinvio autonomo dei figli |
| Solo test, `OUF_EXCHANGE_VECTORS`, `src/test/resources/exchange42` | Directory di input facoltativa, quattro JSON sintetici | No | Fixture nel repository o copia equivalente. Verificare tutti i pin H prima dell'uso |
| Solo banco, `OUF_LOT_RETURN_FIXTURE`, `LOT_PREDECESSOR_IMAGE`, `LOT_CANDIDATE_IMAGE`, `LOT_TEST_NAME`, `LOT_TEST_PORT`, `LOT_TEST_NETWORK`, `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`, `OUF_ING_DB_*` | Opt-in sintetico, digest, nome, porta, namespace di rete locale condiviso con il banco, connessione DB | Password effimere | Conservare solo digest e profilo depurato. Ricreare rete, DB e credenziali sintetiche per ogni prova. Seed e percorso output di LotLoad sono argomenti locali senza segreti |
| Solo banco D-080, `LOT_PREDECESSOR_MANIFEST`, `LOT_CANDIDATE_MANIFEST`, `LOT_CANDIDATE_REVIEWED_SOURCE_COMMIT` | Percorsi locali dei due `manifest.json` CI di tipo `ouf.ingestion-tested-image.v1` e SHA completo della testa PR candidata, predefinito HEAD. I riferimenti immagine ammettono digest di registro o ID locale completo. | Nessun segreto | Conservare i manifest degli artefatti CI verificati con run, SHA, albero e ID. Ricaricare le immagini dagli stessi artefatti e verificare ID e label prima dell'avvio. Se HEAD è il merge di prova, fornire separatamente la testa PR. |
| Solo test, `src/test/resources/periodic-gateway.pem` e `periodic-ingestion.pem` | Due certificati pubblici X.509 sintetici distinti per gli ingressi MockMvc e la sessione SSL del peer. Policy SDK temporanea e JWT firmati in memoria. | Nessuna chiave privata nei file. Materiale IAM effimero | Ripristinare i certificati dalle risorse del test. Rigenerare chiavi JWT e policy a ogni esecuzione. Escludere token e chiavi dalle evidenze. |
| Solo banco D-080, proprietà JVM `ouf.test.periodic-journal` | Percorso assoluto nuovo scelto da `scripts/test-lot-return.mjs` sotto la directory temporanea del banco sintetico. Conserva journal, storico, inbox, grant, comandi e veto del candidato tra gli avvii di #72. Senza proprietà JUnit usa la propria directory temporanea. | Solo dati e segnaposto sintetici. Nessuna credenziale di esercizio | Con i worker fermi confrontare l'impronta dei file e lo snapshot del DB prima e dopo ciascun ritorno. Tenere il volume isolato dal predecessore. Per ripetere la prova creare un nuovo banco vuoto e rigenerare i dati. |
| Solo banco D-080, `PERIODIC_RETURN` e `PERIODIC_SLOT_EVIDENCE` | Righe di output del test JVM. La prima trasporta al processo Node quattro pubblicazioni sintetiche e l'unione dei checksum statici e V31. Le altre espongono i digest per slot. | Nessun segreto | Ricavare di nuovo l'inventario dopo il drenaggio. Verificarlo contro le riserve sullo stesso DB e passarlo a #72 tramite `publication-checksums`. Conservare come evidenza i digest e l'esito del banco. Non riutilizzare i comandi per un'altra esecuzione. |

### Pubblicazioni periodiche verticali

| Archivio o binding | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `periodic-enabled`, `periodic-assignments`, `publication-checksums` | Booleano con default `false`, oggetto JSON indicizzato per fonte con `typeCode`, `collection` e `bindingRef`, lista CSV di checksum statici. Tenant dal binding di activation. Installare la stessa assegnazione prima della discovery su ogni replica, anche con lo switch spento. La verticale periodica richiede mapping bundle, controlli, IAM, activation, execution e verticale nativa. | No | Versionare lo stesso profilo per tutte le repliche. Ripristinare inizialmente con switch spento, mantenendo assegnazioni e checksum. Verificare che ogni assegnazione corrisponda alla nuova pratica, al binding Gateway e alla collezione approvati. |
| `POST /api/internal/v1/ingestion/lot-preflights` | Rotta privata, SERVICE Onboarding, pin del DER Gateway, scope `ouf.ingestion.lot-preflight.write` e chiave H(P). Usa i binding IAM e TLS esistenti. | Credenziali in custodia IAM/PKI | Catturare rotta, scope, ID e riferimenti PKI. Ripristinare con trust e credenziali correnti. Verificare dinieghi su client, tenant e fonte discordanti prima dell'apertura. |
| PostgreSQL `periodic_reservation` | Riserva per tenant, fonte e checksum, busta P e H, conflitto, esito CHECK, ultima identità osservata, recinti e budget delle verifiche. La chiave logica `hex(scope).preflight` è leggibile dal verificatore tramite il DB condiviso. La directory delle prove legacy mantiene il formato precedente. | Nessuna credenziale, prove e identificativi riservati | Snapshot transazionale con calendario e dati nativi. Ripristinare anche riserve P mancanti, conflitti, verifiche e contatori. Rivalidare i pin, l'autorità corrente e la coerenza con il journal I. Conservare le riserve su sospensione, scadenza e ritorno. |
| PostgreSQL `ing_schedule`, `api_time_zero` | Titolarità periodica, validità della discovery, cadenza pubblicata, primo istante DB e ricevuta V28. Le guardie V31 proteggono schedule, run e partition anche da worker precedenti. | Nessuna credenziale, metadati operativi riservati | Backup nello stesso snapshot delle riserve. Verificare identità, ricevuta, t0, scadenze e generazioni prima del riarmo. Ripartire chiusi in caso di divergenza. |
| Solo test, `periodic-preflight-c8.json`, `OUF_PERIODIC_RESERVATION_FIXTURE=synthetic`, `OUF_ING_DB_*` | Copia sintetica di P e H. Opt-in JDBC su DB locale sintetico dedicato per predisporre V30 popolato e migrare a V31. | Solo credenziali effimere del banco | Conservare fixture, H e comando. Ricreare il DB sintetico e la connessione locale con credenziali nuove. |

V31 prosegue da V30 sulla testa congelata `05ec4f6`. Usa le tabelle V1 e V4, le lease di partizione V7, la discovery V14 e V21 e le guardie del tempo zero V28. Il claim usa la pressione V13. La migrazione aggiunge una tabella, colonne, funzioni e trigger. Il profilo resta chiuso in attesa della prova D-080 con l'immagine precedente esatta e lo stesso DB popolato.

Per il ritorno chiudere ammissioni e nuove pubblicazioni, mantenere veti, ACK e riconciliazione e attendere o isolare verifiche, lease e lavoro non terminale. Estrarre la lista esplicita risultante dall'unione dei checksum statici e di tutti i checksum in `periodic_reservation` anche in assenza di P. `predecessorChecksums` esegue il controllo di drenaggio e prepara questo inventario. Verificare identità dell'immagine, copertura della lista e dinieghi prima di riprendere. Conservare V31 e tutte le riserve.

### Prenotazione degli slot verticali

| Archivio o binding | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| PostgreSQL `ing_schedule`, `periodic_reservation`, `api_time_zero` | Calendario UTC, t0, ricevuta e primo run. V32 separa tentativi, inizio, attesa e blocco della preparazione dalla scadenza e dalla verifica di P. | Nessuna credenziale, identificativi riservati | Snapshot transazionale comune. Conservare scadenze, contatori, blocchi, prova P e associazione iniziale anche dopo arresto o ritorno. Attendere la scadenza delle lease e verificare la configurazione prima di nuove prese. |
| PostgreSQL `periodic_slot`, `ing_run`, `ing_partition`, `runtime_configuration_snapshot` | Outbox C4 con richiesta canonica, base C3, H della richiesta e del comando, K, ID, contatori, scadenza e intervalli saltati. Esito promosso, ACK del tempo zero e riconciliazione restano da attestare a valle. | Nessun token, configurazioni, prove e identificativi riservati | Catturare nello stesso backup del calendario con `api_cursor`, `api_snapshot`, `checkpoint_history` e copia coerente del journal protetto. Verificare byte, hash, corrispondenza tra slot e run, snapshot, partizione, checkpoint e testa U. Conservare gli slot aperti, senza rigenerare ID o dedurre assensi da PREFLIGHT. |
| `POST /api/internal/v1/udp/lot-head/INGESTION` | Lettura privata Q via Gateway di activation con scope esclusivo `ouf.udp.lot.ingestion.head.read`, directory dei token e pin mTLS del mapping. Nessuna chiave di mutazione. | Token e chiave privata in custodia IAM/PKI | Catturare profilo, rotta e riferimenti di trust, senza materiale segreto. Reinstallare le proiezioni correnti per il client autorizzato. Riprovare i dinieghi e rileggere Q prima di prenotare. |
| Solo test, `periodic-slot-c8.json`, `OUF_PERIODIC_SLOT_FIXTURE=synthetic`, `OUF_ING_DB_*` | Copia sintetica di Q e tre request con H. Prova JDBC su DB sintetico locale dedicato. | Solo credenziali effimere del banco | Conservare vettori e impronte nel repository. Ricreare il banco isolato con credenziali nuove. |

V32 è additiva dopo V31 (`79ff22b`). Riusa il vincolo di slot V14, il rifiuto delle mutazioni storiche V1 e il calendario V4. Il produttore usa anche V2, V7, V13, V21, V26, V28–V31. La base congelata della catena resta `05ec4f6` (V30). Tenere `ouf.ingestion.mapping-bundle.periodic-enabled` spento fino alla prova D-080 sullo stesso DB popolato, con scritture candidate e riavvio dell'immagine precedente esatta. Verificare letture, scritture, retry e dinieghi. Conservare V32 al ritorno e non avviare il predecessore con slot aperti.

### Assenso, attivazione e chiusura periodica

Il consumatore usa V32 senza variazioni di schema. Restano necessari i controlli V31, il tempo zero V28 e il cursore nativo V26 con le estensioni successive. Il profilo resta chiuso in attesa di D-080. Le chiavi brevi usano il prefisso `ouf.ingestion.mapping-bundle.`.

| Archivio o binding | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `periodic-enabled`, `periodic-assignments`, `fetch-scope` | Booleano spento per default, assegnazioni di fonte esistenti e singolo scope IAM di lettura ITEMS. Lo scope deve coincidere con il terzo elemento C4 e con quello assegnato da G. Nessun valore implicito. A interruttore spento, mantenere il profilo completo per verificare la pubblicazione e riconciliare i soli run già riusciti con esito persistito. | Nessun segreto | Catturare configurazione e versione del profilo. Riconfrontare con assegnazioni IAM, sorgente, binding, tenant e client su ogni replica prima di abilitare. |
| `authority-directory` per C4 e `directory` | Volume persistente protetto. Solo I scrive la proiezione C4. Archivio `hex(lot).grant`, puntatore `hex(scope).json`, segnale finale `hex(lot).activation`. Journal con H per richiesta e lotto, stream, veti, installazione, tentativi e scadenze di attivazione e chiusura, pagine relative e base nativa, RAW, ACK e definitivi. Il campo facoltativo `reconciling` segnala una verifica pendente anche dopo la scadenza del tentativo. | Dati e autorizzazioni riservati, nessun token | Catturare insieme file, storia e DB a worker drenati. Conservare scadenze, tentativi e arresti. Verificare P originale, grant e stato SQL prima della ripresa. Verificare esclusività, lock condivisi fra repliche I, rename atomico, persistenza e capacità. Confrontare H e tombstone. Riprendere la stessa richiesta con nuove GET e controllo inbox. Divergenza o perdita di storia richiede intervento. |
| `directory`, indice `periodic-current` nei file `*.control` | JSON con checksum per tenant, fonte e tipo della verticale a partizione unica. Conserva la richiesta C4 dello slot fino alla chiusura e l'impronta `lastClosed` dell'ultima richiesta chiusa. H della richiesta individua i budget di attivazione e chiusura. Il budget del checkpoint resta nel lotto. | Identificativi riservati, nessuna credenziale | Cattura cifrata insieme a journal e V32 a scrittori drenati. Ripristinare indice, tentativi e scadenze insieme. Per i volumi precedenti verificare le richieste aperte con V32 prima di riattivare. Conservare gli arresti anche a indice assente. Una chiusura incerta richiede riscontro di run, H, prova del checkpoint, esito e ACK iniziale nel DB. |
| Gateway di activation, `token-directory`, pin mTLS, percorsi decisionali O e A | POST privati `onboarding/lot-grants` e `onboarding/source-api/run-receipts/{sourceId}` sotto `/api/internal/v1/`, scope separati `ouf.onboarding.lot-grant.request` e `ouf.source.api.run-receipt.report`. Chiave H del corpo. GET di ciascun titolare e Q di I con identità e scope dedicati. | Credenziali e chiave privata in custodia IAM/PKI | Conservare URL, rotte, riferimenti IAM e impronte. Ripristinare proiezioni aggiornate dei token e trust del servizio anche con IAM esterno. Verificare i dinieghi e la deduplica prima della ripresa. |
| PostgreSQL `ing_run`, `ing_partition`, `api_cursor`, `api_snapshot`, `api_page`, `api_event`, `api_occurrence`, `api_delivery`, lineage e `checkpoint_history` | Transizione condizionata, lease, posizioni, prove dei contributi, H del grant e testa U risultante nel checkpoint. | Identificativi, payload ed evidenze riservati, nessuna credenziale | Snapshot transazionale con calendario e journal. Verificare run, partizione, generazione, pagina assoluta, prova e testa U. Lasciare scadere le lease e acquisire nuove generazioni. |
| PostgreSQL `periodic_slot`, `api_time_zero`, `ing_schedule` e viste operative C6 | Outbox iniziale derivata da richiesta immutabile e checkpoint del primo run. H esito, completamento, ACK e riconciliazione sono distinti. Prossima scadenza dalla griglia. | Identità e riferimenti riservati, nessuna credenziale | Acquisire nel medesimo snapshot. Verificare l'esatta corrispondenza con il journal prima della consegna. A risposta persa ripresentare la stessa ricevuta. Nessun nuovo slot prima della riconciliazione. |
| Solo test, `periodic-assent-c8.json` | Coppia e decisioni sintetiche, ricevuta e impronte C8, insieme alle fixture di P e slot | Nessun segreto | Conservare con i test e verificare le impronte delle tre espansioni. Nessuna dipendenza runtime dall'handoff. |

### Pubblicazione CSV row-model v2

| Archivio o binding | Tipo e contenuto | Custodia e ripristino |
|---|---|---|
| `ouf.ingestion.mapping-bundle.csv-partition-key` | Chiave della partizione CSV, valore iniziale `part-0`. Il profilo richiede mapping bundle, controlli, IAM, activation ed execution abilitati. Le fonti assegnate alla verticale periodica seguono il loro profilo. | Usare lo stesso valore su tutte le repliche. Il preflight lo fissa nella riserva. Un cambio richiede riconciliazione. |
| `ouf.ingestion.mapping-bundle.csv-buffer-bytes` (`OUF_INGESTION_MAPPINGBUNDLE_CSVBUFFERBYTES`) | Byte dei file CSV tenuti aperti insieme in memoria fra una pagina e la successiva, valore iniziale 67108864 (64 MiB). Un file aperto si scarica e si verifica una volta sola per esecuzione. Con 0, o per un file più grande, si scarica di nuovo a ogni pagina. | Solo memoria del processo, nessun file temporaneo. Il file si chiude alla fine, per un errore, un ritiro, dopo dieci minuti senza letture e allo spegnimento. La ripresa parte dal cursore del journal. Dimensionare l’heap su questo valore più un file in lettura. |
| `ouf.ingestion.mapping-bundle.csv-admissions` (`OUF_INGESTION_MAPPINGBUNDLE_CSVADMISSIONS`) | Ammissioni CSV in parallelo in ogni replica, da 1 a 32, valore iniziale 4. Metà dei posti, almeno uno, va a quelle che hanno fallito l'ultima volta. Una fonte ne ha uno solo alla volta. | Solo memoria del processo. Ogni ammissione usa una connessione PostgreSQL per brevi letture e può leggere un vocabolario intero: alzare il valore insieme al pool e all'heap. |
| PostgreSQL V33, `periodic_reservation` | `csv_partition`, `csv_binding` con revisione del modello, revisione di configurazione e prova del file, `csv_activated_at` per terminare la selezione. Restano in vigore i blocchi V31 anche dopo scadenza. | Conservare riserve e conflitti insieme al journal. Non alimentare il calendario API. Il checksum viene dal riferimento nativo e viene verificato sul candidato. |
| `directory`, `authority-directory` | Un volume protetto condiviso dai worker con lock e sostituzione atomica. Il runtime deve poter scrivere anche nella directory delle prove. File `.control` per inbox, tentativi e richiesta, `.preflight`, `.grant`, `.json`, `.activation`, `.lot` e `.history` per esecuzione e ricevute. | Drenare i worker e acquisire insieme DB e volumi. Proteggere dati e decisioni. Ripristinare gli stessi UUID, scadenze, impronte, veti e budget. In caso di discordanza fermare la partizione e riconciliare. I token restano fuori dai volumi delle prove. |
| PostgreSQL V34, `periodic_reservation` | `csv_owner_hash` vincola la riserva al preflight confermato. Il CHECK fissa anche `stagingHash` in `csv_binding`. | Nessuna conversione automatica delle riserve V33. Ripetere il preflight identico per una riserva ancora priva di CHECK. Riconciliare quelle già verificate prima di riattivare. |
| `ouf.ingestion.mapping-bundle.csv-token-directory` (`OUF_INGESTION_MAPPINGBUNDLE_CSVTOKENDIRECTORY`, alias `OUF_INGESTION_MAPPING_BUNDLE_CSV_TOKEN_DIRECTORY`) | Directory assoluta RO aggiornabile, separata da `token-directory` del percorso API e dai volumi delle prove. Senza directory il percorso CSV dinamico è chiuso. | Un JWT SERVICE per scope esatto, senza claim `source_id`, riletto a ogni richiesta. Client autorizzato nel ruolo Ingestion dalla policy attiva del tenant di activation, mTLS e rinnovo governati. |
| `ouf.ingestion.mapping-bundle.exchange-gateway-url` (`OUF_INGESTION_MAPPINGBUNDLE_EXCHANGEGATEWAYURL`, alias `OUF_INGESTION_MAPPING_BUNDLE_EXCHANGE_GATEWAY_URL`) | Origine HTTPS di `gateway.rowModel.exchangeHost`, con host distinto dal Gateway interno. Obbligatoria per il profilo CSV. Solo la GET v2 delle conclusioni usa questa origine. | Senza origine la GET v2 è negata. Il feed resta sull'host interno. Le conclusioni storiche mantengono il binding originario. |
| `ouf.ingestion.lot-bulk.enabled` (`OUF_INGESTION_LOT_BULK_ENABLED`) | Consegna massiva dei file (`ouf.lot-bulk.v1`), valore iniziale `false`. | Accendere dopo UDP e Gateway, spegnere prima. I lotti già cominciati in gruppi finiscono in gruppi. |
| `ouf.ingestion.lot-bulk.max-rows`, `max-original-bytes`, `max-check-bytes` (`OUF_INGESTION_LOT_BULK_MAX_ROWS`, `_MAX_ORIGINAL_BYTES`, `_MAX_CHECK_BYTES`) | Righe ammesse al CHECK (100000, al massimo 1000000), byte del file (10485760, massimo del contratto) e byte del corpo del CHECK (16777216), che elenca ogni riga. Da spenta valgono 10000 righe e 2097152 byte. | Alzare insieme ai limiti di Onboarding e del Gateway. |
| `ouf.ingestion.lot-bulk.max-outcome-bytes` (`OUF_INGESTION_LOT_BULK_MAX_OUTCOME_BYTES`) | Byte dell'esito, valore iniziale 2097152. I valori diversi si elencano solo per le colonne con un elenco di codici. | Alzare solo dopo Gateway, UDP e Onboarding. Oltre il limite il lotto aspetta. |
| `ouf.ingestion.lot-bulk.group-elements`, `group-bytes`, `in-flight` (`OUF_INGESTION_LOT_BULK_GROUP_ELEMENTS`, `_GROUP_BYTES`, `_IN_FLIGHT`) | Elementi (1000, al massimo 5000) e byte (2097152, al massimo 8388608) di un gruppo, richieste insieme (4, al massimo 8). | Cambiarli non tocca i gruppi già annunciati. |
| `ouf.ingestion.lot-bulk.workers`, `max-open`, `request-seconds` (`OUF_INGESTION_LOT_BULK_WORKERS`, `_MAX_OPEN`, `_REQUEST_SECONDS`) | Conversioni in parallelo (0: un processore in meno di quelli visti, al massimo 8), lotti con il file in memoria (2), attesa di una risposta (40 s effettivi, valori da 1 a 60 s accettati per compatibilità). | Solo memoria del processo. |
| `ouf.ingestion.gateway.lot-groups-per-minute` | Gruppi al minuto, valore iniziale 600. Senza una scelta vale la quota dichiarata dal Gateway. | Non superare `gateway.rateLimits.lotBulk`. |

L'opzione resta in attesa di decisione umana. Occorrono la regola THS `csv-execution-v2` e la sua proiezione SDK aggiornata. La regola di bozza non concede l'esecuzione. Il Gateway autenticato imposta `X-OUF-Source-Binding: OWNER`. Un diniego prevale su ogni assenso. Non attivare il profilo prima della qualifica su PostgreSQL e della prova con i titolari.

I nomi dei file nella directory CSV sono gli scope OAuth.

- Per la preparazione servono `ouf.onboarding.lot-candidate.read`, `ouf.udp.lot.ingestion.head.read` e `ouf.onboarding.lot-grant.request`.
- Per le decisioni e i documenti servono `ouf.onboarding.ingestion-decision.read`, `ouf.authorization.ingestion-decision.read`, `ouf.onboarding.configuration.read` e `ouf.onboarding.mapping-evidence.read`.
- Per il contenuto serve `ouf.internal.object-storage.read`. Il grant mantiene la capability `ouf.object-storage.content.read`. La GET invia il solo parametro `ref` verificato sul lavoro locale.
- Per le consegne servono `datalake.write`, `udp.candidate.write`, `ouf.udp.lot-outcome.write` e `ouf.onboarding.lot-outcome.write`.

### Cambiare un client per i CSV con vincolo OWNER

Avviare UDP, Ingestion e Onboarding insieme nel laboratorio vuoto. Nel messaggio `MAPPING_READ` il terzo campo è
`UDP` o `INGESTION_RUNTIME`. Ogni ruolo continua la propria sequenza per la pubblicazione. Conservare le ricevute
e il client effettivo nell'audit. Non occorre elencare i vecchi client in configurazione.

1. Aggiungere il nuovo client allo stesso ruolo nella policy del tenant. Lasciare attivo il precedente durante il passaggio.
   Mantenere anche i permessi per le singole operazioni. Verificare che ogni replica abbia ricevuto la policy.
2. Aggiornare le credenziali e la configurazione del servizio. In Ingestion aggiornare i token per tutti gli scope
   della directory CSV e i riferimenti correnti `ingestion-reader`, `udp-reader` e `onboarding-client` interessati.
   Verificare issuer, audience e certificati. Lasciare invariati il preflight originale e il grant già emesso.
3. Leggere con il nuovo client dati già pubblicati e controllare una consegna. Spostare il traffico sulle nuove repliche,
   poi togliere il vecchio client dalla policy. Verificare che abbia perso l'accesso e che le righe siano ancora leggibili.
4. Se manca una risposta, cercare prima la ricevuta con lo stesso identificativo e la stessa impronta. Per le decisioni
   usare `/lookup`. Riutilizzare il numero solo dopo conferma dell'assenza. Per il grant Ingestion cerca la coppia
   salvata e, se manca, ripete la richiesta identica con la stessa chiave presso Onboarding, che la deduplica.
   Con HTTP 503 rispettare `Retry-After`. Un 403 di servizio lascia la consegna in attesa. La ripresa è automatica.

Ingestion cerca il permesso CSV `ouf.onboarding.configuration.read` sulla risorsa `published-configuration` per il ruolo
`ingestion`. Il client non può avere anche il ruolo `udp`. Per distinguere due lettori dello stesso ruolo riconosce l'ID
`csv-execution-v2:<UUID del tenant>:<ruolo>:<capacità>` e lo stesso ID con suffisso `:2`. Verificare questa convenzione
con chi pubblica la policy prima dell'attivazione.

**Se il client è compromesso**, revocarlo subito indicando da quando. Bloccarne il traffico anche al Gateway durante
la propagazione della policy. Ingestion verifica la copia attiva locale a ogni invio e sospende l'operazione se
l'aggiornamento fallisce. Una revoca esterna ancora in transito resta sconosciuta a Ingestion. Onboarding decide se
chiudere la fonte in base alla decorrenza della revoca e all'ultima sostituzione. Una fonte chiusa richiede una nuova approvazione.

### Continuità degli snapshot periodici

| Archivio o binding | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `ouf.ingestion.mapping-bundle.periodic-enabled`, `periodic-assignments`, `fetch-scope` e `ouf.ingestion.activation.enabled` | Interruttori booleani spenti per default, assegnazioni JSON per tenant e fonte e scope IAM. Restano necessari i controlli, IAM, execution e verticale. | Nessun segreto | Conservare il profilo versionato con i riferimenti alle identità. Ripartire spenti e verificare le assegnazioni e le autorità correnti su ogni replica. |
| Volume `directory`, file `.lot` e `.history` | Journal JSON con checksum, H del grant, scopeId, generazione assegnata, basePage assoluta, identificatore dello snapshot precedente, pagine e indici relativi, RAW, cursori, ACK e prova finale. Le esclusioni conservano gruppo, motivo, posizione e impronta dei byte originali. Il flag facoltativo `reconciliationRequired` sospende il lotto quando le prove di ripresa mancano o divergono. La storia contiene solo predecessori conclusi. | Contenuto riservato, nessuna credenziale di servizio | Drenare i worker e acquisire insieme volume, proiezione C4, storico e DB. Confrontare checksum, grant, slot, prova del predecessore e pagine prima di riprendere la stessa richiesta. Conservare il journal sospeso e i budget durante la riconciliazione. Se mancano dati o le copie divergono, bloccare e riconciliare senza rigenerare una base zero. |
| PostgreSQL `periodic_slot`, `ing_run`, `ing_partition`, `api_cursor`, `api_snapshot`, `api_snapshot_seen`, `api_page`, `api_event`, `api_delivery`, `api_occurrence`, `processing_attempt`, `ing_lineage` e `checkpoint_history` | Stato transazionale. Base, pagina finale assoluta, generazione snapshot e testa U nel checkpoint. Per ogni esclusione verificata la prova del checkpoint include pagina assoluta, indice, gruppo, motivo e impronta RAW. La pagina conserva la riga e avanza `next_index` senza eventi o consegne. Identità evento per generazione, sequenza di consegna nativa pari a pagina × 1024 + indice. | Payload, cursori e prove riservati, nessun token IAM | Nello stesso snapshot includere riserva, calendario, configurazione e tempo zero. Verificare epoch, binding, schema, ultima pagina confermata, prova del journal, esito e testa U. Lasciare scadere entrambe le lease prima del subentro. Conservare il riferimento iniziale, i budget e gli eventuali blocchi. |
