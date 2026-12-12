# Registro della configurazione di Ingestion

| Risorsa | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `ouf.ingestion.activation.token-file` | File montato con il bearer del workload usato per Gateway. Il percorso proviene dal profilo di installazione. | S? | Acquisire il riferimento al mount, il proprietario, i permessi e la configurazione del servizio emittente. Escludere il bearer da backup, log e snapshot. Al ripristino, ristabilire il mount e far emettere una credenziale fresca. |
| `ouf.ingestion.recovery.human-decision-window` | Parametro dell’installazione D-065. Durata ISO-8601 positiva, default `PT24H` (`OUF_ING_RECOVERY_HUMAN_DECISION_WINDOW`). Limita la finestra garantita per la decisione umana letta in `status` e `history`. | Nessuno. | Registrare il valore effettivo nel profilo dell’installazione e ripristinarlo con lo stesso profilo. |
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
| `lake-per-minute` | 60 | Ritmo massimo per processo delle scritture lake. |
| `handoff-per-minute` | 60 | Ritmo massimo per processo delle consegne handoff. |
| `references-per-minute` | 60 | Ritmo massimo per processo delle richieste di risoluzione GET e POST. |
| `other-retry-per-minute` | 60 | Ritmo di ripresa per le rotte Gateway senza dosatore dedicato. Senza header validi, l’intervallo di base è 60 secondi diviso per il ritmo. |
| `server-wait-max-seconds` | 86400 | Tetto in secondi dell’attesa indicata dal Gateway, incluso il jitter, e della finestra usata dal dosatore. Il backoff senza progresso e i budget durevoli si applicano separatamente. |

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
| `ouf_ingestion.api_event`, `api_delivery`, `api_schema_notice` | Registro degli eventi con la busta RC3 della prima ammissione (immutabile per trigger), esito UDP, corsia di trasporto con budget 128 tentativi o 24 ore, avvisi di schema versionati con apertura immutabile e riferimento al run produttore. | Nessuna credenziale. | Come sopra. |

I parametri dell'estrazione (`pageSize`, `maxInFlightPages`, `retention`, `maxLateness`, `epoch`, `bootstrap`, `deletions`) non sono configurazione del processo: vengono dal bundle approvato (`extractionProfile.sync`, `readParameters.api`).

Per `ouf.delta-position.v1` rev4, il profilo approvato della collezione sceglie `CURSOR`, `WATERMARK` o `SNAPSHOT`. `WATERMARK` richiede `maxLateness` e usa `lookback` di almeno `maxLateness + clockMargin` (margine predefinito `PT1M`). `massDeletionGuard` è una percentuale da 1 a 100 con predefinito 20. `reconcileEvery` abilita la riconciliazione a snapshot quando la fonte la offre. Per la continuità fra epoche, `epochContinuityRef` è il riferimento all'attestazione nel profilo approvato. La scelta di una nuova storia è distinta dalla conferma del manifest o dal nuovo bootstrap.

## Task 34 ? D-065 ? configurazione di prova v2

Tutte le chiavi nella tabella hanno prefisso `ouf.ingestion.mapping-bundle.` salvo quelle indicate per esteso. Il profilo rimane spento. Nessun identificativo del sito ? incluso negli esempi.

| Risorsa | Tipo e contenuto | Segreti | Cattura e ripristino |
|---|---|---|---|
| `enabled`, `ouf.ingestion.iam.enabled`, `ouf.ingestion.vertical.enabled` | Booleani, default false. Servono i primi due per il worker, tutti e tre per il verticale | No | Versionare lo stato per replica e riavviare spento. Controllare il profilo e la riserva prima del riarmo |
| `onboarding-decision-path`, `authorization-decision-path` | Due path interni distinti del Gateway, senza query o host | No | Profilo di installazione, ripristinare insieme al routing privato e verificare audience e scope contro ciascun producer |
| `withdrawal-client`, `gateway-certificate-sha256`, `client-certificate-sha256` | ID client SERVICE di Onboarding, pin SHA-256 del certificato Gateway in ingresso e del workload in uscita | No, nessuna chiave privata | Salvare profilo e riferimenti alla PKI. Ripristinare con truststore e identit? correnti. Verificare anche la rotazione e il diniego a pin vecchio |
| `token-directory` | Percorso assoluto di file di token per singolo scope, inclusi i due reader delle decisioni | Token segreti | Salvare solo percorso e riferimenti al gestore credenziali. Riottenere token dal workload issuer. Esclusi da immagini, log e backup del journal |
| `authority-directory` | Directory assoluta, sola lettura. Grant proposti per H(scope), comandi per H(lot), fileProof, lease e riferimenti HUMAN | Nessuna credenziale, dati autorizzativi riservati | Rigenerare atomicamente dalle autorit?. Riconvalidare le due decisioni attuali anche dopo restore |
| `directory`, `max-partition-bytes`, `poll-ms`, `publication-checksums` | Percorso assoluto del volume protetto, limite per documento in byte, intervallo ms, elenco checksum nativi riservati | No | Salvare nel profilo e ricontrollare spazio, filesystem, pin e assenza di scrittori alternativi |
| Volume `*.control`, `*.lot`, `*.history` | JSON con checksum. Controlli di ammissione e budget, H grant, storici separati per autorit?, ritiri V61 per fonte, dinieghi, pagine RAW, ricevute, feed, esiti e checkpoint | Nessuna credenziale, dati fonte e cursori sensibili | Fermare scrittori, cattura cifrata consistente col DB. Ripristinare con permessi originali, ignorare `.pending`, riconciliare grant, ritiri, lease e ricevute prima del riavvio. Mai ripartire con budget vuoti |
| `ouf_ingestion.checkpoint_history`, `api_cursor`, `api_page`, `api_snapshot`, `api_snapshot_base`, `api_snapshot_seen` | PostgreSQL gi? esistente. Ricevuta con H, lotHash, scopeId e pagina, snapshot iniziale e ripresa | Nessuna credenziale, dati fonte e posizioni riservati | Stesso backup transazionale di run, partizioni e schedule. Vincolare il restore al volume. Con prova mancante o divergente isolare lo scope |
| Parametri della sola suite `OUF_LOT_RETURN_FIXTURE`, `LOT_PREDECESSOR_IMAGE`, `LOT_CANDIDATE_IMAGE`, `LOT_TEST_NAME`, `LOT_TEST_PORT`, `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`, `OUF_ING_DB_*` | Opt-in sintetico, riferimenti immutabili, nome e porta di test, connessione DB | Password effimere | Conservare nel rapporto solo digest e profilo depurato, ricreare DB e credenziali di test per ogni prova. Seed e percorso output di LotLoad sono argomenti locali senza segreti |
