# Registro della configurazione di Ingestion

## Primo avvio con profilo `install`

Il generatore seleziona `install` in `SPRING_PROFILES_ACTIVE`. Proietta un solo URI assoluto
`file:` in `SPRING_CONFIG_ADDITIONAL_LOCATION`, senza `optional:`. Montare il file privato
in sola lettura. Il servizio verifica la leggibilità e l'assenza di accesso in scrittura
per il processo. La verifica del mount effettivo, della radice, dei permessi e di UID/GID
rimane in carico all'installatore. Il processo deve essere eseguito senza privilegi.

| Binding e contenuto | Responsabile e segreti | Cattura, ripristino e prova D-065 |
|---|---|---|
| File Spring privato ro con `spring.datasource.password` e `ouf.ingestion.activation.token-file` letterali. Entrambe le proprietà effettive devono provenire da quel file. | Custode e amministratore PostgreSQL. Contiene la password applicativa e il solo percorso del bearer. | Conservare nel profilo privato riferimenti, destinazioni e permessi. Escludere il file materializzato da Git, log e snapshot. Rimaterializzare dal custode, verificare origine, ruolo effettivo e accesso allo storico. Provare anche sovrascrittura e file scrivibile. |
| `OUF_ING_DB_URL` JDBC PostgreSQL con host, porta e database espliciti, senza credenziali. È ammessa soltanto la query facoltativa `sslmode=verify-full`. In `install` sono vietate la mappa `spring.datasource.hikari.data-source-properties` e tutte le sue voci. Esplicitare `OUF_ING_DB_USER` e `server.port` (anche `SERVER_PORT`). | Installatore e amministratore PostgreSQL. Nessun segreto. | Catturare i riferimenti a endpoint, DB e ruolo applicativo. Rigenerare dalla stessa revisione e confrontare identità SQL, schema e sonde sul listener. Provare il rifiuto di opzioni driver da ambiente e argomenti Spring. |
| `OUF_ING_IAM_ISSUER`, `OUF_ING_IAM_AUDIENCE`, `OUF_ING_GATEWAY_READ_ISSUER`, `OUF_ING_GATEWAY_READ_AUDIENCE`, `OUF_ING_GATEWAY_READ_WORKLOAD`. | Responsabili IAM e Gateway. Identificativi privati senza credenziali. | Conservare le due associazioni distinte nella proiezione privata. Ripristinare gli issuer HTTPS e le audience dal provider selezionato, gestito o preesistente. Verificare firma, claim, lettura autorizzata e dinieghi per identità diversa. |
| `OUF_ING_GATEWAY_READ_KEY_FILE` assoluto, ro, separato dal bearer e dal file Spring. | Gateway e custode. Chiave segreta di verifica delle ricevute. | Catturare solo riferimento custodito, versione e metadati del bind. Riallineare con il firmatario, rimontare e riavviare il verificatore. Riprovare una ricevuta valida e il caso senza chiave. |
| Policy locale SDK per le letture. I quattro valori effettivi devono provenire come letterali dal file Spring privato. `ouf.authorization.bundle-file` è il percorso assoluto del JSON leggibile e in sola lettura. `ouf.authorization.bundle-id`, `ouf.authorization.bundle-version` (intero positivo) e `ouf.authorization.bundle-sha256` (64 cifre esadecimali minuscole) identificano la versione autorizzata. | Responsabile autorizzazioni e custode. Grant e identità riservati, nessuna credenziale. | Registrare riferimento, versione, SHA-256 dei byte e permessi. Ripristinare la policy ancora autorizzata e verificare digest e validità dei grant. Provare il rifiuto di omissioni, sovrascritture e file assenti o scrivibili. Verificare lettura e dinieghi a entrambi gli avvii e il riferimento al run dopo il riavvio. Il bundle ACTIVE di Ingestion resta separato. |
| Parametri `ouf.ingestion.gateway.*` sotto elencati e flag di avvio. | Responsabile Ingestion. Nessun segreto. | Catturare valori tipizzati nel profilo. Riproiettare gli otto limiti del worker, tutti obbligatori. Se si configura il client sorgenti `gateway.base-url`, usare HTTP(S) senza credenziali, query o frammento, con HTTPS fra host. Esplicitare anche `connect-timeout-ms`, `request-timeout-ms` e `max-response-bytes` sotto lo stesso prefisso. Verificare attesa finita e assenza di worker. |

**Solo banco di test.** Il responsabile del banco configura `OUF_ING_DB_URL` e
`OUF_ING_DB_USER` su PostgreSQL 17 isolato. Per la sola preparazione può indicare
un ruolo distinto con `OUF_ING_TEST_ADMIN_USER` (altrimenti si usa `OUF_ING_DB_USER`).
`OUF_ING_TEST_ADMIN_FILE` indica il file privato con la password sintetica di quel ruolo.
Conservare solo i riferimenti e rigenerare il file a ogni esecuzione, fuori da Git e
dagli artefatti. Verificare il ripristino creando un database da `template0`, migrandolo
con Flyway e riavviando il servizio con il ruolo applicativo sullo stesso database.
Il job `java21-postgresql17` genera credenziali distinte per amministrazione e regressioni
e rimuove il file temporaneo all'uscita dallo step Maven.

Il custode del workload gestisce il bearer descritto nella tabella seguente. Il percorso
è obbligatorio nel file privato anche a worker spenti. La mancanza del bearer impedisce la
chiamata uscente. La lettura entrante usa la chiave Gateway e le decisioni locali di
autorizzazione. L'origine `ouf.ingestion.activation.gateway-url` e il tenant
`ouf.ingestion.activation.tenant-id` provengono dal profilo per l'eventuale attivazione.
Il servizio non deduce il provider dall'issuer né richiede coabitazione fra Gateway e MCP.

**Migrazione (23).** Prima dello sblocco usare il ruolo di migrazione con le risorse
Flyway dell'immagine approvata su PostgreSQL 17 UTF-8. Registrare per `ouf_ingestion`
versioni, checksum ed esiti dello storico nativo, incluse le discontinuità previste.
Il ruolo applicativo necessita di USAGE sullo schema, SELECT sullo storico e dei
permessi sulle risorse operative, inclusi i trigger. Non assegnargli DDL o scrittura
sullo storico. In `install` Flyway e l'inizializzazione SQL automatica sono disabilitati.
Verificare `/actuator/health/liveness` e `/actuator/health/readiness` separatamente.
Al primo avvio esigere `ingestionReadiness` UP con compatibilità `EXACT` nella ricevuta
privata. La compatibilità con versioni successive per il ritorno resta distinta.
Un processo pronto può avere zero run. Le sonde non attestano un run READY.

**Attivazione (27).** Il profilo rifiuta attivazione, esecuzione e i tre flag
`OUF_ING_VERTICAL_ENABLED`, `OUF_INGESTION_VERTICAL_SCHEMA_CHANGE_ENABLED` e
`OUF_ING_PROVENANCE_ROW_ENABLED` accesi. Per uscire da questa fase serve un profilo
approvato separato. Per la verticale verificare prima esiti definitivi UDP e tutte
le rotte elencate sotto per lo specifico workload. Per ROW serve anche la ricevuta
D-080. Nessuna sonda sostituisce un bundle ACTIVE e l'autorità di attivazione.

**Prova prevista.** `IngestionEmptyStartTest` usa file temporanei sintetici e due
contesti sullo stesso DB isolato. Il supporto richiede un cluster di test con privilegi
per creare database e ruoli. Solo in locale l'assenza di URL, utente o percorso del
file amministrativo consente di saltare la prova PostgreSQL. Un file indicato ma
illeggibile o vuoto è un errore. In CI la configurazione è obbligatoria e dopo
`clean verify` il job verifica nel report Surefire l'esecuzione di
`emptyPostgresThenRestartWithPendingDelivery` e l'assenza di skip nell'intera classe.
Controllare nuovamente i bind dopo rimaterializzazione e ripetere sul banco la prova
di ripristino con custodia, discovery IAM e Gateway effettivi. Nessun nuovo archivio
persistente. Storico, checkpoint e outbox rimangono nel backup PostgreSQL coerente.

## Risorse operative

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
