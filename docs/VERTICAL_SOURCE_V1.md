# Adattatore `vertical-source-v1` (task-61g)

Contratti: `ouf.delta-position.v1` rev. 2 e §14 (rev. 3), `ouf.source-api.v1` rev. 2 §2.2 e §5, `ouf.vertical-mock.v1` §4, `ouf.schema-notice.v1`. Questa prima parte copre la modalità `CURSOR` con cancellazioni `EXPLICIT` e il primo caricamento `CURSOR_FROM_START`. Snapshot, `WATERMARK` e assenze sono il task-61h.

## Bundle
- `extractionProfile.runtime.execution`: `acquisitionMode` `VERTICAL_SOURCE_V1`, `adapterId` `vertical-source-v1`, `adapterProfileRef` `adapter://vertical-source/1`, `readParameters.api` (`collection`, `schemaVersion`, `fieldsSha256`, `deltaMode`, `pageSize`). Una copia in `runtime.readParameters` deve essere identica.
- `extractionProfile.sync`: `mode` e `deltaModes` con `CURSOR`, `bootstrap` `CURSOR_FROM_START`, `retainedFrom` esplicitamente nullo, `deletions` `EXPLICIT`, `epoch`, `retention`, `maxLateness`, `pageSize`, `maxInFlightPages` (1–16, predefinito 4), `revisionFrom`, `reconcileEvery` nullo.
- Ogni altra combinazione si rifiuta all'attivazione con `ING_EXECUTION_PROFILE_INVALID`. Il predecessore rifiuta il bundle allo stesso modo, perché non conosce la modalità.

## Ciclo di uno slot
Al primo caricamento la pubblicazione attesta `retainedFrom: null`. Dopo la lettura della pagina senza token, prima di salvarla, il worker verifica la voce della collezione con `fetch COLLECTIONS`. Una compattazione intervenuta dopo la pubblicazione apre `POSITION_LOST`. Una nuova epoca apre `SOURCE_EPOCH_CHANGED`.

1. Lo scrittore unico prende la lease di (`tenant`, `sourceId`, `collection`) con una generazione nuova. Un secondo run trova la lease e rilascia lo slot.
2. Legge gli esiti UDP delle consegne in volo (`GET /api/internal/v1/handoffs/{handoffId}`). Con la pubblicazione originale ancora attiva, un `404 UDP_HANDOFF_NOT_FOUND` consente la riconsegna della prima busta. Un 404 generico ferma lo scope. Se il GET trova l’handoff, il lettore registra la presa in carico anche quando manca `outcome`. La posizione confermata avanza sul prefisso contiguo di pagine con tutti gli esiti definitivi compatibili. Un `CONFLICT` blocca il prefisso con `EVENT_CONFLICT`.
3. Con meno di `maxInFlightPages` pagine in volo chiede la pagina successiva dal `next` dell'ultima pagina. **La busta si valuta prima degli item**: `schemaVersion` e `fieldsSha256` diversi dal bundle aprono `SCHEMA_CHANGED`, la pagina non si salva e parte l'avviso idempotente. Gli slot successivi rileggono solo la prima pagina dalla posizione ferma (sola osservazione); il ritorno dello schema approvato o una pubblicazione nuova sbloccano, e l'avviso diventa `RESOLVED` alla conferma della prima pagina successiva.
4. Ogni item: `id` esatto (vuoto, oltre 256 caratteri o con controlli → quarantena bloccante), revisione, `itemSha256` (RFC 8785, uguale al `contentSha256` del mock). Stessa chiave e resa con la stessa impronta: occorrenza senza handoff nuovo (R2); impronta diversa: quarantena e `EVENT_CONFLICT` (R4). Altrimenti la pipeline canonica costruisce la busta RC3 con `handoffId` `api:` deterministico, `sourceRevision`, `observedAt` = `changedAt` e `apiObservation`; `DELETE` diventa `TOMBSTONE` senza payload. Busta, registro, occorrenza e consegna si scrivono nella stessa transazione.
5. Una pagina vuota si conferma appena il prefisso precedente è definitivo. Prima di un effetto Lake, il worker persiste il run proprietario dell’item. Quel run riconcilia la stessa chiave dopo un crash. Un altro slot può prendere una pagina salvata prima dell’inizio dell’item.

All’apertura dell’avviso il worker richiede i campi a `SCHEMA`. Li allega quando versione e impronta calcolata coincidono con la busta. Dalla proiezione approvata ricava i nomi mappati rimossi. Se i metadati cambiano durante la lettura, l’avviso conserva le impronte disponibili. Per il confronto completo di tipo, chiave e nullabilità servono i descrittori approvati. L’apertura ha un corpo persistito per ritentare una risposta persa anche dopo un aggiornamento.

Nell'`handoffId` la revisione è una stringa decimale: un numero JCS (binary64) confonderebbe revisioni oltre 2^53 (G1).

Dopo un cambio di pubblicazione, un `404 UDP_HANDOFF_NOT_FOUND` apre il blocco governato `API_DELIVERY_RECONCILIATION` solo se il contatore durevole dei tentativi è ancora zero e la ricevuta è assente. Un tentativo già registrato rende la consegna ambigua anche a lease scaduta. Il worker conserva la busta e la posizione e ripete solo il GET per lo stesso tenant, sorgente, run originale e handoff. Il backoff con jitter e il budget di 128 tentativi o 24 ore persistono al riavvio. All’esaurimento resta aperto un solo incidente e la ripresa richiede un nuovo budget HUMAN.

## Errori della fonte
| Risposta | Effetto |
|---|---|
| `410 SOURCE_CURSOR_EXPIRED` | `POSITION_LOST` (`SOURCE_EPOCH_CHANGED` con `reason: EPOCH_CHANGED` o epoca nuova). Mai un azzeramento. Un avviso di schema aperto riporta la posizione persa |
| Epoca della busta diversa | `SOURCE_EPOCH_CHANGED` |
| `429 SOURCE_RATE_LIMITED`, `503 SOURCE_UNAVAILABLE`, ogni 401, 403, 408, 425, 429 e 5xx non tipizzato (risponde il Gateway, non la fonte), risposta fuori contratto (`API_RESPONSE_INVALID`) | Incidente con `retry_at` persistito (`Retry-After` incluso) e budget di 128 letture o 24 ore che sopravvive ai run; poi `RETRY_EXHAUSTED`: il run va in pausa e una lettura all’ora riprova da sola, finché la pubblicazione è attiva |
| Rifiuto tipizzato della fonte: `SOURCE_CREDENTIAL_REJECTED`, `SOURCE_ADMISSION_DENIED`, `SOURCE_BINDING_NOT_ALLOWED`, `SOURCE_RESPONSE_TOO_LARGE` | Blocco durevole con il codice |

Il run che rileva un blocco terminale si mette in pausa con il codice. Gli slot successivi chiudono lasciando aperto l’incidente. Durante il blocco di schema continuano le letture degli esiti in volo e l’osservazione della prima pagina dalla posizione ferma. Le decisioni su conflitto e continuità della storia richiedono HUMAN.

## Scarico completo prima dei controlli (D-154, task-489)

Con `ouf.ingestion.vertical.copy.enabled=true` la fonte viene letta tutta e subito, poi lasciata libera. I controlli
cominciano solo a copia completa e lavorano sulla copia: durante i controlli la fonte non riceve richieste. Vale per
SNAPSHOT, CURSOR e WATERMARK. Spento (valore di serie), le letture native e i lotti non periodici elaborano ogni pagina
prima di chiedere la successiva. I lotti periodici leggono sempre tutto prima di preparare la prima riga, perché ritiri e
presenze si decidono sull'intera lettura: con il parametro spento manca solo il controllo preventivo dello spazio.

Stati di una copia (`ouf_ingestion.api_copy`, codice in `VerticalCopy`):

| Da | A | Quando |
|---|---|---|
| nessuna | `DOWNLOADING` | Niente della lettura precedente è in lavorazione e lo spazio basta. |
| `DOWNLOADING` | `DOWNLOADING` | Una pagina è arrivata, rispetta il contratto approvato ed è salvata. Dopo un arresto si riparte da qui. |
| `DOWNLOADING` | `COMPLETE` | È salvata l'ultima pagina e l'insieme è coerente: stesso snapshot, nessun oggetto o cursore ripetuto. |
| `COMPLETE` | `APPLIED` | L'ultima pagina è passata ai controlli. |
| `APPLIED` | `COMPLETE` | Una lettura per data interrotta ricomincia, dalla copia. |
| `DOWNLOADING`, `COMPLETE` | `ABANDONED` | Cursore scaduto (410) a metà, incoerenza, contratto o posizione cambiati, autorizzazione ritirata. Le pagine si cancellano subito. |
| `DOWNLOADING` | `ABANDONED` con motivo `SPACE` | La pagina entrerebbe da sola ma manca spazio condiviso. Chi non riesce a crescere cede la propria copia parziale e libera la prenotazione nella stessa transazione. |
| `DOWNLOADING` | `ABANDONED` con motivo `TOO_LARGE` | Il prefisso da solo supera `max-bytes`. Pagine e prenotazione sono liberate. Il problema è segnalato con `ING_API_COPY_TOO_LARGE`. |
| `ABANDONED` | nuova copia | Il lettore riparte dalla posizione confermata al prossimo tentativo autorizzato, con le condizioni di spazio descritte sotto. |
| `APPLIED` | pagine eliminate | Scadenza o pressione sullo spazio, una volta concluso l'uso. |

Il limite riguarda i byte dei corpi e delle prove. Prima di ogni avvio si prenota almeno `reserve-bytes`.
La decisione sullo spazio è serializzata nel database. Dopo `SPACE` il tentativo successivo prenota anche lo spazio
dell'ultima pagina richiesta, quindi aspetta localmente finché il prefisso noto non entra. Le pagine di una copia
in verifica restano protette. Nessuna copia parziale sposta il cursore.

Dopo `TOO_LARGE` resta il minimo richiesto in `reserved_bytes` sulla riga già liberata. La pulizia conserva questa
informazione anche oltre la scadenza. I tentativi automatici verificano localmente se il limite basta o sono cambiati
pubblicazione, contratto, dimensione della pagina o posizione di partenza. Solo allora riparte lo scarico. Un nuovo
processo o una nuova esecuzione non bastano. Senza una di queste variazioni non si può osservare un eventuale
ridimensionamento della fonte senza interrogarla.

- La copia contiene solo i campi del profilo approvato. L'impronta di ogni elemento è quella dell'originale.
- 410 a metà, snapshot cambiato o oggetti ripetuti: la copia si butta e lo scarico ricomincia da solo, ogni volta un po'
  più tardi. Un 410 sulla prima pagina riguarda la posizione già confermata e resta `POSITION_LOST`.
  Un lotto non riparte da una posizione: un 410 alla sua prima pagina è un'attesa.
- Una pagina non valida, la fonte assente o lo spazio insufficiente sono attese con ripresa automatica.
- Una nuova pubblicazione con lo stesso contratto e gli stessi campi usa la copia già scaricata. Per validare le
  pagine della copia si usa il limite salvato in `page_limit`, anche se la pubblicazione lo ha cambiato.
- Se l'ultima pagina contiene un identificativo duplicato nello snapshot, la transazione che lo rileva elimina anche
  le pagine. Un arresto lascia l'ultimo prefisso coerente oppure la copia già abbandonata.
- Scadenza: `copy.retention` dopo l'uso, mai mentre una pagina non è confermata o un avviso di schema è aperto. Se serve
  spazio, le copie già usate si cancellano prima, dalla più vecchia. Con la fonte disattivata si cancella tutto subito.
- I lotti (`LotRuntime`) seguono la stessa regola nel loro giornale: tutte le pagine, poi la prima preparazione. La scelta
  si fissa all'inizio del lotto; per i periodici vale sempre. Le righe del giornale non seguono `copy.retention`. Il
  ritiro o il veto registrato dai titolari porta la copia del lotto, o la lettura periodica senza copia, a `WITHDRAWN`.
  Sotto il blocco della partizione si pubblica lo stato senza
  righe, pagine, messaggi di consegna, valori distinti e cursore, conservando ricevute e avanzamento. Da questo stato
  si riscrive il giornale. Se la riscrittura si interrompe, il primo accesso la completa. Un 403 di servizio lascia
  i dati disponibili per la ripresa. Un lotto fermo, per errore o in attesa, non svolge operazioni: ogni
  `copy.withdrawal-ms` si guarda se il ritiro è registrato e lo si chiede ai titolari, uno per volta. Solo un ritiro
  accertato, o la fine del consenso (il titolare risponde `allowed=false`), toglie i dati, e nessun lavoro riparte. Se i titolari non rispondono si riprova. Un lotto finito conserva
  le righe. La pulizia riguarda il giornale corrente del lotto, non gli archivi o i sistemi a valle.
- Una pagina con lo stesso errore su tutte le righe si chiede una seconda volta dopo pochi secondi, anche con un avviso
  di guasto aperto. L'avviso resta visibile fino alla fine della lettura, ma non rallenta le pagine successive.
- `acquiredAt` di un lotto periodico è l'istante in cui comincia la lettura consegnata, salvato prima della richiesta e
  uguale su tutte le pagine. Si aggiorna se la lettura riparte da capo o se la prima pagina arriva dopo un'attesa. Una
  lettura ripresa a metà, o dopo un arresto del processo, lo conserva.
- Spegnere il parametro ferma le copie nuove; quelle cominciate finiscono. Prima di tornare a una versione precedente,
  spegnerlo e lasciare finire copie e lotti in corso. Il database impedisce alla versione precedente di prendere una fonte
  con pagine non confermate che esistono solo nella copia; per i lotti questa barriera non c'è.

## Accensione
`ouf.ingestion.vertical.enabled=true` (registro della configurazione) solo con UDP compatibile (task-61i) e con le rotte Gateway del workload dell'Ingestion per `fetch` (task-61f), lettura degli esiti e avviso di schema.

## D-080
V26 introduce le tabelle verticali. Il predecessore in esercizio ha schema V25. V30 esclude gli slot verticali dalla selezione V25 e mantiene in drenaggio run e partizioni con consegne verticali pendenti. `predecessor-return` verifica la ripresa della consegna e dello slot salvati dopo il ritorno. [Prova di ritorno](PREDECESSOR_RETURN.md)
