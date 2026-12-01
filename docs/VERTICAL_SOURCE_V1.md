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
| `429 SOURCE_RATE_LIMITED`, `503 SOURCE_UNAVAILABLE`, 429/502/503/504 non tipizzati del Gateway | Incidente con `retry_at` persistito (`Retry-After` incluso) e budget di 128 letture o 24 ore che sopravvive ai run; poi `RETRY_EXHAUSTED` e rinnovo HUMAN del budget |
| `401`/`403`, `SOURCE_RESPONSE_TOO_LARGE`, `SOURCE_BINDING_NOT_ALLOWED` | Blocco durevole con il codice |

Il run che rileva un blocco terminale si mette in pausa con il codice. Gli slot successivi chiudono lasciando aperto l’incidente. Durante il blocco di schema continuano le letture degli esiti in volo e l’osservazione della prima pagina dalla posizione ferma. Le decisioni su conflitto e continuità della storia richiedono HUMAN.

## Accensione
`ouf.ingestion.vertical.enabled=true` (registro della configurazione) solo con UDP compatibile (task-61i) e con le rotte Gateway del workload dell'Ingestion per `fetch` (task-61f), lettura degli esiti e avviso di schema.

## D-080
V26 introduce le tabelle verticali. Il predecessore in esercizio ha schema V25. V30 esclude gli slot verticali dalla selezione V25 e mantiene in drenaggio run e partizioni con consegne verticali pendenti. `predecessor-return` verifica la ripresa della consegna e dello slot salvati dopo il ritorno. [Prova di ritorno](PREDECESSOR_RETURN.md)
