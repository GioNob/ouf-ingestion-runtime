> **Task 34**. Vedere [qualifica, profilo e limiti correnti](TASK34.md). Nessuna abilitazione sul sito.

# Ingestion · profilo negoziato per lotti

Stato di sviluppo al task 28. Tenere spento. La terna è `ouf.row-model.v2`, `ouf.mapping-bundle.v1`, `ouf.lot-outcome.v1`. I test simulano gli altri owner. D-129 e le pubblicazioni v1 conservano i percorsi esistenti.

## Ammissione

* `ouf.ingestion.mapping-bundle.enabled` vale false. La riserva locale `ouf.ingestion.mapping-bundle.publication-checksums` contiene i checksum nativi esatti separati da virgola e agisce anche a worker spento. Configurarla prima che una pubblicazione negoziata diventi rilevabile. La riserva impedisce l'ammissione storica per checksum, anche su schedule e snapshot preesistenti. Il riferimento bundle resta opaco.
* Servono i client Gateway di activation ed execution, IAM e per SCHEMA anche `ouf.ingestion.vertical.enabled`. Le rotte di servizio restano private. La pubblicazione e ATTESA_LOTTO da sole non aprono il run. Il worker accetta esclusivamente FULL_SNAPSHOT. Per il verticale richiede supporto SNAPSHOT, epoca, versione, digest dei campi, snapshot e posizione di ripresa coerenti.
* Conservare il preflight nativo. Il POST `/api/internal/v1/ingestion/mapping-compatibility` richiede `ouf.ingestion.mapping.check` e registra l'attestazione di I. Nessuna lettura ITEMS. All'attivazione si rileggono pubblicazione attiva e storica e mapping con `ouf.onboarding.configuration.read`. L'archivio integrale arriva da `GET /api/internal/v1/onboarding/mapping-evidence/resolve?bundleRef=…` con `ouf.onboarding.mapping-evidence.read`. I confronta candidato, checksum, H, schemi, proiezione ordinata, policy, pin, prove di assenso e attestazioni di I e UDP ancora valide. Una difformità blocca il lotto.
* Il POST `/api/internal/v1/ingestion/lot-distinct/resolve` richiede `ouf.ingestion.lot-distinct.read`, il grant di riesame per H(lotto) e tutti i campi necessari, inclusa la descrizione PAIR. Il journal risolve anche le prove archiviate. H copre i codici distinti ordinati UTF-16. Le frequenze riguardano le coppie. Un diniego o una prova incompleta impediscono il rilascio. Il controllo HUMAN della finalità e la scheda restano a O.
* L'ingresso richiede principal SERVICE IAM, client O ammesso, scope esatto, autorizzazione SDK sulla fonte e certificato del Gateway verificato dal contenitore. Per l'uscita il profilo usa il Gateway HTTPS configurato e il contesto TLS della JVM. Sulle nuove chiamate controlla il certificato locale effettivo della sessione con `ouf.ingestion.mapping-bundle.client-certificate-sha256`. Il Gateway deve esigere il certificato durante l'handshake. In `ouf.ingestion.mapping-bundle.token-directory` il gestore Client Credentials proietta un file per capability. Tenere separati da grant, log e journal. Restano da qualificare emissione, rotazione e catena TLS del sito, incluso il canale nativo di verifica dei pin.

## Interfacce di installazione proposte

Il raccordo specifica i campi del mapping e dell'esito. I seguenti dettagli di trasporto e distribuzione richiedono conferma fra owner prima di aprire il profilo.

* Onboarding costruisce il candidato `{publication,mapping,evidence}`. L'evidenza contiene esattamente i campi di `MappingPlan.Archive`, `thsApproval` e `nativeDecision`. Solo l'archivio finale aggiunge `attestations` con le ricevute di Ingestion e UDP. `evidenceHash` copre l'evidenza senza `attestations`. `candidateHash` copre il candidato originale, inclusi timestamp e metadati.
* `thsApproval` contiene `channel` uguale a `THS`, `decisionId`, `configurationHash` e `receiptRef`. La ricevuta `ths:row-model:<decisionId>` coincide con quella dell'evidenza, del modello e del mapping. Per CSV la decisione e l'impronta coincidono con quelle native. Per SCHEMA l'approvazione del modello è distinta e include anche `version`. `nativeDecision` contiene `decisionId`, `decision` uguale a `APPROVE`, `challengeId`, `onboardingVersionId`, `configRevision` e `configurationHash`.
* Al controllo preventivo `publication` contiene direttamente il documento nativo. Per riusare i controlli di checksum e profilo di `PublishedActivation.decode`, Ingestion costruisce in memoria una vista disabilitata con UUID nullo e sequenza 1. La vista serve solo alla validazione e resta fuori dall'impronta e dal journal. La policy coincide con `extractionProfile.runtime.execution.authorityPolicyRef` e `extractionProfile.runtime.udp.materialization.policyRef`. Si controllano anche lo schema, la configurazione e, se presente, `authorityProfile` con le sue regole.
* All'attivazione v2 Ingestion legge `bundle` come oggetto JSON o come stringa JSON da decodificare una volta. Richiede che pubblicazione attiva e storica coincidano e che la fonte sia abilitata. Ricalcola H su `{publication: bundle, mapping, evidence}` dopo aver tolto soltanto `evidence.attestations`. L'impronta deve coincidere con `candidateHash` del grant e con il riferimento dell'attestazione locale.
* Onboarding conserva `publication_id` separatamente dal candidato. Se il grant proietta `publicationId`, Ingestion ne richiede la corrispondenza e conserva l'eventuale vincolo preventivo. In assenza di tale dato, la prima associazione all'UUID dipende dalle due letture autenticate di Onboarding. Il journal registra atomicamente UUID, impronta, scadenza e riferimenti delle attestazioni. Un replay identico conserva il record. Un UUID diverso o un vecchio record di installazione privo di UUID blocca il riuso.
* `ouf.ingestion.mapping-bundle.authority-directory` è un volume protetto, in sola lettura per I. Gli owner devono proiettare atomicamente un documento `<hex di H(scope)>.json`. La fiducia dipende dalla custodia e autenticità di questa proiezione. Non c'è un produttore simulato nell'applicazione. `MappingAuthority` verifica scope, scadenza, pin e continuità. Le liste `events.ONBOARDING` ed `events.AUTHORIZATION` partono da 1 e contengono `eventId,tenant,sourceId,scope,sequence,version,effectiveAt,revoked`. Il journal conserva le impronte e il diniego. Una riscrittura o un buco impediscono l'accesso.
* Il documento lega `withdrawalSequence,scope,expiresAt,newPractice,policyVerified,historyVerified,reserved,generation,bundleHash,candidateHash,evidenceHash,attestationExpiresAt,onboardingClient,gatewayCertificateSha256`. La fase di esecuzione richiede anche `attestationRefs,udpInstalled,lot,capabilities,sourceCapability,lakeCapability,listChanges` e per il verticale `scopeId,snapshotGeneration`. Il riesame usa `reviewLots,reviewFields`. Gli esempi sintetici sono in `MappingExchange`.
* Il comando esplicito è `<hex di H(lot)>.activation` con `lot` identico a quello autorizzato e H del comando in `commandHash` del grant. Il primo numero di sequenza è 1. Un comando ripetuto trova il journal esistente. Per un rinnovo aggiungere `operation,renewal` e la corrispondente prova corrente `recovery` del proprietario, con attore HUMAN, CSRF, autorizzazione, operazione, rinnovo e scadenza. La THS esterna verifica l'utente. Il modulo non concede autonomamente un nuovo budget.
* La ricevuta RAW deve provare `durable,contentHash,objectRef,typeCode,state`, con riferimento `lake://<UUID>` e stato VERIFIED o COMPACTED. Confermare in particolare la disponibilità di tipo e stato sul canale nativo. Il solo ACK storico a tre campi lascia la preparazione bloccata.

## Persistenza e ripresa

Volume privato della singola installazione, directory assoluta preesistente `ouf.ingestion.mapping-bundle.directory`. Richiede custodia, lock esclusivo affidabile, sincronizzazione e sostituzione atomica sul medesimo filesystem. Non usare volumi effimeri o repliche indipendenti. Il limite locale `ouf.ingestion.mapping-bundle.max-partition-bytes` è 33554432 per documento. Ogni aggiornamento riscrive il documento. Prima dell'impiego qualificare dimensionamento, saturazione, retention, recovery del volume, accesso alle prove e costo su grandi lotti.

I registra prima la pagina autorizzata. CSV conserva una riga proiettata con i valori originali. API conserva i byte dell'item separati dalla vista properties. Ogni contributo usa lotOccurrence, lineage, chiave idempotente e RAW per tipo. L'identità dei figli senza chiave stabile deriva da H della riga, nodo, passo e indici. La costruzione delle relazioni e delle identità urbane compete a UDP.

I calcola l'esito alla chiusura e mantiene due consegne indipendenti. Il feed parte da 0. I verifica posizioni e identità, consulta separatamente le conclusioni dei conflitti e persiste prima la pagina, poi le decisioni, infine il cursore. Solo il prefisso contiguo con ACK e definitivi aggiorna il checkpoint di pagina `ouf.delta-position.v1` nel journal v2. Per il solo snapshot iniziale il job checkpoint riconcilia la ricevuta SQL e aggiorna la posizione nativa in transazione. Il profilo di retry usa RetryPolicy, con finestre di 128 tentativi e 24 ore. Una finestra esaurita lascia un avviso e le prove continuano ogni 15 minuti al massimo (vedi [attesa e chiusura](CSV_ADMISSION.md)). Il file di stato contiene RAW e identificativi protetti e non va pubblicato o registrato nei log.

## Consegna massiva dei file

Con `OUF_INGESTION_LOT_BULK_ENABLED=true` un file si consegna a UDP con il contratto
`ouf.lot-bulk.v1`: un originale, un esito, un annuncio e gruppi di elementi. Per
difetto è spenta. Si accende per ultima, dopo le rotte di UDP e del Gateway, e si
spegne per prima. La scelta si fa all'attivazione e resta scritta nel lotto
(`transport: BULK`): un lotto già cominciato finisce come è nato.

| Fase | Che cosa fa | Fatto che resta nel giornale |
|---|---|---|
| `VERIFY` | permessi, pubblicazione, versione approvata | versione, istante di acquisizione, prova del file |
| `ORIGINAL` | confronta tutte le righe e le chiavi con ciò che è stato approvato, poi invia il file intero a UDP | riferimento e impronta |
| `MEASURE` | converte tutte le righe, misura la qualità, compone i gruppi | riassunto dell'esito, impronta e righe di ogni gruppo |
| `UDP`, `ONBOARDING` | consegnano lo stesso esito ai due titolari | due ricevute |
| `MANIFEST` | annuncia originale, esito e gruppi | impronta dell'annuncio |
| `GROUPS` | invia i gruppi, alcuni insieme | una ricevuta per gruppo |
| `CLOSE` | rilegge autorizzazioni e testa di UDP | lotto concluso |

La fase seguente è sempre il primo fatto che manca. Tornare indietro vuol dire
togliere un fatto:

* gruppo o annuncio sconosciuto a UDP: si rimanda l'annuncio, poi i gruppi mancanti;
* 413 su un gruppo: lo si divide in due per righe intere e si riannuncia;
* originale o esito sconosciuto a UDP: si rimanda quello, poi l'annuncio;
* lotto già chiuso in UDP: decide la testa. Se è questo lotto, è concluso.

UDP conserva l'originale. Per questo il confronto viene prima dell'invio: se le chiavi del file non danno
le righe approvate non esce niente, come nella consegna singola. Il lotto aspetta con motivo
`CSV_APPROVAL_MISMATCH`. Esauriti 128 tentativi o 24 ore si riprova ogni 900 secondi, anche se nel mezzo
un servizio risponde con un altro errore. Il ritmo riparte solo dopo un progresso o una nuova sessione autorizzata.

Il giornale non contiene righe né elementi. Accanto resta una copia del file approvato
(`<partizione>.source`), perché Onboarding non lo consegna più dopo aver ricevuto l'esito.
La copia si usa solo se ha l'impronta approvata e si cancella quando il lotto è concluso
o ritirato. Dopo un arresto i gruppi mancanti si ricompongono da lì: devono avere
l'impronta annunciata, altrimenti il lotto aspetta con motivo `CSV_APPROVAL_MISMATCH`. Ogni ripetizione
ha la stessa chiave e gli stessi byte.

Prima dell'annuncio e di ogni gruppo si interrogano i titolari, con una coppia di
decisioni valida al massimo 5 secondi, e ogni invio attraversa il lucchetto che vede
le revoche. Un ritiro fra due gruppi ferma i seguenti, e UDP non promuove un lotto
incompleto. Le ricevute dei gruppi già partiti si registrano comunque.

Errori 408, 425, 429, 5xx, risposte perse o illeggibili, 401 e 403 di servizio e rotte
spente sono attese con ripresa automatica. Ferma il lotto solo un rifiuto del contenuto.
Il campo `errorCode` del giornale porta il codice, mai un valore del file.

Restano sulla consegna singola i dati delle interfacce, i file oltre
`max-original-bytes` e quelli con un elenco locale da decidere in THS. Un file con più di
10.000 righe richiede la consegna massiva: senza, il lotto aspetta con motivo
`CONFIGURATION`.

L'esito conta i valori diversi di ogni colonna. In questo percorso li elenca
(`distribution`) solo per le colonne con un elenco di codici: per le altre l'array è vuoto,
mentre `distinct`, `observations`, `missing` e `coverage` restano esatti. UDP e Onboarding
devono accettare l'array vuoto. Oltre `max-outcome-bytes` il lotto aspetta con
`ING_LOT_OUTCOME_TOO_LARGE`. L'esito della consegna singola non cambia.

## Limiti della consegna singola

Un lotto consegnato un elemento per volta tiene righe e ricevute nel journal
(`max-partition-bytes`) ed elenca nell'esito i valori diversi di ogni colonna
(`max-outcome-bytes`). Prima della prima pagina, e quindi prima di ogni scrittura, il worker
calcola i due pesi se il file potrebbe superarli:

| Peso | Calcolo | Oltre il limite |
|---|---|---|
| Esito | Esatto, con la stessa misura della chiusura | Attesa `CONFIGURATION`, codice `ING_LOT_OUTCOME_TOO_LARGE` |
| Journal | Per difetto, così un file che ci sta non viene mai fermato | Attesa `CONFIGURATION`, codice `ING_LOT_JOURNAL_FULL` |

Se il journal si riempie lo stesso, il risultato che non ci sta non viene salvato e il lotto
aspetta con lo stesso motivo. Un margine di 64 KiB oltre il limite serve solo a registrare
l'attesa o una revoca. Alla ripresa gli effetti si ripetono con le stesse chiavi. In tutti i
casi basta alzare il limite. In alternativa, per i nuovi lotti, attivare la consegna a gruppi:
non tiene righe nel journal e non elenca i valori delle colonne senza codici.

## Ritmo del worker

Ogni passaggio serve una volta l'ammissione CSV, il lavoro periodico e i comandi.
Poi il worker alterna le partizioni, con una nuova presa durevole per ogni
operazione. Una partizione senza lavoro pronto o appena
sospesa esce dalla rotazione fino al prossimo passaggio. Il cursore di rotazione
resta in memoria. I token, le scadenze e i progressi restano nel journal.

Le proprietà sotto `ouf.ingestion.mapping-bundle` accettano valori positivi.
`max-ticks-per-poll` vale 16, sufficienti per otto blocchi CSV `prepare` e
`recheck` a regime. `max-work-ms` vale 5000 e limita il tempo dedicato alle
partizioni prima di tornare agli altri compiti anche se il Gateway è lento.
Il limite è cooperativo e usa il tempo monotono. Un giro già avviato mantiene
i propri timeout e può terminare oltre il limite. Quando il limite interrompe
una rotazione attiva, il trigger di Spring riparte subito dopo il completamento.
Anche dopo un errore di consegna può cercare subito altre righe. A rotazione
esaurita attende `poll-ms` (1000 ms). Ogni ripartenza rispetta le scadenze
nel journal e lascia spazio agli altri compiti dello scheduler.

### Blocchi di effetti

Le scritture RAW e le consegne a UDP avanzano a blocchi. Un blocco copre al
massimo 100 effetti avviati entro 5 secondi, con 8 richieste in volo. Si apre
dopo una sola verifica di decisioni, prove, pubblicazione attiva e riferimenti
Semantic. Il numero delle verifiche dipende quindi dai blocchi e dal tempo.

Un blocco ha tre stati. `OPEN` avvia gli effetti in ordine. `DRAINING` non ne
avvia altri e raccoglie le risposte di quelli partiti. `DONE` registra gli esiti
con una sola scrittura del giornale. Numero, età, guasto o interruzione portano
da `OPEN` a `DRAINING`. Il primo effetto parte sempre.

* Prima di ogni invio restano i controlli sotto il lucchetto del giornale su
  revoca, titolarità della presa e scadenza. Una revoca già ricevuta dal
  processo ferma il blocco all'effetto successivo.
* Una revoca visibile solo ai titolari ferma il carico alla verifica seguente. La
  coppia di decisioni vale al massimo 5 secondi, poi si rilegge. Nel caso
  peggiore gli ultimi avvii avvengono circa 12 secondi dopo la lettura: 5 di
  validità, 5 di blocco e fino a 2 di attesa nella corsia.
* Dopo un blocco con ricevute CSV il job `recheck` rilegge i titolari prima di far
  avanzare il prefisso. La promozione del lotto resta una verifica separata.
* Un guasto RAW salva gli oggetti precedenti e ferma il blocco. L'oggetto guasto è
  il primo del blocco seguente e viene ritentato da solo, dopo l'attesa prevista.
* Ogni consegna conserva chiave, tentativi, attesa ed esito propri. Quelle non
  partite tornano allo stato precedente, senza consumare tentativi.
* Con la corsia esaurita il lavoratore non prende l'operazione e non interroga i
  titolari.
* Dopo un arresto a metà blocco la presa scade e il blocco si ripete con le stesse
  chiavi e gli stessi contenuti.

### Lotti periodici oltre le 24 ore

Via periodica spenta. Onboarding rinnova PREFLIGHT e CHECK anche senza un lotto
in corso. Il CHECK sullo stesso candidato conserva le prove precedenti. Per
preparare lo slot si controllano la pubblicazione, il candidato e i riferimenti
dei due consumatori già installati. La validità viene dal CHECK corrente.
Il grant può avere una durata più breve di P, con
`expiresAt ≤ attestationExpiresAt ≤ P.expiresAt`.

- Se il grant è fissato, alla scadenza Ingestion domanda le decisioni prima di
  leggere lo slot. Se si è persa la risposta alla POST e manca l'archivio, serve
  il rinnovo autonomo di Onboarding. Quando lo slot torna disponibile Ingestion
  ripete il corpo canonico salvato e la stessa `Idempotency-Key`. Onboarding
  deve restituire l'originale anche in caso di rifiuto successivo. Il 403 di
  servizio e il 503 lasciano la richiesta in attesa. Il 409 la chiude.
- `CONFIRM_THEN_PIN` verifica il grant ancora valido con entrambi i titolari.
  `PIN_THEN_RENEW` controlla il grant scaduto, il predecessore e il prefisso
  esatto degli eventi. Conserva nel giornale le impronte della richiesta e del
  grant e scrive l'archivio `.grant` prima delle GET. Una caduta tra queste
  scritture consente solo la ripetizione della stessa coppia. L'archivio da
  solo non abilita la lettura, la consegna o il comando di attivazione.
- Gli eventi PUBLISH e MAPPING_READ per INGESTION_RUNTIME devono arrivare anche
  ai rinnovi, prima del nuovo grant. La storia del grant scaduto può essere
  un prefisso. Restano vincolanti la continuità, le versioni crescenti, i
  ritiri e le decisioni negative dell'intera storia.
- Dopo la scadenza solo due decisioni fresche sullo stesso grant, con
  `consentExpiresAt` anche nullo, permettono di proseguire. Il limite rinnovato
  vive solo in memoria. Un rifiuto, un ritiro o la fine del consenso chiudono
  il lavoro. La chiusura non abilita nuovi accessi.

#### Rotazione del Gateway

La vista `periodic_preflight_state` distingue tre stati per H(P).

| Stato | Uso |
| --- | --- |
| `VERIFYING` | La nuova P attende il CHECK e la verifica della pubblicazione installata. |
| `CURRENT` | Il lavoratore può chiedere le decisioni sul lotto ed eseguire gli effetti autorizzati. |
| `PREVIOUS` | La risposta al duplicato e il riconoscimento del grant conservano le impronte originali. |

Il rinnovo anticipato delle rotte estende la validità. La rotazione usa il
certificato installato sia sulla connessione sia nella nuova P. Mandato,
fonte e candidato restano identici. La sostituzione archivia la P selezionata,
invalida le lease e mette la nuova P in `VERIFYING` nella stessa transazione.
Tentativi, attese e posizione del lotto restano invariati. Ogni ripetizione
storica riceve la conferma sulla connessione corrente senza cambiare stato.

Prima della POST si registra H(request) sulla generazione verificata. Anche
dopo una risposta persa, solo la storia della stessa richiesta può identificare
il certificato del grant. Ogni tentativo resta vincolato a H(P) corrente.
Al cambio servono due nuove decisioni su H(grant). Le chiavi delle scritture,
delle consegne e delle ricevute restano quelle del lotto originale.

`PeriodicContinuityTest` legge i due rinnovi di Onboarding, comprese le buste
V62 e le ricevute recuperate. `PeriodicWorkersPostgresTest` esercita le
transizioni con PostgreSQL, due repliche e titolari sintetici.

### Frequenza delle verifiche

Onboarding e Authorization confermano in parallelo l'impronta dello stesso
mandato. Ogni attivazione, blocco di scritture RAW, blocco di consegne a UDP e
invio di esito richiede una coppia letta dopo l'effetto precedente. Un rifiuto esplicito
di uno dei titolari prevale sempre. Per gli altri errori vale l'ordine
sequenziale Onboarding, poi Authorization. Gli errori di lettura e formato
precedono quelli rinviati dal controllo del rinnovo. Un 403 di Onboarding
resta ritentabile anche se Authorization restituisce una sequenza nulla.
Al rinnovo ogni risposta valida restringe il limite nel giornale prima del
controllo di scadenza, anche se la seconda GET fallisce o nel frattempo
scadono decisione e consenso. Due risposte successive senza limite non
riaprono il consenso scaduto. Per procedere servono entrambi gli assensi.

Le letture e i controlli dei singoli permessi usano la coppia ancora valida
fino al prossimo effetto. Dopo una ricevuta CSV il job `recheck` legge la
nuova coppia. Il consenso vale per un solo effetto o blocco, entro la validità
ricevuta e comunque entro 5 secondi, per lo stesso mandato e la testa del giornale osservata. Qualunque lavoratore
dello stesso processo che condivide l'installazione può prelevarlo una sola
volta. Il trasferimento lo rimuove dal giro cedente e il prelievo dalla
cache è atomico. Un riavvio, una pausa per errore o un cambio della
testa richiedono una nuova lettura. Restano i controlli locali su revoca,
scadenza e titolarità della presa. Anche un invio con risposta 202 o senza
risposta richiede nuove decisioni prima di riprovare.

Il processo conserva in memoria fino a otto pubblicazioni con bundle e
prove e fino a 32 proiezioni locali vincolate alle impronte. Le verifiche
simultanee possono condividere la lettura di pubblicazione e mapping.
Ogni verifica rilegge il documento delle prove. La chiave comprende la sua
impronta completa, incluse tutte le attestazioni. Una modifica anche a
scadenza invariata richiede una nuova verifica. L'impronta contrattuale
del candidato resta invariata.
Il worker riusa la pubblicazione storica decodificata e le tuple preparate
per la stessa istanza di configurazione. Il registro può ritirare una
revisione anche se la tupla resta identica. La pubblicazione attiva e lo
stato dei riferimenti Semantic si controllano
a ogni verifica del piano. Le conferme del candidato restano quelle del
preflight e di CHECK.

Nel test CSV locale `CsvDispatchTest.callsPerBlock` un lotto con B blocchi di
scritture RAW e B di consegne richiede 2B + 5 coppie di decisioni e B + 3 letture
delle prove. Con 24 e con 40 righe si misurano 7 coppie e 4 letture, con 240 righe
11 coppie e 6 letture. Una coppia comprende una GET per titolare. I conteggi
riguardano il percorso senza interruzioni né ritentativi. `LotBlockTest` ripete
la misura con orologio simulato e le quote del Gateway fino a 10.000 oggetti.

### Frequenza dei tentativi

`attempts` conta i tentativi della finestra corrente di ogni operazione. I guasti
transitori e le sonde del feed senza progresso fanno crescere
`consecutiveFailures`. Un nuovo risultato persistito
azzera la serie. Ripetere le stesse letture, ruotare la sonda o ritrovare
lo stesso intento CSV conserva la serie. Un journal precedente mantiene
`due` e `notBefore`. Alla prima presa si usa il vecchio conteggio come stima
prudente perché lo storico non distingue i guasti dai progressi.
Con feed vuoto o conclusione ancora provvisoria l'attesa parte da 5 secondi e
cresce finché nulla avanza, perché una
cadenza fissa caricherebbe UDP senza motivo.

## Pagine dei gestionali e conclusioni di riga

Il primo salvataggio della pagina API conserva nel journal privato le posizioni in ordine, i byte di ogni elemento, le impronte e i conteggi. Un secondo passaggio autorizzato classifica la pagina già ricevuta. La copia completa mantiene il vincolo di completare il download prima delle scritture RAW. I log operativi e gli avvisi non includono i valori letti.

Se la fonte indica `itemCount`, `count` o `numberReturned`, il numero deve coincidere con la lunghezza di `items`. In assenza di questi campi fa fede la lunghezza dell'array. Una risposta illeggibile con dimensione ignota incrementa un contatore separato. Una discordanza o un errore identico su tutta la pagina, anche di una sola riga, fa ripetere la lettura. Se la pagina torna uguale e il lotto ha già righe utilizzabili, le sue righe vanno in quarantena e la lettura prosegue. Una pagina mista mantiene le posizioni inutilizzabili in quarantena.

Lo stesso oggetto può comparire più volte in una lettura. Vale la revisione più alta della fonte (`OLDER_OBJECT` per le altre). Righe uguali contano una volta (`DUPLICATE_OBJECT`). Valori diversi con la stessa revisione (`CONFLICTING_OBJECT`) e oggetti diversi con la stessa chiave (`DUPLICATE_KEY`) vanno tutti in quarantena, qualunque sia il loro ordine. In un lotto periodico le chiavi si confrontano a fine lettura, solo tra le righe rimaste valide: un oggetto ritirato o sostituito da una pagina successiva non ferma chi ha la sua stessa chiave. In un lotto non periodico senza copia completa le pagine precedenti sono già partite: la riga già inviata resta e quella nuova va in quarantena. Un ritiro esplicito ha una posizione distinta e richiede il profilo autorizzato, l'identità e le prove di ordinamento previste dal contratto. Le proprietà inutilizzabili non annullano il ritiro.

Il bilancio comprende concluse, escluse dal piano, in quarantena, pendenti e interrotte. Ogni riga pesa una volta anche se genera più consegne. Il riavvio di una copia ancora inutilizzata trasferisce le sue posizioni tra le interrotte. Restano il totale cumulato, l'impronta concatenata e il riepilogo dell'ultima interruzione. Il checkpoint controlla il bilancio e le prove UDP. Un conflitto pubblicato conta tra le quarantene, come una riga non applicata per un motivo diverso dalla revisione superata (`row_reason`). Una versione superata è conclusa. Entrambi hanno uno stato SQL distinto dal successo.

Nel contratto v1 le posizioni senza consegna devono bilanciare `represented` tramite `excluded`. Il prefisso `QUARANTINE_` distingue i motivi locali dalle esclusioni del piano. Ingestion non genera assenze nel periodico. Manca la lettura degli avvisi periodici `X-OUF-Lot-State` in Onboarding. La configurazione delle vie periodiche resta invariata.

L'esito di un lotto da API porta sempre `heldRows` (`ouf.held-rows.v1`): quante righe sono ferme, quante senza identificativo leggibile e le impronte degli oggetti che hanno una riga ferma e nessuna riga buona. Serve a UDP per non credere sparito un oggetto la cui riga oggi è sbagliata. L'impronta è lo SHA-256 della forma canonica di `[tenant, sourceId, typeCode, id]`. Gli elenchi contengono al massimo 10.000 impronte e non portano mai l'esito oltre il suo tetto: se non ci stanno, `complete` è `false` e UDP conserva tutti gli oggetti assenti. L'elenco si calcola una volta sola con l'esito e si ricalcola prima del checkpoint. Un ritiro ripetuto dalla fonte è una copia del primo (`DUPLICATE_OBJECT`) e non mette in dubbio l'oggetto. Le impronte stanno solo nell'esito: registri, avvisi e pagine riportano solo i conteggi. L'esito di un CSV non contiene `heldRows`.

Se una lettura intera non ha nessuna riga utilizzabile, anche per errori diversi, il lotto aspetta e rilegge.

`LotRowsTest` include interruzioni durante la ricezione e la classificazione. Con `-Dlot.benchmark=true` misura in memoria la ricezione e classificazione di 100.000 posizioni sintetiche. Restano da misurare journal, chiamate remote, database e tempi complessivi. `PeriodicWorkersPostgresTest` verifica il checkpoint con pagine miste e servizi esterni simulati.

## Prove storiche di ondata 2 e ritorno

`MappingActivation` esercita il controllo preventivo e l'attivazione CSV e SCHEMA con Gateway simulato. Copre entrambe le rappresentazioni di `bundle`, alterazione di un byte, JSON con contenuto residuo, variazione del mapping e dell'UUID, replay dopo riavvio e comportamento del decoder v1. I dinieghi verificati lasciano invariato il file di controllo. La risoluzione remota dei pin è simulata.

`MappingBundleTest` raccoglie `LotVectors`, `LotRecovery` e `MappingExchange`. Prove offline con Java 21, ECJ 3.38 e Jackson 2.16.1, con sostituti locali per dipendenze esterne fra cui Spring e il lettore managed. Le 51 impronte del pacchetto e i quattro esiti di riferimento sono stati verificati. La prova a orologio controllato copre ACK perso per tre ore, esaurimento a 25 ore, rinnovo limitato, riavvio, revoca durante la verifica e conflitto senza avanzamento. Il p99 di lettura e proiezione delle due righe sintetiche in memoria è 241200 ns su 1000 campioni dopo 200 iterazioni di riscaldamento. Sono esclusi preflight, journal, servizi, trasporto e qualità.

Restano da qualificare Maven e Spring, regressione v1 e D-129, integrazione IAM, proiezioni protette, Data Lake, interoperabilità con O e UDP, collegamento agli incidenti operativi, compatibilità del checkpoint con il verticale del sito e p99 end-to-end. Nessuna migrazione Flyway. Per il ritorno D-080 bloccare nuove attivazioni, drenare o isolare i lotti in corso, preservare journal e prove e impedire al predecessore di scoprire pubblicazioni v2 nel profilo di installazione. Il predecessore ignora la riserva locale. Non dichiarare compatibilità di rilascio senza la prova sul sito.

Durante una ripetizione offline su Windows il journal ha segnalato ING_LOT_STORE_UNAVAILABLE. Il file .pending conteneva la ricevuta, il .lot confermato conservava prefisso e cursore a zero. Causa non determinata. Tre ripetizioni successive sono passate. LotRecovery verifica anche la riapertura con un ACK integro nel solo .pending e il reinvio con chiave invariata. La prova non qualifica la continuità del filesystem di produzione.
