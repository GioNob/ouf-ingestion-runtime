# Sprint 05 · Task 64 · Qualifica dei worker periodici

**Percorso chiuso.** In questa verifica locale mancano l'esecuzione Maven su PostgreSQL 17 e il ritorno sulle immagini. Nessuna autorizzazione di esercizio deriva dalle fixture. `ouf.ingestion.mapping-bundle.periodic-enabled` resta spento per default.

## Selezione Maven e oracolo per il task 67

Usare Java 21, cache Maven completa e DB di prova isolato con `OUF_ING_DB_URL`, `OUF_ING_DB_USER` e `OUF_ING_DB_PASSWORD`. La classe termina in `Test` ed entra nella selezione standard di Surefire, compreso il `clean verify` di `module-ci.yml`. L'assenza del DB deve fallire la prova. Conservare il report Surefire di `PeriodicWorkersPostgresTest.publicationRaceRestartsAndVeto` con un test riuscito e zero salti.

```sh
mvn -o -B -ntp "-Dtest=PeriodicWorkersPostgresTest" test
mvn -o -B -ntp test
python -B -m unittest discover -s tests -p test_lot_exchange.py -v
node --test src/test/js/lot-return-provenance.test.mjs
```

Le copie C8 in `src/test/resources` fissano preflight, richieste, grant, decisioni e ricevuta. Il test Python ricostruisce la catena. Il test Java genera una sorgente isolata, identità, scadenze e hash coerenti per ogni prova. Confrontare gli hash tra i partecipanti **della stessa corsa**. Lo script emette tre righe `PERIODIC_SLOT_EVIDENCE=` dopo il ritorno riuscito. In Maven la classe le emette dopo il controllo del veto.

| Dato atteso | Verifica |
|---|---|
| 3 slot, 3 run, 3 partizioni, 3 snapshot completi, 3 checkpoint | Sequenza e generazione 1–3, base uguale alla testa precedente, H di richiesta, comando, grant, esito e prova del checkpoint. Una sola promozione per lotto. |
| 6 pagine, 6 posizioni, 6 eventi radice, 12 RAW e 12 handoff distinti | Pagine assolute 1–6, indice 0, hash di pagina e riga, due contributi per riga con ricevuta ed esito definitivo. Ripetere la stessa chiave dopo la perdita dell'ACK. |
| 1 ricevuta iniziale | Due tentativi con corpo identico. Nessuno slot successivo prima della riconciliazione. Solo lo slot 1 espone `receiptHash`. |
| 0 nuovi usi dopo veto | Risposta positiva tardiva, riavvio e quarta scadenza con calendario sospeso. Verifiche separate con interruttore spento, profilo incompleto e permesso scaduto. |

MockMvc invia preflight, compatibilità e decisioni V62 ai controller `MappingApi` e `MappingControlApi`. Usa JWT SERVICE firmati localmente, validatori e convertitore IAM del modulo, policy SDK per sorgente e certificati X.509 sintetici. Per attore, client, fonte, scope, certificato, policy o chiave incoerenti il preflight deve dare 403 e lasciare zero riserve. A profilo spento o incompleto deve dare 404. Un CHECK respinto deve lasciare `checked_at` nullo. La prova in memoria non stabilisce una connessione TLS né verifica il cablaggio di rete del gateway.

Due istanze indipendenti di `ActivationLoop` e `MappingWorker` contendono lo stesso DB e journal. Dopo il rifiuto transitorio del concorrente, `liveLot` rilegge titolare, run, generazioni e validità delle due lease. I peer esterni sintetici conservano gli effetti in memoria. Gli arresti interrompono il flusso Java dopo claim, richiesta, scrittura del grant, handoff con uno o zero ACK locali, promozione, commit SQL e invio della ricevuta. Le istanze ricreate perdono lo stato privato. Resta da qualificare la perdita del processo o del nodo nel banco composto.

Per lo slot 1 il test interrompe il thread al ritorno della vera `LotJournal.publish` sul file `.grant`. Verifica i byte e il pin, lo stato SQL `PREFLIGHT` e l'assenza di `.json` e `.activation` anche durante la pausa. Alla ripresa verifica H del comando ricostruito e grant invariato. Le due chiamate con la stessa chiave derivano dall'arresto precedente sulla richiesta. Il riavvio dopo il grant non deve aggiungerne una terza.

Il test usa l'orologio controllabile del journal, retrodata il calendario prima del primo claim e forza la scadenza delle lease per generazione. Le altre scadenze SQL seguono il tempo del DB, con attese fuori transazione. La prova imposta temporaneamente a 128 il limite globale del DB di test e ripristina il valore precedente. Eseguire in serie. Il dispatcher v1 globale è escluso da questa classe per isolare le altre sorgenti della suite.

## D-080 · Ritorno sul medesimo DB popolato

Il predecessore è #72, revisione `05ec4f69a2b5f216e45b2dd1403c34d75da576c8`, schema V30. Nessuna nuova migrazione in questo task. Le aggiunte cumulative V31 dipendono da V1/V4, V7, V14/V21 e V28. V32 dipende da V1/V4, V14, V28 e V31. La prova usa anche la pressione V13 e i cursori V26–V30. Nessun downgrade SQL.

Eseguire `node scripts/test-lot-return.mjs` sul banco Linux isolato con `OUF_LOT_RETURN_FIXTURE=synthetic`, PostgreSQL 17 senza schema del modulo, psql, Docker locale e Maven offline. Il [registro D-065](CONFIGURATION_REGISTER.md) elenca connessione, rete, nomi, porte, immagini e volume temporaneo. Vietato il pull.

Usare gli artefatti governati delle due run CI di provenienza verificata. Passare i percorsi dei rispettivi `manifest.json` in `LOT_PREDECESSOR_MANIFEST` e `LOT_CANDIDATE_MANIFEST`, e le immagini già locali in `LOT_PREDECESSOR_IMAGE` e `LOT_CANDIDATE_IMAGE` mediante digest o ID completo `sha256:…`. Il banco confronta `reviewedSourceCommit` con la testa congelata di #72 e con la testa candidata. Per il candidato usa HEAD come testa predefinita. Se il checkout è il merge CI, impostare `LOT_CANDIDATE_REVIEWED_SOURCE_COMMIT` con la testa PR indipendente. L'albero del commit locale deve coincidere con `testedTree` del candidato. Usare un checkout pulito.

Per entrambe le immagini la label OCI `org.opencontainers.image.revision` e `imageRevisionLabel` devono corrispondere a `testedCommit`, che può differire dalla testa PR. Il banco verifica `imageId` locale, avvia per ID e ricontrolla ogni container. Il confronto presuppone che il coordinatore abbia autenticato gli artefatti CI.

1. #72 pubblica e completa un CSV v1. Il candidato migra lo stesso DB e completa un secondo CSV.
2. A container fermi Maven esegue separatamente `LotCheckpointPostgresTest` e la corsa periodica. Il vecchio test resta un controllo di compatibilità separato. Il nuovo parte dalla pubblicazione autorizzata senza inserimenti manuali di run o partizioni.
3. Dopo drenaggio e veto, il banco passa a #72 l'unione dei checksum statici e delle riserve V31, inclusa una pubblicazione solo osservata. Il journal candidato rimane isolato. Una pubblicazione disabilitata fuori riserva testimonia la discovery. Gli altri tre ingressi devono restare recintati.
4. #72 deve leggere lo storico, completare un nuovo CSV dopo 503 con la stessa chiave e lasciare invariati i dati periodici e il journal. Conservare i digest, le tre righe per slot e l'esito finale `D-080 V30 -> V32 -> #72`. Mancanza di prerequisiti, salti o prove incomplete mantengono chiuso il percorso. Il banco immagini resta separato dalla selezione Maven standard.

## D-082 · Consegna al coordinatore di sprint-03/pet-matrix

| ID | Selezione e prova da acquisire | Stato |
|---|---|---|
| PET-ingestion-016 / ING-P01 | Maven mirato sopra, journal e checkpoint dopo riavvio, H della richiesta invariato e tentativi conservati | PostgreSQL da eseguire |
| PET-ingestion-053 / ING-O08 | Stesso test, lease precedente respinta, ACK definitivo, riconciliazione dopo commit e arresto senza ACK. Script Node per retry v1 | Banco da eseguire |
| PET-ingestion-071 / E2E-10 | Tre righe per slot e ricevuta iniziale, confronto con gli owner nel banco composto del task 67, veto sul quarto accesso | Composizione aperta |

Nella correzione della review sono riusciti localmente i sette test Python e i test Node sui manifest sintetici. Maven assente, Java 8 sul PATH e banco immagini non predisposto. La compilazione Java 21, la corsa PostgreSQL 17, la suite standard e il ritorno D-080 restano da eseguire. Nessuna chiusura PET, esecuzione CI o di sito attestata.
