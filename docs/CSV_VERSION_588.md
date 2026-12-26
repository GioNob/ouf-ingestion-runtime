# Report sprint-05 / task-588 — Successione degli elenchi CSV

## Esito

`PARTIAL`. Implementazione e prove scritte. Restano da compilare ed eseguire le prove Java.

## Sintesi

L'interruttore `ouf.ingestion.mapping-bundle.csv-version-enabled` vale `false` per impostazione predefinita. Il percorso nuovo richiede una prenotazione CSV dinamica e l'asset di `ouf.csv-version.v1`. I controlli di accesso, LOCAL_KEY, collegamenti e vocabolari conservano i propri interruttori.

CHECK recupera da UDP le classificazioni in ordine di file. L'attivazione lega il confronto alla testa tecnica e al giornale della partizione. Entrambi i trasporti aspettano la promozione di COMPLETE. Onboarding classifica le righe ferme e UDP decide le identità pubbliche e gli oggetti conservati.

## Branch e commit

`sprint-05/task-588-versioni-ingestion` su `7d286f5`. Modifiche non committate. Nessuna migrazione, V43 libera. Il coordinatore può registrare queste evidenze dopo la verifica.

## File modificati

I nomi Java sono relativi al package Ingestion in `src/main/java` e, per i test, in `src/test/java`. I numeri indicano le zone di interesse.

| File e righe | Tipo | Descrizione |
|---|---|---|
| `CsvVersion.java` 1–237 | A | Schema, impronte, conteggi, gruppi e ruoli, chiavi tipizzate, rinomine simultanee |
| `CsvLists.java` 1–153 | A | Lettura a gruppi, tentativi e verifica dopo il riavvio |
| `CsvSuccession.java` 1–96 | A | Base tecnica, ricevute, prova di arresto e recupero |
| `src/main/resources/ouf.csv-version.v1.schema.json` 1–1130 | A | Schema congelato |
| `CsvPublication.java` 48–79, `CsvAdmission.java` 49–52, 100, 156, `LotNotice.java` 92–93 | M | Vincolo privato e segnalazione del confronto superato |
| `MappingApi.java` 76–100, 174–186, `PublicationGatewayClient.java` 71–74, 276–345 | M | CHECK ed errori della lettura privata |
| `MappingAuthority.java` 564–570, 617–626, 706–756, `MappingInstallation.java` 77–78, 123, 438–487, 648–655, 834–856 | M | Attestazione, installazione, conservazione e ricostruzione del candidato |
| `MappingWorker.java` 229, 344–389, 663–716, 743–744, `CsvLocalKey.java` 171–190, 257–261, 316 | M | Ripetizione dello stesso comando e verifica della consegna dal giornale |
| `LotJournal.java` 236–278, `LotRuntime.java` 145–168, 304–332, 756, 1347, `LotRetry.java` 62, 118, 142 | M | Archivio, attivazione, misure e ripresa |
| `LotBulkRuntime.java` 130, 175, 278, 365, `LotBulkFile.java` 60–63, `LotForecast.java` 70–71 | M | Misura e chiusura a gruppi, stima della via singola |
| `LotCells.java` 33–63, 126, `LotQuality.java` 186–239, 277–305, `ManagedTabularAdapter.java` 18–33, 177–179 | M | Righe escluse, popolazione delle chiavi e prova della grafia |
| `CsvDispatchTest.java` 85, 253, 1012–1018 | M | Simulazione della lettura privata |
| `CsvLotVersionTest.java` intero, `src/test/resources/csv-version/01-new.json` … `05-renamed.json` interi | A | Test e sottoinsiemi dei cinque vettori sintetici, con candidati integrali |

## Comandi eseguiti

| Controllo | Esito osservato |
|---|---|
| `git branch --show-current`, `git rev-parse --short HEAD`, `git diff --check` | Ramo e base attesi, nessun errore di spaziatura nel diff tracciato |
| `node verify.mjs` nella cartella del contratto | OK, 5 esempi, 74 mutazioni rifiutate, 13 impronte. Caso da 100.000 righe in 100 gruppi |
| Controllo locale Node sui JSON con assert, ordinamento delle chiavi e SHA-256 | Schema e cinque estratti uguali agli originali. Ricalcolati candidato, piano, elementi del gruppo, entrambe le liste, comando ed esito. Verificati pratica, pacchetto, sequenza, lotto precedente e impronta tecnica |
| `Get-Command java,javac,mvn` | Presente solo Java 8. Nessuna compilazione o suite Java eseguita |

**Rosso e verde.** Sulla base, per ispezione, `verifyAsset` richiede le due liste incorporate, le chiavi si confrontano separatamente per gruppo e l'archivio richiede sempre la sequenza successiva. Sono i tre casi di regressione principali. Nessun rosso o verde JUnit osservato. I risultati Node riguardano il contratto e le fixture.

Da eseguire con il wrapper di sprint e il worktree di Ingestion.

```bash
bash "$T" "$WORKTREE" t514-2d "-B -ntp test -Dtest=CsvLot*Test,LotBulk*Test,Periodic*Test"
bash "$T" "$WORKTREE" t514-2d
```

## Criteri di accettazione

- [x] Coerenza dei cinque esempi dal NEW alla rinomina verificata sui dati.
- [ ] Esecuzione di `CsvLotVersionTest` 25–147. Interruttore, confronto superato prima del permesso, comando, conteggi, modifiche del candidato e rinomina senza corrispondenza.
- [ ] Righe 148–275. Unicità e necessità tra gruppi, chiave ereditata, buco nelle liste, attesa prolungata, ripristino parziale, archivio interrotto, due ricevute e riuso dello stesso posto.
- [ ] Righe 276–367. Sequenze 1 e 2 con pacchetto e classe diversi, stesso tipo, perdita della risposta, riavvio a ogni ciclo, rifiuto e revoca. I servizi sono simulati. La classificazione ambigua è iniettata per verificare il consumatore.
- [ ] Righe 368–fine. Risposta tardiva, esaurimento per numero di tentativi, due rinnovi concorrenti con autorità simulata, posizione delle righe ferme e assenza di contributi.
- [ ] Regressioni periodiche di 566, trasporti, decisioni e prove complete. Nessuna modifica alla rotazione dei certificati, alla macchina periodica o a `MappingWithdrawals`.

## Decisioni prese

La prenotazione usa il JSON esistente `csv_binding`. Il documento CHECK contiene solo l'asset di rete. Il controllo locale del candidato conserva anche le liste verificate e le prove necessarie per ricostruire il candidato senza attestazioni. Le liste espanse servono alla lettura. `fileProof` rimane a tre campi. Non si aggiungono segreti.

Ogni gruppo ha un controllo persistente per candidato e numero, con token, scadenza, tentativi e attesa. Una risposta tardiva non può scrivere al posto di un altro tentativo. Si riusano i gruppi confermati rivalidandone i contenuti. La lettura avviene fuori dal blocco. Dopo 128 tentativi o 24 ore resta il segnale locale di esaurimento e si continua a 900 secondi, rispettando attese maggiori del servizio. Prevale D-155 sul testo precedente della scheda.

La richiesta registrata conserva lotto, esecuzione e base. Un controllo per fonte e tenant fissa partizione e origine. La testa usa lo scope nuovo e i riferimenti del predecessore. La prova tecnica è `H(["visible",outcomeHash])`. Si verifica nuovamente la testa prima dell'attivazione e si ricontrolla il predecessore sotto il blocco della partizione. Il confronto atomico finale con la testa remota rimane di UDP.

Un BLOCKED con entrambe le ricevute conserva una prova locale distinta dalla promozione. Per riusare il posto occorre ritrovare la stessa testa tecnica e, se presente, il predecessore promosso nell'archivio. Il tentativo fermato viene archiviato con il proprio lotto. Una risposta mancante o COMPLETE con la testa vecchia non libera il posto. La copia locale non sostituisce la custodia dell'originale.

## Domande aperte

Se UDP può chiudere definitivamente un COMPLETE senza promuoverlo, quale prova attribuita al lotto consente di liberare il posto? La sola permanenza della testa precedente lascia il risultato ambiguo. Per una base storica priva del piano versionato manca la prova di continuità. Non viene inventata una conversione.

## Note per il reviewer

| Misura in byte JSON compatto | Minimo | Massimo |
|---|---:|---:|
| Candidato | 16602 | 17345 |
| Gruppo di liste | 728 | 748 |
| Richiesta del lotto | 1056 | 1331 |
| Esito | 2145 | 2709 |

Il verificatore del contratto sul caso grande riporta gruppo massimo 436199 B, liste 209290 B, CHECK 16910 B e INSTALL 19454 B. Tempi del runtime, picco heap e capacità effettiva non misurati. Le pagine sono limitate a 1 MiB. Le due liste aggregate occupano memoria lineare nelle righe, oltre alle chiavi distinte. Su disco coesistono i gruppi, la copia aggregata e la storia. Il limite configurato del giornale si applica anche alla copia. Verificare spazio e tempi prima di aumentare i massimali.

UDP deve garantire la lettura `lists` con `udp.candidate.write`, il confronto completo, il legame al candidato, l'esito BLOCKED senza promozione e la testa tecnica. La proiezione delle liste non permette di ricalcolare `groupsHash` degli originali, gli effetti o `comparisonHash`. Onboarding e THS provano destinazione, generazione, conferme e rinomine. Gateway deve ammettere rotta, scope, dimensioni e codici. Verificare con Semantic e UDP la stessa popolazione per minimalità e duplicati.

Ancora da qualificare con servizi reali e PostgreSQL la concorrenza sulla testa, il ripristino coerente di volume e database, le ricevute parziali e discordanti, le interruzioni pluriorarie, la scadenza dei permessi e il rinnovo HUMAN. Restano da misurare isolamento tra fonti, saturazione, rientro graduale, custodia, occupazione ed età della quarantena, liveness e readiness. Il segnale persistente sul lavoro non dimostra correlazione degli incidenti tra dipendenze né consegna di allarmi. Nessun allarme reale inviato.
