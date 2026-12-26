# Sostituzione di un elenco CSV

Contratto `ouf.csv-version.v1`. Interruttore `ouf.ingestion.mapping-bundle.csv-version-enabled`, spento per impostazione
predefinita. Spento, un lotto versionato già iniziato resta com'è e riprende quando si riaccende.

## Percorso

1. **CHECK.** Ingestion legge da UDP, a gruppi, la classificazione di ogni riga e la confronta con le impronte
   dell'asset. Ogni gruppo confermato resta salvato: dopo un riavvio si chiedono solo quelli che mancano. Il salvataggio
   avviene sotto il controllo del ritiro della fonte.
2. **Ammissione.** La testa di UDP deve essere la base dichiarata. Il comando registrato conserva lotto, esecuzione e base,
   e ogni ripetizione invia lo stesso comando.
3. **Attivazione.** Sotto il blocco della partizione si ricontrollano base, predecessore, continuità del piano e conteggi:
   `riconosciuti − tornati + conservati + cessati` deve essere uguale agli oggetti rappresentati dalla base più quelli che
   essa conservava. Altrimenti `CSV_COUNTS`.
4. **Consegna e chiusura.** Come per gli altri CSV, singola o a gruppi. Il lotto finisce quando UDP lo ha promosso.

La chiave si giudica su tutto il file con la regola degli altri CSV (`contracts/ouf.csv-key.v1`), con due differenze.
Una chiave ereditata dalla versione precedente non deve dimostrare di nuovo che ogni colonna serve. Una riga
`!NODE_IDENTITY_AMBIGUOUS` è ferma per il confronto confermato da UDP: qui si verifica che la sola chiave la farebbe entrare.

## Attese e rifiuti

| Che cosa succede | Esito |
|---|---|
| 429, 5xx, errore di rete, corpo illeggibile, 403 senza motivo | Attesa. `Retry-After` valido rispettato senza tetto |
| Testa di UDP incompleta o di un altro ambito | Attesa, stesso comando |
| Conferma breve scaduta durante il CHECK | Nuova conferma, fino a tre volte, poi attesa. I gruppi salvati si riusano |
| Codice di rifiuto del contratto, con lo stato HTTP che gli corrisponde | Rifiuto con lo stesso codice |

Le risposte del CHECK hanno la forma `{status, code}`: `WAITING` per un'attesa, `REJECTED` per un rifiuto.
Dopo 128 tentativi o 24 ore si prova una volta ogni 900 secondi. In quel momento si apre un incidente
`ING_CSV_RETRY_EXHAUSTED` nel registro degli incidenti, uno per interruzione, che si chiude da solo alla ripresa.

## Un tentativo che si ferma

- **Primo avvio interrotto.** La testa di un registro vuoto si scrive prima del primo dato: un arresto in qualunque punto
  si riprende da solo. Una testa mancante con dati presenti resta invece un blocco, perché può essere una perdita.
- **Esito bloccato.** Con le due ricevute, il posto si libera se la testa di UDP non è cambiata.
- **Lotto ritirato, fermato o con elementi rifiutati.** Il posto si libera solo quando UDP dichiara chiuso il confronto di
  quel tentativo (`STALE`, `EXPIRED` o `BLOCKED`, con il suo riferimento). Ogni altra risposta lascia il posto occupato.
  Un confronto non applicato scade da solo in UDP dopo sette giorni.

La copia locale del file CSV appartiene al suo lotto: un lavoratore rimasto indietro non può salvare né cancellare quella
del lotto successivo.
