# Ammissione CSV

Il controllo `["csv-admission", scope]` di LotJournal è l'unico stato
di ammissione. Il comando conserva richiesta, base e UUID, il lotto conserva
il grant e PostgreSQL la conferma di attivazione. Nessuno dei tre, da solo,
abilita un job. La tabella si applica sotto il lock del controllo, per token.

| Stato | Evento | Transizione durevole |
|---|---|---|
| Riserva trovata | Selezione SQL o recupero dal lotto | Prima della lettura si registra un tentativo con token e scadenza, anche se PostgreSQL diventa indisponibile. |
| Riserva trovata | Lettura valida | Riserva letta. Si controllano identità e prova del titolare. |
| Riserva letta | Pubblicazione ancora assente | Si libera la presa senza addebitare la normale attesa. Si conservano gli eventuali guasti precedenti. Una pubblicazione già associata non può sparire. |
| Riserva letta | PUBLISH presente | Si fissa l'intento. Si crea una sola richiesta o si riconcilia la precedente. Dopo proiezione, registrazione del lotto e ACTIVE si passa a comando attivo. |
| Riserva letta | Richiesta salvata la prima volta | Il comando è durevole. Le attese già fatte per il passo precedente non pesano su quello che segue. |
| Comando attivo | Aggiornamento SQL confermato | Attivazione SQL confermata per la stessa riserva, impronta, partizione e binding. |
| Comando attivo | Commit riuscito con risposta persa | Pausa se il guasto è temporaneo. Anche se la selezione SQL ora esclude la riserva, il lotto la identifica. Alla ripresa si riconcilia con lo stesso aggiornamento idempotente che conserva la prima data. |
| Attivazione SQL confermata | Token valido entro il termine | Completata. Si registra la prova legata a intento, richiesta e lotto. |
| In corso | Guasto temporaneo | In pausa fino a T tra due tentativi, secondo RetryPolicy, incluso Retry-After. A budget esaurito si apre una nuova finestra e resta l'avviso `alert: EXHAUSTED`. |
| In corso o in pausa | Prova tecnica scaduta (al massimo 24 ore) | In attesa. La riserva esce dall'elenco e torna quando Onboarding rinnova la prova e il CHECK passa. Il tempo da solo non chiude nulla. |
| In corso | Rifiuto, ritiro, fine del consenso decisa dai titolari o dati non validi | Chiusa (`INTERVENTION_REQUIRED`) con `reason`. Nessuna ripresa automatica. |
| In corso | Riavvio o subentro | Prima della scadenza del token nessuna presa. Dopo la scadenza un solo nuovo token, stesso budget, riconciliazione dai fatti persistiti. Le risposte del vecchio token non avanzano lo stato. |
| In pausa fino a T | Polling, riavvio o subentro | Attesa invariata fino a T. Poi nuova presa. |
| Chiusa con `reason` | Polling, riavvio o subentro | Stato invariato, anche dopo un commit SQL. |
| Chiusa senza `reason` | Polling | Fermo della versione precedente: si riapre una volta e si rivaluta. |
| Completata | Polling, riavvio o subentro | Solo il lotto corrispondente può acquisire un job. Restano tutti i controlli di autorità e revoca. |

Il tentativo dura al massimo 90 secondi. La finestra di 128 tentativi e 24 ore
non chiude: dopo di essa si riprova ogni 15 minuti al massimo.
Le attese avvengono senza lock e senza transazioni aperte. Se manca la
conferma della scrittura nel journal non si autorizza il lotto.

### Rinnovo oltre le 24 ore

La prova iniziale dura al massimo 24 ore, il file approvato no. Onboarding ripete PREFLIGHT
e CHECK con lo stesso mandato e una scadenza più lontana.

- La prima prova resta l'identità del file: impronta, proiezione e comando non cambiano. La
  nuova dà solo tempo (`csv_renewal_until`), e vale prima e dopo il grant.
- Un grant già emesso si usa anche se è scaduto mentre il file aspettava: fissa il lotto, e
  l'autorizzazione a lavorare viene solo dalle due decisioni attuali dei titolari.
- Gli eventi arrivati con il rinnovo possono essere più di quelli scritti nel grant. Quelli
  del grant devono essere i primi, nello stesso ordine.
- Un rifiuto, una revoca o la fine del consenso chiudono come prima, in ogni momento.

## Quale ammissione parte, e quando

`CsvAdmissions` sceglie, `CsvAdmission` decide. La scelta sta solo in memoria: dopo
un riavvio si ricostruisce dal database e dal journal.

| Stato in memoria | Evento | Stato seguente |
|---|---|---|
| Nuova | Nessuna decisione dei titolari nell'inbox | Silenziosa, finché l'inbox non cambia |
| Nuova | Pausa, o presa di un'altra replica | A riposo fino alla sua ora |
| Nuova | Pronta | In coda |
| Silenziosa, a riposo | Inbox cambiata, ora arrivata | Riesaminata come nuova |
| In coda | Un posto libero | In corso, poi a riposo o silenziosa |
| Silenziosa, a riposo, in coda | Non più riservata | Dimenticata |

- Ogni passata (`poll-ms`) legge l'elenco di tutte le riserve non ancora attivate, a
  pagine di 1000. Chi è silenziosa o a riposo non costa letture né chiamate: il numero di
  file in attesa non decide quanto aspetta un file pronto.
- Le ammissioni hanno thread propri (`csv-admissions`, per difetto 4). Un passo lungo di un
  lotto grande non le ferma, e un'ammissione lenta non ferma i lotti.
- La coda è in ordine di arrivo. Una fonte occupa un solo posto. Le ammissioni che hanno
  fallito l'ultima volta occupano al massimo metà dei posti.
- Se l'elenco non si può leggere non parte nessuna ammissione in coda: una riserva scaduta
  nel frattempo aspetterebbe il rinnovo occupando un posto. Fa eccezione quella di un lotto
  già nel journal, che non dipende dall'elenco.
- I thread dello stesso processo fanno la fila per un controllo del journal, al massimo 10
  secondi. Un'altra replica riceve come prima un guasto temporaneo.
- Allo spegnimento non ne partono altre. Quelle in corso hanno 10 secondi per finire.

## Decisioni che questa versione non sa leggere

L'API verifica identità e competenza prima di registrare una decisione. Se riconosce
la fonte ma non riesce a leggere la decisione, salva il messaggio e l'attesa insieme
e risponde 503. Il journal segue le stesse regole (`MappingWithdrawals.Inbox`).

| Stato | Evento | Diventa |
|---|---|---|
| Aperta | Decisione illeggibile della fonte | Tutte le mappature della fonte aspettano in `CONFIGURATION` |
| In attesa | Sì per un altro evento, anche successivo | Rimane in attesa |
| In attesa | Stesso evento leggibile | Vale la decisione ricevuta. Rimangono le eventuali altre attese |
| Qualsiasi | Ritiro o rifiuto leggibile per la mappatura | La mappatura è revocata anche nei turni periodici |

- La correzione deve conservare titolare, `eventId` e ogni dato riconoscibile fra tenant,
  fonte, mappatura, numero, tipo di evento e lettore. La forma precedente resta in
  `superseded`. Il lookup risponde `ABSENT` finché manca la correzione e continua
  a rispondere `ABSENT` per l'impronta illeggibile.
- Il registro riceve `ING_DECISION_UNREADABLE` prima che il journal confermi la
  segnalazione. Se il processo si interrompe, la lettura successiva può ripeterla.
- Se manca la fonte non si può dire chi fermare: resta l'avviso `ING_DECISION_SOURCE_UNKNOWN`
  e nessuna fonte si ferma.

Le riserve si leggono a blocchi di 1.000 anche se manca un solo risultato. Per
`ING_RESERVATION_UNREADABLE` il processo conserva un campione di 64 nomi al massimo.
Una lettura di lista illeggibile (`ING_CODELIST_READ_UNREADABLE`) riprova dopo 900 secondi.

## Attesa e chiusura di ammissioni, lotti e comandi

`LotFailure` è l'unica classificazione degli errori, `LotRetry` l'unica macchina
a stati: pronta, in corso, in attesa, chiusa, conclusa.

- **In attesa**, senza limite finché il mandato è valido: token assente, scaduto o
  di un altro ambito (`TOKEN`), 403 del servizio (`ACCESS`), certificati e TLS
  (`TLS`), rete (`NETWORK`), risposta non leggibile o errore del servizio
  (`SERVICE`), database (`DATABASE`), esito non ancora pronto (`PENDING`),
  installazione (`CONFIGURATION`), errore interno (`INTERNAL`).
- **Chiusa**: rifiuto esplicito `allowed:false`, ritiro o revoca (`REVOKED`), fine
  del mandato del lotto (`EXPIRED`), scarto deciso (`DISCARDED`), dati o contenuto
  non validi (`INVALID`). Un 401 o un 403 non prova mai una revoca.
- `CONFIGURATION` vale anche per i limiti dell'installazione: il registro degli errori riporta
  il codice, i byte richiesti e il limite. Alzato il limite, il lavoro riprende da solo.

Il controllo conserva `reason`, `since` (secondi) e `due`, il prossimo tentativo.
### Prime attese brevi

Chi risponde «non ancora» di solito è pronto in pochi secondi. Dopo il primo guasto
di questo tipo le attese sono 1, 2, 4 e 8 secondi, con una parte casuale fino alla
metà, al posto del primo gradino da 5. Poi la scala riprende da 15, 60, 300 e 900.

- Vale per ogni operazione di `LotRetry`: ammissione, lotto, consegna, comando.
- «Non ancora» è una risposta 5xx o 425, o il lotto precedente ancora in chiusura.
  Non lo sono 429, 504 e le richieste senza risposta: tengono occupato il servizio
  o chi aspetta, e restano sulla scala normale.
- `Retry-After` è sempre un minimo. Se supera 8 secondi decide solo la fonte.
- Le attese brevi non consumano i tentativi della finestra. Il contatore non scende
  sotto 1, così la ripetizione rilegge sempre prima la testa di UDP.
- Si concedono una volta sola (`earlyWaits`) e tornano solo dopo un progresso. In un
  guasto lungo ogni lotto fa al massimo tre o quattro richieste in più, nel primo minuto.

La ripetizione usa sempre la stessa chiave e, dal secondo tentativo, rilegge
prima la testa di UDP.

Un fermo senza `reason` viene dalla versione precedente. Si riapre da solo una
volta. Nessun effetto precede la decisione attuale dei due titolari, quindi un
rifiuto vero richiude il lotto. Una revoca esplicita non si riapre. La versione
precedente legge lo stesso journal e ignora i campi nuovi.

## Stato del lotto verso Onboarding

La lettura `GET /api/internal/v1/onboarding/ingestion-decision` porta
l'intestazione facoltativa `X-OUF-Lot-State`, un oggetto JSON ASCII:

```json
{"lotId":"...","nextAttemptAt":"2026-01-01T00:15:00Z","reason":"TOKEN","since":"2026-01-01T00:00:00Z","state":"WAITING"}
```

`state` vale `WAITING`, `RUNNING` (ripresa) o `CLOSED`. `lotId` manca prima della
creazione del lotto, `nextAttemptAt` è solo in `WAITING`, `reason` e `since`
mancano in `RUNNING`. Una chiusura `INVALID` si ripete con attesa crescente per
24 ore, perché dopo non ci sono altre letture. Le altre chiusure sono già fatti
di Onboarding. L'intestazione non autorizza nulla. Il Gateway deve lasciarla
passare e Onboarding deve leggerla: senza questi due passi resta senza effetto.
