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
| Comando attivo | Aggiornamento SQL confermato | Attivazione SQL confermata per la stessa riserva, impronta, partizione e binding. |
| Comando attivo | Commit riuscito con risposta persa | Pausa se il guasto è temporaneo. Anche se la selezione SQL ora esclude la riserva, il lotto la identifica. Alla ripresa si riconcilia con lo stesso aggiornamento idempotente che conserva la prima data. |
| Attivazione SQL confermata | Token valido entro il termine | Completata. Si registra la prova legata a intento, richiesta e lotto. |
| In corso | Guasto temporaneo | In pausa fino a T tra due tentativi, secondo RetryPolicy, incluso Retry-After. A budget esaurito si richiede intervento. |
| In corso | Guasto permanente, ignoto o deriva | Richiede intervento. Nessuna ripresa automatica. |
| In corso | Riavvio o subentro | Prima della scadenza del token nessuna presa. Dopo la scadenza un solo nuovo token, stesso budget, riconciliazione dai fatti persistiti. Le risposte del vecchio token non avanzano lo stato. |
| In pausa fino a T | Polling, riavvio o subentro | Attesa invariata fino a T. Poi nuova presa entro il budget originale. |
| Richiede intervento | Polling, riavvio o subentro | Stato invariato, anche dopo un commit SQL. |
| Completata | Polling, riavvio o subentro | Solo il lotto corrispondente può acquisire un job. Restano tutti i controlli di autorità e revoca. |

Il tentativo dura al massimo 90 secondi nel budget di 128 tentativi e 24 ore.
Le attese avvengono senza lock e senza transazioni aperte. Se manca la
conferma della scrittura nel journal non si autorizza il lotto.
