# Prove delle chiavi CSV

Ogni risposta alla richiesta di prove contiene esattamente cinque campi.
Esempio per le ultime due righe di un file di tre righe, con la terza indicata come «non è un dato».

```json
{
  "profileHash": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "offset": 1,
  "columns": {"G": ["A", "B"], "X": ["2", "3"], "Y": ["a", "b"]},
  "notRecords": [2],
  "nextOffset": null
}
```

Il valore di `profileHash` nell'esempio è sintetico. Nel messaggio vale l'impronta della sorgente.
La richiesta autorizzata identifica pratica, analisi e versione. La pagina deriva dalla lettura
della revisione corrispondente. Anche le pagine conservate per la ripresa appartengono solo a quella revisione.

* `notRecords` è obbligatorio e vale `[]` in assenza di esclusioni della persona nella pagina.
  Contiene indici interi assoluti da zero, in ordine crescente, senza duplicati.
  Ogni indice deve appartenere a `[offset, offset + lunghezza della colonna)`.
  Un campo mancante o un indice fuori regola invalida la pagina.
* Le colonne conservano tutte le celle. Allineamento, conteggi, frequenze, impronte, prove
  dei lettori e offset si verificano sul file intero. Il limite in byte comprende il nuovo campo.
* Dopo queste verifiche si ignorano gli indici raccolti prima di classificare le righe.
  Le righe indicate non contribuiscono a gruppi, righe ferme, conversioni dei dati,
  identità, minimalità, proprietari, destinazioni o tolleranza dei riferimenti mancanti.
  Le altre righe conservano il proprio indice. I gruppi esclusi dal piano e le copie
  identiche confermate non sono scelte «non è un dato».

## Vettori condivisi

Usare il piano indicato da `plan` in `vectors.json` e l'intestazione di `conventions.header`.
Le celle finali omesse sono nulle. `held` contiene le posizioni ferme, `issues` conserva
le segnalazioni anche se più passi producono lo stesso codice. `HELD` indica che tutte
le righe restano ferme. Il codice di ammissione di Onboarding è allora `NO_RECORD_GROUP`.
Il caso `technical-condition` richiede il controllo della chiave locale attivo.
Le prove riguardano il piano e le chiavi, senza dipendere da un catalogo installato.
