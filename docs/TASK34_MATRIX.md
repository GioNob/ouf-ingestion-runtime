| Caso | Atteso | Osservato Java | Scarto o rinvio |
|---|---|---|---|
| v1/array | VERIFICATO_SU_SCHEMA | rifiutato dal lettore v2 | 31/32, nessun bundle v2 |
| v2/array | VERIFICATO_SU_SCHEMA | nessun abbinamento con bundle attesa | 31/32, manca bundle proprio |
| v1/array-errore | DA_RIVEDERE | rifiutato dal lettore v2 | 31/32, nessun bundle v2 |
| v2/array-errore | DA_RIVEDERE | nessun abbinamento con bundle attesa | 31/32, manca bundle proprio |
| v1/attesa | VERIFICATO_SU_SCHEMA | rifiutato dal lettore v2 | 31/32, nessun bundle v2 |
| v2/attesa | 4 campi, attesa | 4 campi, attesa senza run | 0 sul mapping |
| v1/csv | PASS | rifiutato dal lettore v2 | 31/32, nessun bundle v2 |
| v2/csv | PASS | nessun abbinamento con bundle attesa | 31/32, manca bundle proprio |
| v1/csv-errore | BLOCKED | rifiutato dal lettore v2 | 31/32, nessun bundle v2 |
| v2/csv-errore | BLOCKED | nessun abbinamento con bundle attesa | 31/32, manca bundle proprio |
| v1/esclusione | PASS | rifiutato dal lettore v2 | 31/32, nessun bundle v2 |
| v2/esclusione | 2 contributi da CSV | 2 con lineage e RAW INCLUDE | 0 sui valori |
| v1/prima | VERIFICATO_SU_SCHEMA | rifiutato dal lettore v2 | 31/32, nessun bundle v2 |
| v2/prima | VERIFICATO_SU_SCHEMA | nessun abbinamento con bundle attesa | 31/32, manca bundle proprio |
| v1/rettifica | VERIFICATO_SU_SCHEMA | rifiutato dal lettore v2 | 31/32, nessun bundle v2 |
| v2/rettifica | VERIFICATO_SU_SCHEMA | nessun abbinamento con bundle attesa | 31/32, manca bundle proprio |
| v2/decimali | 2 contributi da CSV | 2 con lineage e RAW INCLUDE | 12.50 in RAW, 12.5 canonico OUF |
| v2/liste | 2 contributi da CSV | 2 con lineage e RAW INCLUDE | LIST tecnica OUF, grafo a 35 |
| v2/esempi/attesa | modello fissato | identico al modello eseguito | 0 |
| v2/esempi/liste | modello fissato | identico al modello eseguito | 0 |
| v2/esempi/decimali | modello fissato | identico al modello eseguito | 0 |
| v1/no-accesso.json | enum | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/no-attesa.json | contains | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/no-catalogo.json | CATALOG_HASH | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/no-ciclo.json | NODE_CYCLE | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/no-conferma.json | STALE_APPROVAL | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/no-esclusione.json | not | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/no-osservazione.json | not | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/no-piano.json | STALE_BINDING | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/no-schema.json | SCHEMA_HASH | v1 respinto dal lettore v2 | validazione specifica a 31/32 |
| v1/esempi/array | lettura storica v1 | v1 respinto dal lettore v2 | 31/32 e regressione v1 |
| v1/esempi/attesa | lettura storica v1 | v1 respinto dal lettore v2 | 31/32 e regressione v1 |
| v1/esempi/csv | lettura storica v1 | v1 respinto dal lettore v2 | 31/32 e regressione v1 |
| v1/esempi/esclusione | lettura storica v1 | v1 respinto dal lettore v2 | 31/32 e regressione v1 |
| v1/esempi/prima | lettura storica v1 | v1 respinto dal lettore v2 | 31/32 e regressione v1 |
| v1/esempi/rettifica | lettura storica v1 | v1 respinto dal lettore v2 | 31/32 e regressione v1 |
| v2/no-ambigui.json | SCHEMA | modello respinto | codice specifico al validatore proprietario |
| v2/no-residui.json | SCHEMA | modello respinto | codice specifico al validatore proprietario |
| v2/no-v1.json | SCHEMA | modello respinto | codice specifico al validatore proprietario |
| v2/no-lettore.json | SCHEMA | modello respinto | codice specifico al validatore proprietario |
| v2/no-mix.json | SCHEMA | modello respinto | codice specifico al validatore proprietario |
| v2/no-dipendenza.json | LIST_DEPENDENCY | modello respinto | codice specifico al validatore proprietario |
| v2/no-ambito.json | LIST_ATTESTATION | modello respinto | codice specifico al validatore proprietario |
| v2/no-copertura.json | CODELIST_COVERAGE | modello respinto | codice specifico al validatore proprietario |
| v2/no-decimale.json | SCHEMA | rinvio a 31/32 | codice specifico al validatore proprietario |
| v2/no-passo.json | SCHEMA | modello respinto | codice specifico al validatore proprietario |
| v2/no-input.json | INPUT_DEPENDENCY | rinvio a 31/32 | codice specifico al validatore proprietario |
| v2/no-hash.json | BUNDLE_HASH | bundle respinto | codice specifico al validatore proprietario |
| v2/no-proiezione.json | MODEL_PROJECTION | bundle respinto | codice specifico al validatore proprietario |
| v2/no-policy.json | SCHEMA | bundle respinto | codice specifico al validatore proprietario |
| v2/no-lotto.json | LOT_BINDING | diverso da esito ricalcolato | codice specifico al validatore proprietario |
| v2/no-incompleto.json | RULE_SET | diverso da esito ricalcolato | codice specifico al validatore proprietario |
| v2/no-distribuzione.json | COVERAGE | diverso da esito ricalcolato | codice specifico al validatore proprietario |
| v2/no-etichetta.json | MODEL_PROJECTION | bundle respinto | codice specifico al validatore proprietario |
| v2/no-originale.json | REVIEW_MISSING | diverso da esito ricalcolato | codice specifico al validatore proprietario |
| v2/no-falso-ok.json | SCHEMA | diverso da esito ricalcolato | codice specifico al validatore proprietario |
| lotto-sintetico  | esito completo | uguale incluso H | 0 |
| lotto-sintetico LIST_MISSING | esito completo | uguale incluso H | 0 |
| lotto-sintetico LIST_CHANGED | esito completo | uguale incluso H | 0 |
| lotto-duplicato | bloccato | uguale incluso H | 0 |
| composizione, numero | E01 Alfa e decimali esatti | verificati | estensione OUF |
| intento | stessa chiave | chiave invariata | PROPOSE e riconciliazione a 33 |
