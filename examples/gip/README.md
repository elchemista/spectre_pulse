# Una richiesta GIP trasportata da Pulse

Alpha chiede a Beta di riservare un'unità. Pulse consegna il messaggio.
Beta usa GIP per controllare la firma, applicare le sue regole e registrare
l'esito. Immagina una busta con indirizzo del mittente e del destinatario.
Dentro c'è un documento firmato che arriva a Beta senza modifiche.

## Avvia il demo

Apri `examples/gip` nel checkout di Spectre Pulse. Imposta il percorso del
checkout ExGIP con il supporto alla Governed Service Interface.

```sh
export SPECTRE_PULSE_EX_GIP_PATH=/percorso/assoluto/ex_gip
mix deps.get
mix run demo.exs
```

Il demo usa due gateway GIP reali e fa passare ogni busta attraverso la
codifica JSON di Pulse. Il canale è locale e fornisce ai gateway le due
identità configurate. In un'app le identità arrivano dal trasporto
autenticato scelto dall'host.

## Leggi le quattro righe

1. **Risposta persa.** La richiesta `alpha-beta-001` è arrivata a Beta. Il
   demo interrompe apposta la risposta prima che Alpha possa leggerla.
2. **Ricevuta recuperata.** Alpha usa `alpha-beta-001` per leggere la prima
   osservazione firmata. `received` indica che Beta ha ricevuto la richiesta.
3. **Esecuzione verificata.** Beta trova la relazione e la decisione locale,
   ammette la richiesta ed esegue. Alpha verifica `completed` e legge
   `allocation_ref`.
4. **Ritentativo.** Alpha invia di nuovo la stessa richiesta. La sequenza
   finale resta `3` e l'esito è lo stesso.

La busta Pulse ha un ID che permette di associare una risposta a un messaggio.
GIP ha un ID diverso che permette di seguire la richiesta anche dopo una
perdita di connessione. Nel demo gli esiti GIP si recuperano con il secondo.

## Verifica

```sh
mix test --warnings-as-errors
```

I test controllano anche che Beta rifiuti una firma GIP alterata dentro
una busta Pulse autenticata. La guida di integrazione mostra come collegare
le funzioni di invio, ricezione e controllo delle identità del tuo host.
[Integrazione GIP in Spectre Pulse](../../docs/GIP.md)
