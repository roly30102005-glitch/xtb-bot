# XTB Bot

Bot de tranzacționare pentru XTB, prin API-ul oficial **xAPI** (xStation5).
Rulează pe server 24/7, fără browser deschis.

## Ce face

- Se conectează la contul XTB (demo sau real) prin WebSocket securizat.
- La fiecare minut citește lumânări M15 pentru simbolurile alese și calculează
  EMA 20/50, RSI 14 și ATR 14.
- Deschide o poziție doar când tendința, momentum-ul, volatilitatea și spread-ul
  sunt toate favorabile (scor minim configurabil).
- Pune **stop loss și take profit direct în ordin**, deci brokerul le respectă
  chiar dacă botul e oprit sau pică conexiunea.
- Mărimea poziției se calculează din riscul ales (implicit 0,5% din equity),
  folosind calculul exact de profit al XTB.
- Trailing stop după 1R, închidere automată după un număr de ore,
  limită de pierdere zilnică, număr maxim de poziții.
- Dashboard web cu cont, poziții, scanare, istoric și jurnal.

## Pornire locală

```bash
npm install
npm start
```

Deschide `http://localhost:3000`.

## Cont XTB

1. Intră pe `xstation5.xtb.com` și creează un cont **DEMO** (bani virtuali).
2. Numărul de cont este cel afișat în platformă (nu emailul).
3. Parola este parola contului de tranzacționare XTB.
4. Introdu-le în dashboard, la „Cont XTB", cu tipul **DEMO**.

Cheia API nu există: xAPI folosește direct numărul de cont și parola.

## Variabile de mediu (opțional)

| Variabilă | Rol |
| --- | --- |
| `XTB_USER` | numărul contului (are prioritate față de dashboard) |
| `XTB_PASS` | parola contului |
| `ACCESS_CODE` | cod de acces pentru dashboard și API |
| `PORT` | portul serverului (implicit 3000) |

## Deploy pe Render

1. Repo GitHub nou, push la acest folder.
2. Render → New → Web Service → repo → plan Free.
3. Build: `npm install` · Start: `node server.js`.
4. (Recomandat) setează `ACCESS_CODE` în Environment.

Serverul își face singur ping la 10 minute ca să nu adoarmă pe planul gratuit.

## Risc

CFD-urile sunt instrumente cu efect de levier. Poți pierde mai mult decât pui
în joc. Începe pe **DEMO**, rulează cel puțin câteva săptămâni, verifică
istoricul, și treci pe real doar cu bani pe care îți permiți să-i pierzi.
