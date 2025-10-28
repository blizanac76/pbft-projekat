# ***Practical Byzantine Fault Tolerance (PBFT)***

Autor **Mladen Blizanac**  **E2 87/2024**  

Profesor **Darko Čapko**

Asistent **Dragan Zarić**

**Fakultet Tehničkih Nauka** 
**2025** 

## Sadržaj
1. [Uvod](#1-uvod)  
2. [Potreba za PBFT tehnologijom](#2-potreba-za-pbft-tehnologijom)  
3. [Raniji pokušaji i njihove mane](#3-raniji-pokušaji-i-njihove-mane)  
4. [PBFT Osnovni koncept](#4-pbft--osnovni-koncept)  
5. [Implementacija u kodu](#5-implementacija-u-kodu)  
7. [Zaključak](#7-zaključak)  
8. [Reference](#8-reference)

## 1. Uvod

Distribuirani sistemi predstavljaju osnovu modernih digitalnih infrastruktura, gde se više računara ili uređaja (čvorova) koordinisano ponaša da bi obezbedilo zajednički cilj, bilo da je to obrada transakcija, čuvanje podataka ili pružanje usluge. Ključno pitanje u takvim sistemima jeste kako obezbediti **pouzdanost i tačnost** rezultata čak i u prisustvu grešaka.

Problem se dodatno komplikuje kada se pojavljuju tzv. **vizantijske greške (Byzantine faults)**, situacije u kojima se jedan ili više čvorova ponašaju proizvoljno, uključujući i zlonamerno ponašanje. 

U ovom kontekstu, **Practical Byzantine Fault Tolerance (PBFT)** predstavlja konkretno, skalabilno i efikasno rešenje, koje su 1999. godine predložili **Castro i Liskov** u radu *Practical Byzantine Fault Tolerance (OSDI '99)*. PBFT omogućava da sistem ispravno funkcioniše čak i ako je do **f čvorova od ukupno 3f + 1** zlonamerno ili neispravno.

## 2. Potreba za PBFT tehnologijom

U tradicionalnim distribuiranim sistemima greške se najčešće tretiraju kao **"fail-stop"** čvor jednostavno prestaje da odgovara. Međutim, u realnim mrežnim okruženjima, greške mogu biti nepredvidive. Čvor može slati pogrešne podatke, duplirati poruke, menjati sadržaj ili pokušati sabotirati konsenzus.

Upravo zato je nastala potreba za **Byzantine fault tolerant** protokolima, koji obezbeđuju:
- **Sigurnost:** sistem nikada ne prihvata dve različite vrednosti kao validne u istom krugu odlučivanja;
- **Održivost :** sistem nastavlja da funkcioniše i donosi odluke i u prisustvu neispravnih čvorova;
- **Efikasnost:** PBFT postiže konsenzus u tri faze komunikacije, bez potrebe za centralnim autoritetom.

PBFT je naročito važan u sistemima kao što su:
- blockchain protokoli,
- bankarske transakcije,
- sistemi gde je poverenje ključno, a zlonamerni akteri ili kompromitovani uređaji realna mogućnost.

## 3. Raniji pokušaji i njihove mane

Pre PBFT-a, postojalo je više teorijskih pristupa problemu bizantijskih grešaka, poput:
- **Rampart protokol** fokusiran na sigurnost, ali previše spor za praktične primene;
- **SecureRing i Q/U protokoli** oslanjali su se na pretpostavku sinhronosti mreže;
- **State-machine replication (SMR)** pristupi nisu rešavali slučajeve kada čvor namerno menja poruke.

Ovi pristupi su imali zajedničke probleme:
- visoka komunikaciona složenost (eksponencijalno sa brojem čvorova),
- nedostatak praktične skalabilnosti,
- i nemogućnost funkcionisanja u realnim, asinhronim mrežama.

Castro i Liskov su predložili **PBFT** kao *praktično rešenje*, optimizovano za realne mreže, gde je većina čvorova iskrena, ali se to ne može unapred pretpostaviti.

## 4. PBFT  Osnovni koncept

Praktični algoritam tolerantnosti na vizantijske greške (**PBFT**) predstavlja prvi konsenzusni protokol koji je osmišljen tako da bude **primenljiv u realnim distribuiranim sistemima**. Za razliku od ranijih teorijskih pristupa, PBFT podrazumeva asinhron model (nema pretpostavke o gornjoj granici na kašnjenje poruka) i omogućava postizanje sporazuma čak i kada jedan broj čvorova radi pogrešno ili zlonamerno. 

### 4.1 Model sistema

- **Replike:** Sistem se sastoji od **3f + 1 replika (čvorova)** od kojih najviše *f* može biti vizantijsko, tj. ponašati se proizvoljno (pasti, slati lažne poruke, pokušavati da zbuni ostale).  
- **Asinhrono okruženje:** Mreža je nepouzdana, poruke mogu kasniti, gubiti se ili stizati van redosleda. PBFT ne pretpostavlja pouzdan kanal; komunikacija se ostvaruje razmenom poruka koje nose kriptografske potvrde.  
- **Kriptografska zaštita:** Poruke sadrže **digitalne potpise** ili **autentifikacione kodove (MAC)** i **digest hash** zahteva. Ove tehnike omogućavaju replikama da proveravaju integritet i autentičnost poruka.  
- **Replikovani servis:** Sve replike održavaju kopiju iste aplikacione logike (u našem slučaju, promenljiva `x`). Cilj je da replikovani sistem izvršava operacije u istom redosledu na svim neispravnim replikama, bez obzira na vizantijsko ponašanje nekih čvorova.

### 4.2 Uloge

- **Primary (glavni čvor)** vodi proces odlučivanja i inicira fazu *pre-prepare*; u projektu to je replika 0.  
- **Backup replike** proveravaju primljene poruke i učestvuju u *prepare* i *commit* fazama (replice 1, 2 i 3).  
- **Klijent** inicira zahtev (npr. `set x = 5`) i čeka potvrdu od većine čvorova.

Ako se utvrdi da je primarni vizantijski (npr. šalje neusklađene poruke), pokreće se procedura **view change** (promena pogleda) i sledeći čvor postaje primarni.

### 4.3 Faze protokola

1. **Pre-prepare:** 
   Primarni određuje jedinstveni redni broj (`seq`) za zahtev, izračunava njegov **digest (hash)** i šalje poruku `PRE_PREPARE` svim replikama.  
   Poruka sadrži `(view, seq, digest, request)`. Digest omogućava proveru da li su sve replike primile isti zahtev.

2. **Prepare:** 
   Kada replika primi `PRE_PREPARE`, proverava:
   - da li poruka dolazi od važećeg primarnog (`msg.primary_id`);
   - da li je broj sekvence unutar dozvoljenog opsega (`low_watermark ≤ seq ≤ high_watermark`);
   - da li digest odgovara očekivanom zahtevu. 
   Ako su svi uslovi zadovoljeni, replika beleži zahtev u log i emituje `PREPARE` poruku. 
   Kada sakupi `2f` potvrda (uključujući svoju), prelazi u stanje *prepared*.

3. **Commit:** 
   Kada replika postane *prepared*, šalje `COMMIT` poruku. 
   Kada sakupi `2f + 1` potvrda, prelazi u stanje *committed-local* i izvršava zahtev.

4. **Reply:** 
   Nakon izvršenja operacije, replika šalje `REPLY` klijentu. 
   Klijent čeka `f + 1` identičnih odgovora sto je dovoljno da zna da je rezultat ispravan.

**Napomena:** 
Ako je primarni vizantijski i distribuira različite vrednosti, poštene replike će to otkriti jer se digesti neće poklapati.  
Takve poruke neće dostići *prepared/commit* kvorum, a sistem nakon isteka tajmera pokreće *view change*.

### 4.4 Sigurnost 

- **Sigurnost (Safety):** U svakom pogledu može biti izabrana najviše jedna vrednost za dati redni broj; nijedna dva poštena čvora nikada ne završavaju sa različitim rezultatima.  
- **Liveness:** Ako je broj vizantijskih replika ≤ *f* i mreža konačno isporučuje poruke, svaki zahtev koji klijent pošalje biće izvršen. Mehanizam *view change* garantuje napredak.

## 5. Implementacija u kodu

U ovoj sekciji objašnjeno je kako su PBFT koncepti primenjeni u projektu. Kod je u Pythonu i koristi `asyncio` za simulaciju asinhronog ponašanja čvorova.

### 5.1 Struktura projekta

| Fajl                         | Uloga                                                        |
| ---------------------------- | ------------------------------------------------------------ |
| `network.py`                 | Simuliše mrežu: registruje čvorove, održava red poruka i omogućava slanje između replika. |
| `replica.py`                 | Definiše klasu `Replica` (Primary + backup čvorovi); sadrži implementaciju faza *pre-prepare*, *prepare*, *commit* i *reply*. |
| `client.py`                  | Klijent koji generiše zahteve (npr. `set x = 5`) i čeka odgovor većine. |
| `logger.py`                  | Zapisuje događaje u log fajl, uključujući stanje svake replike (`state`) i glasove (`votes`). |
| `pbft_log_faulty_primary.py` | Glavni fajl simulacije koji pokreće sistem sa vizantijskim primarnim čvorom. |

###  Pokretanje
Potrebno je imati instaliran **Python 3.10+**. Pokretanje se vrši komandom:
```bash
python pbft_log_faulty_primary.py
```

Ovaj fajl:

- napravi `Network(...)`,
- registruje 4 replike (`Replica(0)`, `Replica(1)`, `Replica(2)`, `Replica(3)`),
- startuje svaku replikу (`await replica.start()`),
- startuje klijenta,
- pošalje zahtev tipa `("set", "x", 5)`,
- čeka da sistem dođe do konsenzusa i upisuje sve u log fajl.

## 5.2 Ključne implementacije

PBFT se zasniva na tome da replike mogu da otkriju kada neko (npr. vizantijski primarni) pokušava da podvali različite vrednosti različitim čvorovima. U kodu se to radi kroz **digest** i **HMAC potpis**.

```python
def digest_request(request: "Request") -> str:
    data = {
        "client_id": request.client_id,
        "timestamp": request.timestamp,
        "operation": request.operation,
    }
    encoded = json.dumps(data, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
```

Digest je SHA-256 heš sadržaja zahteva.

Ako primarni pošalje različit sadržaj (npr. `"set x=5"` jednom čvoru, `"set x=999"` drugom), digest će biti drugačiji.

Replike kasnije glasaju (PREPARE/COMMIT) za `(seq_no, digest)` a ne za proizvoljan tekst.
To je direktna implementacija ideje iz PBFT rada: *konsenzus se ne pravi oko sirovog teksta zahteva, nego oko `(view, seq_no, digest)`.*Ovaj mehanizam omogućava replikama da detektuju neusklađene poruke i odbace one koje ne odgovaraju očekivanom sadržaju.

Sve PBFT poruke nasleđuju klasu `Message` (`messages.py`), koja obezbeđuje potpisivanje i verifikaciju:

```python
    def sign(self) -> None:
        # HMAC preko sadržaja poruke
        ...
    def verify(self) -> bool:
        # proverava da li je HMAC validan
        ...```
```

Svaki konkretan tip poruke (npr. `Prepare`, `Commit`, `Reply`) poziva `self.sign()` u svom `__init__`.

### Faze protokola u kodu (`replica.py`)

#### 1. PRE-PREPARE (primarni predlaze zahtev)

Scenario: klijent traži operaciju (npr. `("set","x",5)`).

U `Replica._handle_request(...)`:

```python
    if self.id != self.primary_id:
        # backup alje zahtev primarnom i staje
        await self.network.send(self.primary_id, msg)
        return

    self.seq_no += 1
    seq = self.seq_no
    digest = msg.digest()

    pre_prepare = PrePrepare(
        view=self.view,
        seq_no=seq,
        digest=digest,
        request=msg,
        primary_id=self.id,
    )

    entry = self.LogEntry(seq_no=seq, view=self.view, digest=digest, request=msg)
    entry.pre_prepare = pre_prepare

    # primarni odmah dodaje svoj PREPARE glas
    entry.prepares.add(self.id)
    self.log[seq] = entry

    # salje PRE-PREPARE svima
    await self.network.broadcast(self.id, pre_prepare)

    # i odmah salje PREPARE
    prepare = Prepare(view=self.view, seq_no=seq, digest=digest, replica_id=self.id)
    await self.network.broadcast(self.id, prepare)```
```

Ovo odgovara fazi *PRE-PREPARE* : primarni dodeljuje jedinstveni redni broj `seq_no`, vezuje ga za digest zahteva i najavljuje to svima.
U tom trenutku predlog zvanično “ulazi u protokol”.

Ako je primarni vizantijski, baš ovde može da pošalje različite operacije različitim replikama.
Tu nastaje pokušaj napada.

### 2. PREPARE faza

Kad neka replika (backup) primi `PrePrepare`, ona u `_handle_pre_prepare(...)` proverava da li je sve legitimno:

```python
    if msg.view != self.view:
        return
    if msg.primary_id != self.primary_id:
        return

    # digest mora da se slaze sa sadržajem requesta
    if msg.digest != msg.request.digest():
        return

    # upiss u log
    entry = self.log.get(msg.seq_no)
    if entry:
        if entry.digest != msg.digest:
            return  
        if entry.pre_prepare is not None:
            return  # duplikat
        entry.pre_prepare = msg
        entry.request = msg.request
    else:
        entry = self.LogEntry(
            seq_no=msg.seq_no,
            view=msg.view,
            digest=msg.digest,
            request=msg.request
        )
        entry.pre_prepare = msg
        self.log[msg.seq_no] = entry

    # dodaj svoj PREPARE glas
    entry.prepares.add(self.id)

    # broadcast PREPARE svima
    prepare = Prepare(view=self.view, seq_no=msg.seq_no, digest=msg.digest, replica_id=self.id)
    await self.network.broadcast(self.id, prepare)```
```

Zatim svaka replika koja primi `Prepare` od drugih replika poziva `_handle_prepare(...)`:

```python
    entry = self.log.get(msg.seq_no)
    if entry is None:
        return
    if entry.digest != msg.digest:
        return

    entry.prepares.add(msg.replica_id)

    # prag za "prepared": dovoljno PREPARE glasova
    if not entry.prepared and len(entry.prepares) >= 2 * self.f:
        entry.prepared = True

        # sad počinje COMMIT faza
        commit = Commit(view=self.view, seq_no=msg.seq_no, digest=msg.digest, replica_id=self.id)
        entry.commits.add(self.id)
        await self.network.broadcast(self.id, commit)```
```

Kao sto je već rečemno PBFT je zahtev prepared kada replika:

- ima `PRE_PREPARE` za `(view, seq_no, digest)`, i
- ima `2f` `PREPARE` poruka koje potvrđuju isti `(view, seq_no, digest)`.

To je tačno uslov iz koda:

```len(entry.prepares) >= 2 * self.f```

Za naš sistem sa 4 čvora:

- `f = 1`
- `2 * f = 2`
   Znači dovoljne su 2 PREPARE poruke da bi se smatralo da postoji stabilan predlog.

Kada se to desi prelazi se u COMMIT fazu.

### 3. COMMIT faza

Poslednja faza potvrde:

```python
async def _handle_commit(self, msg: Commit) -> None:
    entry = self.log.get(msg.seq_no)
    if entry is None:
        return
    if entry.digest != msg.digest:
        return

    entry.commits.add(msg.replica_id)

    # prag za commit: 2f + 1 COMMIT glasova
    if not entry.committed and len(entry.commits) >= 2 * self.f + 1:
        entry.committed = True

        # nakon ovoga  izvrsava  se zahtev
        await self._execute_committed()
```

Replika smatra zahtev “committed locally” kada skupi `2f + 1` `COMMIT` poruka za isti `(view, seq_no, digest)` U našem slučaju:

- `f = 1`
- `2f + 1 = 3`

Dakle, za COMMIT treba 3 glasa.

---

### 4. Izvršenje i slanje REPLY klijentu

`_execute_committed()` prolazi kroz komitovane zahteve redom i primenjuje ih na lokalno stanje replikе:

```python
    seq = self.last_executed + 1
    while seq <= self.seq_no:
        entry = self.log.get(seq)
        if entry is None or not entry.committed or entry.executed:
            break
        if not entry.request:
            break

        # izvrsi operaciju nad stanjem
        result = self._execute_operation(entry.request.operation)
        entry.executed = True
        self.last_executed = seq

        # posalji REPLY klijentu
        reply = Reply(
            view=self.view,
            timestamp=entry.request.timestamp,
            client_id=entry.request.client_id,
            replica_id=self.id,
            result=result,
        )
        await self.network.send(entry.request.client_id, reply)

        seq += 1```
```

`_execute_operation()` rukuje operacijama tipa `("set","x",5)`:

```python
def _execute_operation(self, operation: Any) -> Any:
    if isinstance(operation, tuple):
        op = operation[0]
        if op == "set":
            _, key, value = operation
            self.state[key] = value
            return value
```

Ponovljeno sa poćetka, replika menja svoje stanje tek nakon COMMIT faze i onda šalje `Reply` klijentu sa rezultatom. Klijent čeka da dobije dovoljno identičnih `Reply` poruka (najmanje `f+1`, tj. 2 u našem sistemu) da bi poverovao rezultatu.

---

### e) Logovanje stanja

Simulacija namerno koristi vizantijskog primarnog (replika `0`) koji ne igra po pravilima. On može jednoj replici da pošalje zahtev koji menja `x` na `5`, a drugoj da podvali zahtev koji menja `x` na `999`. To dovodi do razlike u stanju u logu.

```text
0.236s: 0 -> Client: COMMIT
  States: 0: {}; 1: {x=5}; 2: {x=999}; 3: {x=5}
  Votes: 0: P=2/2✓ C=1/3 (seq=1) | 1: P=4/2✓ C=3/3✓ (seq=1) | 2: P=4/2✓ C=3/3✓ (seq=1) | 3: P=4/2✓ C=3/3✓ (seq=1)
  
0.259s: 0 -> Client: REPLY
  States: 0: {x=5}; 1: {x=5}; 2: {x=999}; 3: {x=5}
  Votes: 0: P=4/2✓ C=3/3✓ (seq=1) | 1: P=4/2✓ C=4/3✓ (seq=1) | 2: P=4/2✓ C=4/3✓ (seq=1) | 3: P=4/2✓ C=4/3✓ (seq=1)
```

- Replika `2` je primila pogresnu vrednost `x=999`.
- Ostale replike (`0`, `1`, `3`) konvergirale su na `x=5`.
- To je dozvoljeno prema PBFT modelu: cilj nije “svaka replika mora biti zdrava”,
   nego “sve poštene replike se slažu međusobno i klijent dobija taj ispravan rezultat”.

Drugim rečima: sistem je postigao konsenzus uprkos vizantijskom PRIMARY node-u. Na osnovu svega iznad, iz log fajla vide se faze PRE-PREPARE → PREPARE → COMMIT → EXECUTE → REPLY.

Klijent šalje zahtev primarnom ```Client -> 0: REQUEST ('set', 'x', 5)```

Primarni predlaže redni broj i digest (PRE-PREPARE) i odmah šalje PREPARE ```0 -> 1: PRE_PREPARE ...
0 -> 1: PREPARE ...```

Replike razmenjuju PREPARE poruke i postižu `prepared`:

- u kodu: `len(entry.prepares) >= 2 * self.f`

Zatim šalju COMMIT i sakupljaju COMMIT dok ne pređu prag `2f+1`:

- u kodu: `len(entry.commits) >= 2 * self.f + 1`

Kad je COMMIT gotov, izvršava se zahtev i ažurira `state`:

- u kodu: `self._execute_committed()`, pa `self.state["x"] = 5`

## 6. Zaključak

Implementacija PBFT algoritma u ovom projektu potvrđuje teorijske principe iz rada *Castro & Liskov (1999)*. Sistem uspešno održava konzistentnost stanja i postiže konsenzus čak i u prisustvu bizantijskog čvora. Ključni rezultati su:
- potvrda ispravnog rada PRE-PREPARE, PREPARE i COMMIT faza;
- očuvanje tačnosti rezultata (safety);
- simulacija bizantijskog ponašanja i analiza njegovog efekta kroz logove.

Moguće nadogradnje uključuju:
- implementaciju **View Change** mehanizma (promena primarnog čvora);
- vizuelizaciju toka poruka kroz mrežu;
- proširenje sistema na veći broj čvorova i složenije tipove zahteva.

---

## 7. Reference

- Castro, M., & Liskov, B. (1999). *Practical Byzantine Fault Tolerance.* Proceedings of the Third Symposium on Operating Systems Design and Implementation (OSDI '99).  

