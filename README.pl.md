# ecommerce-order-platform

[English](README.md) | **Polski**

Backend zamówień sklepu internetowego oparty na zdarzeniach: trzy usługi w NestJS, które komunikują się przez Kafkę. Klient składa zamówienie, usługa magazynu rezerwuje towar, usługa płatności obciąża kartę, a zamówienie kończy się potwierdzeniem, odrzuceniem albo anulowaniem ze zwrotem towaru na stan. Najciekawsze jest to, co dzieje się, gdy coś pójdzie nie tak: wiadomość dociera dwa razy, usługa pada między dwoma zapisami, płatność przychodzi po upływie czasu na zamówienie albo pięćdziesięciu kupujących walczy o ostatnie dziesięć sztuk.

To projekt do portfolio. Uzupełnia moje [demo asystenta zakupowego AI](https://github.com/MichalSalek/ecommerce-agent-ai), które ma katalog i koszyk, ale nie ma składania zamówień, i korzysta z tych samych danych produktów. Nic tutaj nie działa na produkcji. Każde twierdzenie poniżej potwierdza test albo skrypt, który możesz uruchomić.

| Jeśli chcesz zobaczyć...                          | Zacznij tutaj                                                                                                                                                         |
| ------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Jak zapada decyzja o losie zamówienia             | [Saga jako jedna czysta funkcja](apps/orders/src/saga.ts) i [jej testy](apps/orders/src/saga.spec.ts)                                                                 |
| Jak system nie sprzedaje więcej, niż ma           | [Rezerwacja](apps/inventory/src/reservations.ts) i [200 zamówień walczących o 10 sztuk](test/inventory-concurrency.int-spec.ts)                                       |
| Jak zdarzenia wychodzą z usługi i do niej wchodzą | [Relay outboxa](packages/outbox/src/relay.ts), [inbox](packages/messaging/src/inbox.ts), [konsument z ponowieniami i dead-letter](packages/messaging/src/consumer.ts) |
| Cały system w działaniu                           | [Test sagi end-to-end](test/saga.int-spec.ts) i [skrypt demo](scripts/demo.ts)                                                                                        |

## Droga zamówienia

```mermaid
sequenceDiagram
    participant C as Klient
    participant O as orders
    participant I as inventory
    participant P as payments
    C->>O: POST /orders (Idempotency-Key)
    O->>O: zamówienie PENDING + OrderPlaced w jednej transakcji
    O-->>I: OrderPlaced (orders.events.v1)
    I->>I: rezerwuje wszystkie pozycje albo żadnej
    I-->>O: InventoryReserved albo InventoryRejected
    I-->>P: InventoryReserved (inventory.events.v1)
    P->>P: obciążenie, idempotentne dla zamówienia
    P-->>O: PaymentSucceeded albo PaymentFailed (payments.events.v1)
    O->>O: CONFIRMED albo CANCELLED + OrderCancelled
    O-->>I: OrderCancelled: zwrot towaru na stan
    O-->>P: OrderCancelled: zwrot spóźnionej płatności
```

Każda usługa ma własną bazę PostgreSQL i do pozostałych sięga wyłącznie przez zdarzenia. Kluczem każdego zdarzenia jest id zamówienia, więc zdarzenia jednego zamówienia zachowują w topiku swoją kolejność.

## Uruchomienie

Potrzebny jest Docker z Compose i Node.js 24.

```bash
npm ci
docker compose up --build --detach --wait
npm run demo
```

Demo składa prawdziwe zamówienia przez API HTTP i sprawdza każdy wynik:

```
ok    in stock, card works               CONFIRMED
ok    same request retried, same key     200, same order
ok    card declined                      CANCELLED (payment_failed)
ok    stock after the declined card      20
ok    product out of stock               REJECTED (out_of_stock)
ok    payment slower than the timeout    CANCELLED (payment_timeout)
ok    stock after the timeout            20
ok    late charge                        REFUNDED
ok    flash sale: 50 buyers, 10 units    CONFIRMED 10, REJECTED 40, left 0
```

Dokumentacja API w OpenAPI jest pod `http://localhost:3001/docs` (orders), `:3002/docs` (inventory) i `:3003/docs` (payments). `docker compose --profile tools up -d` dodaje Kafka UI pod `http://localhost:8080`, w którym widać topiki, wiadomości i lag konsumentów.

Klient o id zaczynającym się od `declined` ma odrzuconą kartę, a klient o id zaczynającym się od `slow` ma płatność trwającą dłużej niż czas na zamówienie (w stosie Compose 5 sekund).

`GET /health` zgłasza gotowość dopiero wtedy, gdy baza odpowiada, a konsument Kafki w usłudze dostał od startu swoje partycje. `GET /health/live` mówi tylko, że proces działa ([`HealthController`](apps/orders/src/health.controller.ts), [testy](apps/orders/src/health.controller.spec.ts)). Bez tego rozróżnienia świeżo uruchomiona instancja przyjmuje zamówienia, choć nikt jeszcze nie słucha odpowiedzi na nie, i w stosie Compose takie zamówienia kończą się przekroczeniem czasu. Endpoint gotowości nie reaguje na późniejszą awarię brokera: klient sam łączy się ponownie, a wyłączanie API HTTP z ruchu przy każdym rebalansie szkodziłoby bardziej.

## Decyzje projektowe

### Zapis w bazie i publikacja zdarzenia

**Jak zwykle bywa:** kod zapisuje zamówienie, a potem publikuje zdarzenie. Jeśli proces padnie między tymi krokami, baza mówi „złożone”, a żadna inna usługa się o tym nie dowie. Publikacja przed zapisem ma odwrotny problem.

**Jak jest tutaj:** zdarzenie trafia do tabeli `outbox_event` w tej samej transakcji co zamówienie ([`appendToOutbox`](packages/outbox/src/outbox.ts)). Relay w tej samej usłudze czyta nieopublikowane wiersze w kolejności zapisu, publikuje je i oznacza jako wysłane ([`OutboxRelay`](packages/outbox/src/relay.ts)). Blokada doradcza na czas transakcji (advisory lock) sprawia, że w danej bazie pracuje naraz tylko jeden relay, więc zdarzenia jednego zamówienia nie wyprzedzają się nawet przy kilku instancjach.

**Co to daje:** żadne zdarzenie nie ginie. Ceną jest to, że zdarzenie może zostać opublikowane dwa razy: jeśli proces padnie po tym, jak Kafka przyjęła paczkę, ale przed commitem, paczka wyjdzie ponownie. [Ten test](test/outbox-and-dead-letters.int-spec.ts) zabija relay dokładnie w tym miejscu.

NestJS ma własny pakiet do transactional outbox ([`@nestjs/outbox`](https://www.npmjs.com/package/@nestjs/outbox)). Ten napisałem ręcznie, żeby pokazać mechanizm, a polling ogranicza liczbę ruchomych części. Przy większej liczbie zdarzeń przeszedłbym na change data capture (Debezium czytający log PostgreSQL), które usuwa opóźnienie pollingu i dodatkowe zapytania.

### Ta sama wiadomość dwa razy

**Jak zwykle bywa:** konsument zakłada, że każda wiadomość przychodzi raz. Kafka dostarcza co najmniej raz: po awarii, rebalansie albo duplikacie z outboxa ta sama wiadomość przychodzi ponownie, a naiwny handler rezerwuje towar dwa razy.

**Jak jest tutaj:** każdy handler zaczyna od wpisania id wiadomości do tabeli `inbox_message` w tej samej transakcji co swój efekt ([`claimInbox`](packages/messaging/src/inbox.ts)). Drugie dostarczenie trafia na klucz główny, handler nic nie robi, a offset idzie dalej.

**Co to daje:** dostarczanie co najmniej raz, a efekt dokładnie raz. [Testy](test/inventory-concurrency.int-spec.ts) dostarczają ponownie rezerwację i anulowanie i sprawdzają, że stan magazynu zmienił się tylko raz.

### Sprzedaż ostatniej sztuki

**Jak zwykle bywa:** odczyt stanu, sprawdzenie, zapis nowej wartości. Dwa żądania w tej samej chwili czytają „została 1” i obydwa ją sprzedają.

**Jak jest tutaj:** rezerwacja to jedno warunkowe polecenie na pozycję, `UPDATE stock SET available = available - $q WHERE sku = $sku AND available >= $q` ([`Reservations.reserve`](apps/inventory/src/reservations.ts)). PostgreSQL blokuje wiersz i ponownie sprawdza warunek na zatwierdzonej wartości, więc zmniejszenie stanu albo się udaje przy wystarczającym zapasie, albo nie dzieje się wcale. Wszystkie pozycje zamówienia są rezerwowane w jednej transakcji i blokowane w kolejności SKU, więc dwa zamówienia z tymi samymi produktami nie zakleszczą się nawzajem. Test wysyła 100 dwupozycyjnych zamówień, które podają te same produkty w odwrotnej kolejności. Ostatnią linią obrony jest ograniczenie `CHECK (available >= 0)`.

**Co to daje:** w [teście współbieżności](test/inventory-concurrency.int-spec.ts) 200 zamówień walczy o 10 sztuk. Dokładnie 10 zostaje zarezerwowanych, 190 odrzuconych, a stan kończy się na 0. Przy dużym ruchu ten jeden wiersz staje się wąskim gardłem. W etapie z testami obciążeniowymi zmierzę to i postawię przed nim bramkę w Redisie.

### Decyzja o losie zamówienia

**Jak zwykle bywa:** status zamówienia zmienia się tam, gdzie akurat obsługiwane jest zdarzenie, a reguły rozchodzą się po kilku handlerach.

**Jak jest tutaj:** sagą steruje usługa zamówień, a jej reguły to jedna czysta funkcja, [`decide(status, input)`](apps/orders/src/saga.ts), testowana bez bazy. Zdarzenia magazynu i płatności przychodzą z dwóch topików, więc mogą dotrzeć w dowolnej kolejności: płatność może zostać przetworzona przed rezerwacją, która ją wywołała. Każde wejście jest oceniane względem bieżącego stanu, a wejście, które już nie ma znaczenia, nie zmienia niczego. Na czas decyzji wiersz jest zablokowany, więc konsument i zadanie pilnujące czasu nie mogą wygrać jednocześnie.

**Co to daje:** jedno miejsce, w którym widać cały przebieg, i jasną odpowiedź na pytanie „a co, jeśli to zdarzenie przyjdzie później”. Choreografia, w której usługi reagują na siebie bez koordynatora, ma mniej centralnych elementów, ale przebieg trudniej śledzić i testować.

### Spóźniona płatność

**Jak zwykle bywa:** zamówienie czeka na płatność w nieskończoność albo limit czasu je anuluje, gdy obciążenie karty jeszcze trwa, i klient płaci za nic.

**Jak jest tutaj:** tylko usługa zamówień anuluje zamówienia po czasie. Wtedy publikuje `OrderCancelled`: magazyn zwraca towar, a płatności zwracają pieniądze albo, jeśli anulowanie dotarło pierwsze, zapisują zamówienie jako pominięte, żeby za tę rezerwację nigdy nie pobrać pieniędzy. Oba handlery płatności biorą tę samą blokadę doradczą dla zamówienia, więc obie kolejności przyjścia zdarzeń są obsłużone poprawnie ([`Payments`](apps/payments/src/payments.ts)). Operator kart dostaje id zamówienia jako klucz idempotencji, więc ponownie dostarczona wiadomość nigdy nie obciąży karty dwa razy.

**Co to daje:** [test end-to-end](test/saga.int-spec.ts) składa zamówienie z wolnym bankiem i sprawdza, że zostało anulowane z powodem `payment_timeout`, towar wrócił na stan, a spóźniona płatność została zwrócona albo w ogóle nie pobrana.

### Ponowienia i dead-letter

**Jak zwykle bywa:** wiadomość, która ciągle zawodzi, jest ponawiana bez końca i blokuje partycję albo zostaje porzucona i ginie.

**Jak jest tutaj:** konsument ponawia w miejscu z wykładniczo rosnącym odstępem, domyślnie pięć prób. Potem wiadomość trafia do `<topic>.dlq` z nagłówkami, które mówią, dlaczego, po ilu próbach oraz z której partycji i offsetu przyszła ([`EventConsumer`](packages/messaging/src/consumer.ts)). Wiadomość niepasująca do żadnego znanego kontraktu trafia tam od razu, bo ponowienie jej nie naprawi.

**Co to daje:** kolejność zdarzeń zamówienia jest zachowana i nic nie znika po cichu. Partycje są obsługiwane równolegle, więc wolna albo zawodząca wiadomość wstrzymuje tylko swoją partycję, czyli jedną szóstą zamówień (head-of-line blocking). Przy krótkich operacjach na bazie to akceptowalny koszt. Właśnie dlatego atrapa płatności kartą wewnątrz konsumenta płatności jest ograniczeniem tego etapu (patrz Ograniczenia), a wolna praca, jak wysyłka e-maili, powinna trafiać do kolejki zadań, w której każdą wiadomość ponawia się osobno. Do tego posłuży RabbitMQ w jednym z kolejnych etapów.

### Kontrakty zdarzeń

Zdarzenia mają wersje (`OrderPlaced@1`) i są walidowane Zodem po obu stronach ([`events.ts`](packages/contracts/src/events.ts)). Zapisane przykłady każdego zdarzenia leżą w [`fixtures`](packages/contracts/fixtures), a [test](packages/contracts/src/envelope.spec.ts) sprawdza, czy obecne schematy nadal odczytują je wszystkie. Dzięki temu zmiana schematu nie wyśle po wdrożeniu prawdziwych wiadomości do dead-letter.

### Ponowione żądanie: Idempotency-Key

`POST /orders` wymaga nagłówka `Idempotency-Key`. Klucz obowiązuje w obrębie klienta. Ten sam klient z tym samym kluczem i tym samym body dostaje zamówienie utworzone za pierwszym razem (200 zamiast 201). Inne body przy tym samym kluczu to błąd klienta, na który serwer odpowiada 409. Gdy identyczne żądania przyjdą naraz, wyścig rozstrzyga unikalny indeks na `(customer_id, idempotency_key)` ([`OrdersService.place`](apps/orders/src/orders.service.ts)). [Test sagi](test/saga.int-spec.ts) wysyła osiem takich żądań równolegle i dostaje jedno zamówienie.

### Klient Kafki

Usługi korzystają z [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript) opakowanego we własny, mały moduł ([`packages/messaging`](packages/messaging/src)). Transport Kafki wbudowany w NestJS opiera się na `kafkajs`, którego ostatnie wydanie ukazało się w lutym 2023. Producent jest idempotentny, więc ponowienie wewnątrz klienta nie zdubluje ani nie przestawi wiadomości w partycji.

## Jak sprawdzam zmianę

| Pytanie                                                              | Skąd odpowiedź                                                                                             |
| -------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| Czy saga podejmuje dobrą decyzję dla każdego stanu i wejścia?        | [Testy jednostkowe `decide`](apps/orders/src/saga.spec.ts)                                                 |
| Czy dwóch kupujących może wziąć tę samą ostatnią sztukę?             | [200 równoległych rezerwacji na prawdziwym PostgreSQL](test/inventory-concurrency.int-spec.ts)             |
| Czy dwie instancje relay publikują w złej kolejności?                | [Dwa relaye czytające jedną bazę](test/outbox-and-dead-letters.int-spec.ts)                                |
| Czy po awarii zdarzenie ginie albo jego efekt powtarza się dwa razy? | [Relay zabity między publikacją a commitem, potem inbox](test/outbox-and-dead-letters.int-spec.ts)         |
| Czy zatruta wiadomość zatrzymuje konsumenta?                         | [Test dead-letter z zawodzącym handlerem i niepoprawnym JSON-em](test/outbox-and-dead-letters.int-spec.ts) |
| Czy trzy usługi zgadzają się co do każdego wyniku?                   | [Test sagi: trzy aplikacje NestJS, PostgreSQL i Kafka w Testcontainers](test/saga.int-spec.ts)             |
| Czy spakowany system działa?                                         | CI uruchamia stos z Docker Compose i puszcza na nim [demo](scripts/demo.ts)                                |

CI ([`ci.yml`](.github/workflows/ci.yml)) sprawdza formatowanie i typy, uruchamia linter, testy jednostkowe i integracyjne oraz demo na kontenerach. Obrazy skanuje Trivy, a z gałęzi `main` CI wysyła je do GitHub Container Registry. CodeQL skanuje kod.

```bash
npm run build      # klienci Prisma i TypeScript
npm run lint
npm run typecheck
npm test           # testy jednostkowe
npm run test:int   # testy integracyjne, wymagają Dockera
```

## Praca z agentami AI

Zaprojektowałem przebieg, przypadki awarii i testy, które rozstrzygają, czy zmiana jest poprawna. Agenci kodujący napisali według tego planu dużą część kodu. Każdą zmianę sprawdzam tymi testami i porównuję z opisanymi wyżej decyzjami. Każdą umiem też wyjaśnić. Testy w tym repozytorium to kryteria odbioru, które daję agentowi, zanim napisze kod.

## Ograniczenia

- Lokalnie jest jeden broker Kafki i jeden serwer PostgreSQL. Replikacja, przenoszenie partycji i przełączanie awaryjne nie są jeszcze sprawdzane.
- Operator płatności jest atrapą wywoływaną wewnątrz konsumenta płatności i transakcji bazy. Prawdziwego wywoływałbym poza transakcją i zapisywał wynik w drugim kroku. Atrapa pamięta klucze idempotencji w pamięci, więc obciążenie przerwane przed commitem mogłoby się powtórzyć po restarcie usługi płatności. Prawdziwy operator trzyma te klucze u siebie.
- Wyprzedaż w demo pokazuje poprawność, nie przepustowość. Testy obciążeniowe z zapisanymi wynikami przyjdą w kolejnym etapie.
- Nie ma jeszcze uwierzytelniania. Endpoint ustawiający stan magazynu to narzędzie operatora na potrzeby demo.

## Dalej

Kubernetes na kind z Helmem i Terraformem, potem śledzenie i metryki z OpenTelemetry, Prometheusem i Grafaną razem z testami obciążeniowymi wyprzedaży w k6, a na końcu API GraphQL ze statusem zamówienia na żywo, kolejka e-maili na RabbitMQ i mały panel w Next.js.

## Licencja

MIT
