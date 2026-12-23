# ecommerce-order-platform

[English](README.md) | **Polski**

> **Projekt w toku.** Gotowe są trzy z czterech zaplanowanych etapów: rdzeń oparty na zdarzeniach (v0.1.0), wdrożenie na Kubernetes (v0.2.0) oraz obserwowalność z limitem sztuk w wyprzedaży (v0.3.0). Następne będą zapisane eksperymenty obciążeniowe. Czwarty etap to API GraphQL, kolejka e-maili na RabbitMQ i panel webowy.

Backend zamówień sklepu internetowego oparty na zdarzeniach: trzy usługi w NestJS, które komunikują się przez Kafkę. Klient składa zamówienie, usługa magazynu rezerwuje towar, usługa płatności obciąża kartę, a zamówienie kończy się potwierdzeniem, odrzuceniem albo anulowaniem ze zwrotem towaru na stan. Najciekawsze jest to, co dzieje się, gdy coś pójdzie nie tak: wiadomość dociera dwa razy, usługa pada między dwoma zapisami, płatność przychodzi po upływie czasu na zamówienie albo pięćdziesięciu kupujących walczy o ostatnie dziesięć sztuk.

To projekt do portfolio. Uzupełnia moje [demo asystenta zakupowego AI](https://github.com/MichalSalek/ecommerce-agent-ai), które ma katalog i koszyk, ale nie ma składania zamówień, i korzysta z tych samych danych produktów. Nic tutaj nie działa na produkcji. Każde opisane poniżej zachowanie potwierdza test albo skrypt, który możesz uruchomić lokalnie w Docker Compose albo na lokalnym klastrze Kubernetes.

| Jeśli chcesz zobaczyć...                          | Zacznij tutaj                                                                                                                                                         |
| ------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Jak zapada decyzja o losie zamówienia             | [Saga jako jedna czysta funkcja](apps/orders/src/saga.ts) i [jej testy](apps/orders/src/saga.spec.ts)                                                                 |
| Jak system nie sprzedaje więcej, niż ma           | [Rezerwacja](apps/inventory/src/reservations.ts) i [200 zamówień walczących o 10 sztuk](test/inventory-concurrency.int-spec.ts)                                       |
| Jak zdarzenia wychodzą z usługi i do niej wchodzą | [Relay outboxa](packages/outbox/src/relay.ts), [inbox](packages/messaging/src/inbox.ts), [konsument z ponowieniami i dead-letter](packages/messaging/src/consumer.ts) |
| Cały system w działaniu                           | [Test sagi end-to-end](test/saga.int-spec.ts) i [skrypt demo](scripts/demo.ts)                                                                                        |
| Ten sam system na Kubernetesie                    | [Charty Helm](deploy/helm), [Terraform dla kind](deploy/terraform/kind) i [pipeline klastra](.github/workflows/k8s.yml)                                               |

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
      the whole story of that order in one trace: http://localhost:16686/trace/<trace id>
ok    flash sale: 50 buyers, 10 units    CONFIRMED 10, REJECTED 40, left 0
```

Dokumentacja API w OpenAPI jest pod `http://localhost:3001/docs` (orders), `:3002/docs` (inventory) i `:3003/docs` (payments). `docker compose --profile tools up -d` dodaje Kafka UI pod `http://localhost:8080`, w którym widać topiki, wiadomości i lag konsumentów. Jaeger pod `http://localhost:16686` pokazuje ślady (traces), a każda usługa udostępnia metryki pod `GET /metrics`.

Klient o id zaczynającym się od `declined` ma odrzuconą kartę, a klient o id zaczynającym się od `slow` ma płatność trwającą dłużej niż czas na zamówienie (w stosie Compose 5 sekund). Jeśli port jest zajęty, można ustawić inny, na przykład `ORDERS_PORT=3011 docker compose up --build --detach --wait` i `ORDERS_URL=http://localhost:3011 npm run demo` (analogicznie `INVENTORY_PORT` i `PAYMENTS_PORT`).

`GET /health` zgłasza gotowość dopiero wtedy, gdy baza odpowiada, a konsument Kafki w usłudze dostał od startu swoje partycje. `GET /health/live` mówi tylko, że proces działa ([`HealthController`](apps/orders/src/health.controller.ts), [testy](apps/orders/src/health.controller.spec.ts)). Bez tego rozróżnienia świeżo uruchomiona instancja przyjmuje zamówienia, choć nikt jeszcze nie słucha odpowiedzi na nie, i w stosie Compose takie zamówienia kończą się przekroczeniem czasu. Endpoint gotowości nie reaguje na późniejszą awarię brokera: klient sam łączy się ponownie, a wyłączanie API HTTP z ruchu przy każdym rebalansie szkodziłoby bardziej.

### Test obciążeniowy i sprawdzenie spójności

```bash
k6 run -e BASE_URL=http://localhost:3001 -e INVENTORY_URL=http://localhost:3002 \
  -e RATE=50 -e DURATION=30s -e SALE=100 -e STOCK=1000 load/orders.js
node scripts/check-consistency.ts --since <czas startu testu>
```

[`load/orders.js`](load/orders.js) to skrypt [k6](https://k6.io/) w modelu otwartym: kupujący przychodzą w zadanym tempie bez względu na to, czy system nadąża, jak w dniu wyprzedaży. Przeciążenie widać więc jako rosnące opóźnienia i porzucone wejścia, a nie jako po cichu mniejszą liczbę żądań. `SALE` otwiera limit sztuk w wyprzedaży, `0` uruchamia test bez limitu. [`check-consistency.ts`](scripts/check-consistency.ts) czyta potem trzy bazy stosu Compose i po rozliczeniu wszystkich zamówień sprawdza [niezmienniki](scripts/consistency.ts): żadne zamówienie nie utknęło w połowie, potwierdzone ma zatwierdzoną rezerwację i dokładnie tę płatność, którą zatrzymał operator, anulowane albo odrzucone ma zwrócony towar, pieniądze i sztuki z wyprzedaży, a wszystkie outboxy są puste. Pomiary z liczbami dojdą w następnym kroku.

## Uruchomienie na Kubernetesie

Potrzebne są Docker z Compose (buduje obrazy), Node.js 24, [kind](https://kind.sigs.k8s.io/) 0.33, kubectl i Terraform 1.14 lub nowszy.

```bash
npm run k8s:up      # buduje obrazy, potem terraform apply: klaster, operatory, Kafka i bazy, usługi, obserwowalność
npm run k8s:demo    # to samo demo przez bramę pod http://localhost:8088
npm run k8s:down    # terraform destroy
```

Ta sama brama udostępnia narzędzia obserwowalności pod osobnymi nazwami hostów: Grafanę pod `http://grafana.localhost:8088` (dwa dashboardy platformy można oglądać bez logowania), Jaegera pod `http://jaeger.localhost:8088` i Prometheusa pod `http://prometheus.localhost:8088` (aktywne alerty pod `/alerts`). Przeglądarki i curl kierują `*.localhost` na ten komputer. `npm run k8s:up -- -var observability=false` tworzy klaster bez tych narzędzi.

Jedno `terraform apply` ([`deploy/terraform/kind`](deploy/terraform/kind)) tworzy klaster kind z węzłem sterującym i dwoma roboczymi, instaluje przez Helm operatory i kube-prometheus-stack (Prometheus i Grafana), a potem trzy charty z tego repozytorium: [`data`](deploy/helm/data) (Kafka i bazy), [`observability`](deploy/helm/observability) (kolektor śladów, Jaeger, cele dla Prometheusa, alerty, dashboardy) oraz [`order-platform`](deploy/helm/order-platform) (migracje, usługi, brama). Na moim komputerze trwa to około czterech minut. CI wykonuje to samo wdrożenie przy każdym pushu na `main` zmieniającym kod, charty albo skrypty ([`k8s.yml`](.github/workflows/k8s.yml)).

```mermaid
flowchart LR
    client([klient]) -->|localhost:8088| gw[Envoy Gateway<br/>HTTPRoute według ścieżki]
    subgraph przestrzeń nazw shop
      gw --> o[orders x2..5]
      gw --> i[inventory x2..5]
      gw --> p[payments x2..5]
      o --> odb[(orders-db)]
      o --> redis[(Redis<br/>flaga „wyprzedane”)]
      i --> idb[(inventory-db)]
      p --> pdb[(payments-db)]
      o & i & p <--> k{{Kafka<br/>KafkaTopic}}
    end
    strimzi[operator Strimzi] -.zarządza.-> k
    cnpg[operator CloudNativePG] -.zarządza.-> odb & idb & pdb
    subgraph przestrzenie nazw observability i monitoring
      col[kolektor OpenTelemetry] --> jaeger[Jaeger]
      prom[Prometheus<br/>alerty] --> grafana[Grafana]
    end
    o & i & p -.ślady.-> col
    prom -.odczytuje metryki.-> o & i & p
```

`export KUBECONFIG=deploy/terraform/kind/kubeconfig` daje dostęp przez kubectl, na przykład `kubectl -n shop get pods,hpa,pdb` albo `kubectl -n shop logs -l app.kubernetes.io/name=orders -f`.

## Decyzje projektowe

### Zapis w bazie i publikacja zdarzenia

**Jak zwykle bywa:** kod zapisuje zamówienie, a potem publikuje zdarzenie. Jeśli proces padnie między tymi krokami, baza mówi „złożone”, a żadna inna usługa się o tym nie dowie. Publikacja przed zapisem ma odwrotny problem.

**Jak jest tutaj:** zdarzenie trafia do tabeli `outbox_event` w tej samej transakcji co zamówienie ([`appendToOutbox`](packages/outbox/src/outbox.ts)). Relay w tej samej usłudze czyta nieopublikowane wiersze w kolejności zapisu, publikuje je i oznacza jako wysłane ([`OutboxRelay`](packages/outbox/src/relay.ts)). Zagląda do tabeli zaraz po tym, jak jego proces zatwierdzi zdarzenie, a także co 100 ms, na wypadek gdyby zdarzenie zostawił inny proces. Blokada doradcza na czas transakcji (advisory lock) sprawia, że w danej bazie pracuje naraz tylko jeden relay, więc zdarzenia jednego zamówienia nie wyprzedzają się nawet przy kilku instancjach.

**Co to daje:** żadne zdarzenie nie ginie. Ceną jest to, że zdarzenie może zostać opublikowane dwa razy: jeśli proces padnie po tym, jak Kafka przyjęła paczkę, ale przed commitem, paczka wyjdzie ponownie. [Ten test](test/outbox-and-dead-letters.int-spec.ts) symuluje awarię relaya dokładnie w tym miejscu.

NestJS ma własny pakiet do transactional outbox ([`@nestjs/outbox`](https://www.npmjs.com/package/@nestjs/outbox)). Ten napisałem ręcznie, żeby pokazać mechanizm, a tabela z pollingiem ogranicza liczbę ruchomych części. Przy większej liczbie zdarzeń przeszedłbym na change data capture (Debezium czytający log PostgreSQL), które usuwa dodatkowe zapytania.

### Ta sama wiadomość dwa razy

**Jak zwykle bywa:** konsument zakłada, że każda wiadomość przychodzi raz. Kafka dostarcza co najmniej raz: po awarii, rebalansie albo duplikacie z outboxa ta sama wiadomość przychodzi ponownie, a naiwny handler rezerwuje towar dwa razy.

**Jak jest tutaj:** każdy handler zaczyna od wpisania id wiadomości do tabeli `inbox_message` w tej samej transakcji co swój efekt ([`claimInbox`](packages/messaging/src/inbox.ts)). Drugie dostarczenie trafia na klucz główny, handler nic nie robi, a offset idzie dalej.

**Co to daje:** dostarczanie co najmniej raz, a efekt dokładnie raz. [Testy](test/inventory-concurrency.int-spec.ts) ponownie dostarczają rezerwację oraz anulowanie i sprawdzają, czy stan magazynu zmienił się tylko raz. Obie tabele są czyszczone co minutę ([`prune`](packages/outbox/src/prune.ts)): opublikowane zdarzenia po godzinie, wpisy inboxa po dziewięciu dniach. Topiki przechowują wiadomości przez siedem dni, a segment zamyka się raz na dobę. Kafka usuwa tylko zamknięte segmenty, więc wiadomość da się odczytać najwyżej przez osiem dni. Wpis w inboxie zostaje więc o dzień dłużej, niż jakakolwiek kopia wiadomości może jeszcze dotrzeć.

### Sprzedaż ostatniej sztuki

**Jak zwykle bywa:** odczyt stanu, sprawdzenie, zapis nowej wartości. Dwa żądania w tej samej chwili czytają „została 1” i obydwa ją sprzedają.

**Jak jest tutaj:** rezerwacja to jedno warunkowe polecenie na pozycję, `UPDATE stock SET available = available - $q WHERE sku = $sku AND available >= $q` ([`Reservations.reserve`](apps/inventory/src/reservations.ts)). PostgreSQL blokuje wiersz i ponownie sprawdza warunek na zatwierdzonej wartości, więc zmniejszenie stanu albo się udaje przy wystarczającym zapasie, albo nie dzieje się wcale. Wszystkie pozycje zamówienia są rezerwowane w jednej transakcji i blokowane w kolejności SKU, więc dwa zamówienia z tymi samymi produktami nie zakleszczą się nawzajem. Test wysyła 100 dwupozycyjnych zamówień, które podają te same produkty w odwrotnej kolejności. Ostatnią linią obrony jest ograniczenie `CHECK (available >= 0)`.

**Co to daje:** w [teście współbieżności](test/inventory-concurrency.int-spec.ts) 200 zamówień walczy o 10 sztuk. Dokładnie 10 zostaje zarezerwowanych, 190 odrzuconych, a stan magazynu spada do zera. Przy dużym ruchu ten jeden wiersz staje się wąskim gardłem. Zmierzą to testy obciążeniowe.

### Limit sztuk w wyprzedaży

**Jak to zwykle wygląda:** licznik sztuk w Redisie, zmniejszany przez `DECR`, zanim zamówienie zostanie zapisane. To szybkie, ale licznik i zamówienia są w dwóch różnych systemach. Awaria między zmniejszeniem licznika a zapisem sprawia, że sztuka przepada, a ponowione żądanie zabiera drugą. Gdy sztuka wróci do licznika dwa razy albo licznik zostanie ustawiony od nowa w złym momencie, da się sprzedać więcej, niż obejmowała wyprzedaż.

**Jak jest tutaj:** limit to wiersz w bazie zamówień ([`FlashSales`](apps/orders/src/flash-sales.ts)). Transakcja, która zapisuje zamówienie, odejmuje sztuki od limitu jednym warunkowym poleceniem (tak samo jak przy stanie magazynu) i zapamiętuje, ile sztuk przypadło na to zamówienie. To polecenie idzie na samym końcu transakcji, więc wiersz wyprzedaży jest zablokowany tylko przez krótką chwilę przed jej zatwierdzeniem. Kto przyjdzie po wyczerpaniu limitu, dostaje 409 z `code: sold_out` i żadne zamówienie nie powstaje, więc tłum w ogóle nie dociera do usługi magazynowej. Sztuki wracają do limitu w transakcji, która obsługuje odpowiedź magazynu, że towar ostatecznie się nie sprzedał (rezerwację odrzucono albo zwolniono po anulowaniu zamówienia). Wpis z liczbą sztuk tego zamówienia zostaje wtedy oznaczony jako zwrócony, więc sztuki wracają do limitu dokładnie raz. Redis trzyma tylko ważny przez sekundę znacznik, że wyprzedaż się skończyła ([`sold-out-hint.ts`](apps/orders/src/sold-out-hint.ts)), dzięki czemu spóźnieni kupujący dostają odmowę bez otwierania transakcji w bazie. Gdy Redis nie działa, zamówienia trafiają prosto do bazy: wynik jest ten sam, tylko odmowy przychodzą wolniej.

**Co to daje:** w [teście sagi](test/saga.int-spec.ts) 500 kupujących walczy o 100 sztuk z wyprzedaży. Powstaje dokładnie 100 zamówień, a 400 osób dostaje odmowę `sold_out`. Po odrzuceniu karty sztuka wraca do limitu dokładnie raz, ponowione żądanie dostaje w odpowiedzi to samo zamówienie i nie zabiera drugiej sztuki, a przy zatrzymanym Redisie 30 kupujących nadal kupuje łącznie dokładnie 5 sztuk z wyprzedaży. W demo 30 kupujących próbuje kupić 5 sztuk z wyprzedaży.

### Decyzja o losie zamówienia

**Jak zwykle bywa:** status zamówienia zmienia się tam, gdzie akurat obsługiwane jest zdarzenie, a reguły rozchodzą się po kilku handlerach.

**Jak jest tutaj:** sagą steruje usługa zamówień, a jej reguły to jedna czysta funkcja, [`decide(status, input)`](apps/orders/src/saga.ts), testowana bez bazy. Zdarzenia magazynu i płatności przychodzą z dwóch topików, więc mogą dotrzeć w dowolnej kolejności: płatność może zostać przetworzona przed rezerwacją, która ją wywołała. Każde wejście jest oceniane względem bieżącego stanu, a wejście, które już nie ma znaczenia, nie zmienia niczego. Na czas decyzji wiersz jest zablokowany, więc konsument i zadanie pilnujące czasu nie mogą wygrać jednocześnie.

**Co to daje:** jedno miejsce, w którym widać cały przebieg, i jasną odpowiedź na pytanie „a co, jeśli to zdarzenie przyjdzie później”. Choreografia, w której usługi reagują na siebie bez koordynatora, ma mniej centralnych elementów, ale przebieg trudniej śledzić i testować.

### Spóźniona płatność

**Jak zwykle bywa:** zamówienie czeka na płatność w nieskończoność albo limit czasu je anuluje, gdy obciążenie karty jeszcze trwa, i klient płaci za nic.

**Jak jest tutaj:** tylko usługa zamówień anuluje zamówienia, którym minął czas. Wtedy publikuje `OrderCancelled`: magazyn zwraca towar, a płatności zwracają pieniądze albo, jeśli anulowanie dotarło pierwsze, zapisują zamówienie jako pominięte, żeby za tę rezerwację nigdy nie pobrać pieniędzy. Operatora płatności nie wywołuje ani kod wewnątrz transakcji bazy, ani handler Kafki. Handler tylko zapisuje, co ma się stać (`CHARGING` albo, po anulowaniu, `REFUNDING`), i kończy pracę. Takie wiersze pobiera [worker](apps/payments/src/worker.ts), który na czas pracy bierze je w dzierżawę (lease), wywołuje operatora i zapisuje wynik. Jeśli anulowanie przyjdzie, zanim worker weźmie wiersz, do obciążenia w ogóle nie dojdzie. Anulowanie, które przyjdzie w trakcie obciążenia, zostaje odnotowane w tym wierszu, a pieniądze wracają, gdy tylko obciążenie się uda. Każdy krok zakłada na zamówienie tę samą blokadę (advisory lock), więc przy każdej kolejności zdarzeń zamówienie zawsze kończy się w jednym spójnym stanie ([`Payments`](apps/payments/src/payments.ts)). Nieudane wywołanie jest powtarzane po coraz dłuższej przerwie. Jeśli worker padnie w trakcie wywołania, jego dzierżawa wygaśnie i wywołanie powtórzy inny pod. Operator dostaje id zamówienia jako klucz idempotencji, więc obciąża tylko raz.

**Co to daje:** [test end-to-end](test/saga.int-spec.ts) składa zamówienie z płatnością, która trwa za długo, i sprawdza, czy zostało anulowane z powodem `payment_timeout`, towar wrócił na stan, a spóźniona płatność została zwrócona. [Test płatności](test/payments.int-spec.ts) wstrzymuje odpowiedź operatora i wymusza kolejno każdy możliwy układ zdarzeń: anulowanie w trakcie obciążenia, przed nim i po nim, nieudane wywołanie, awarię workera, który trzymał dzierżawę, oraz odrzuconą kartę.

### Ponowienia i dead-letter

**Jak zwykle bywa:** wiadomość, która ciągle zawodzi, jest ponawiana bez końca i blokuje partycję albo zostaje porzucona i ginie.

**Jak jest tutaj:** wiadomość, której obsługa się nie udała, jest ponawiana z wykładniczo rosnącym odstępem, domyślnie do pięciu prób. Potem trafia do `<topic>.dlq` z nagłówkami, które mówią, dlaczego, po ilu próbach oraz z której partycji i offsetu przyszła ([`EventConsumer`](packages/messaging/src/consumer.ts)). Wiadomość niepasująca do żadnego znanego kontraktu trafia tam od razu, bo ponowienie jej nie naprawi. Inaczej jest z błędem oznaczającym chwilową niedostępność bazy albo sieci: taka wiadomość jest ponawiana do skutku, w odstępach nie dłuższych niż pięć sekund, bo wysłanie kompensacji do dead-letter w trakcie dziesięciosekundowego restartu bazy zostawiłoby sagę w połowie ([`isTransient`](packages/messaging/src/transient.ts)). Handler nie czeka na ponowienie: konsument wstrzymuje partycję tej wiadomości i cofa do niej odczyt, a po upływie odstępu wznawia partycję. Handler, który czekałby w miejscu, zatrzymałby w tym kliencie nie tylko swoją partycję, bo klient pobiera nowe wiadomości tylko wtedy, gdy żaden handler nie pracuje, a na rebalans reaguje tylko w trakcie pobierania.

**Co to daje:** kolejność zdarzeń zamówienia jest zachowana i nic nie znika po cichu. Zawodząca wiadomość wstrzymuje tylko swoją partycję, czyli jedną szóstą zamówień (head-of-line blocking), a pozostałe partycje pracują dalej i rebalans przebiega normalnie. W [teście](test/outbox-and-dead-letters.int-spec.ts) jedna wiadomość raz po raz kończy się błędem. W tym czasie wiadomość z innej partycji musi zostać obsłużona, a nowy konsument musi dołączyć do grupy. Dlatego handlery wykonują tylko krótkie operacje na bazie: operatora płatności wywołuje worker, a powolne zadania, takie jak wysyłka e-maili, powinny trafiać do kolejki zadań, w której każdą wiadomość ponawia się osobno. Do tego posłuży RabbitMQ w jednym z kolejnych etapów.

### Kontrakty zdarzeń

Zdarzenia mają wersje (`OrderPlaced@1`) i są walidowane Zodem po obu stronach ([`events.ts`](packages/contracts/src/events.ts)). Zapisane przykłady każdego zdarzenia leżą w [`fixtures`](packages/contracts/fixtures), a [test](packages/contracts/src/envelope.spec.ts) sprawdza, czy obecne schematy nadal odczytują je wszystkie. Dzięki temu zmiana schematu nie wyśle po wdrożeniu prawdziwych wiadomości do dead-letter.

### Ponowione żądanie: Idempotency-Key

`POST /orders` wymaga nagłówka `Idempotency-Key`. Klucz obowiązuje w obrębie klienta. Ten sam klient z tym samym kluczem i tym samym body dostaje zamówienie utworzone za pierwszym razem (200 zamiast 201). Inne body przy tym samym kluczu to błąd klienta, na który serwer odpowiada 409. Gdy identyczne żądania przyjdą naraz, wyścig rozstrzyga unikalny indeks na `(customer_id, idempotency_key)` ([`OrdersService.place`](apps/orders/src/orders.service.ts)). [Test sagi](test/saga.int-spec.ts) wysyła osiem takich żądań równolegle i dostaje jedno zamówienie.

### Klient Kafki

Usługi korzystają z [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript) opakowanego we własny, mały moduł ([`packages/messaging`](packages/messaging/src)). Transport Kafki wbudowany w NestJS opiera się na `kafkajs`, którego ostatnie wydanie ukazało się w lutym 2023. Producent jest idempotentny, więc ponowienie wewnątrz klienta nie zdubluje ani nie przestawi wiadomości w partycji.

### Jedno zamówienie w trzech usługach

**Jak zwykle bywa:** automatyczna instrumentacja OpenTelemetry śledzi wywołania HTTP między usługami, a kontekst śladu przekazuje w nagłówku. Tutaj usługi nigdy nie wywołują się nawzajem: zamówienie wędruje między nimi jako zdarzenia, przez tabelę outbox i Kafkę, a część kroków wykonują później osobne pętle działające w tle, więc ślad urwałby się na pierwszym zdarzeniu. Używany tu klient Kafki nie ma żadnej instrumentacji.

**Jak jest tutaj:** kontekst śladu wędruje razem z każdym krokiem zamówienia ([`packages/telemetry`](packages/telemetry/src)). Span żądania przejmuje kontekst z nagłówka `traceparent` wywołującego, a identyfikator śladu wraca w nagłówku `X-Trace-Id`. `appendToOutbox` zapisuje `traceparent` wywołującego w zdarzeniu. Relay publikuje każde zdarzenie w spanie producenta podpiętym pod ten kontekst i przekazuje ten span w nagłówku wiadomości Kafki. Konsument wykonuje handler w spanie konsumenta, który przejmuje kontekst z tego nagłówka, więc zdarzenia zapisane przez handler niosą ślad dalej. Kroki, które czekają w tabeli, też go zachowują: worker płatności kontynuuje ślad zapisany w wierszu płatności, a zadanie pilnujące czasu ślad zapisany w zamówieniu. Prisma tworzy własne spany, więc każde zapytanie widać pod krokiem, który je wykonał. Spany są wysyłane przez OTLP tylko wtedy, gdy ustawiono `OTEL_EXPORTER_OTLP_ENDPOINT`. W Compose trafiają do Jaegera.

**Co to daje:** jeden ślad na zamówienie, od `POST /orders` przez każdą grupę konsumentów aż do zwrotu spóźnionego obciążenia. Demo wypisuje odnośnik do takiego śladu dla zamówienia ze spóźnioną płatnością. [Test sagi](test/saga.int-spec.ts) składa zamówienie ze znanym identyfikatorem śladu i sprawdza, czy są w nim spany żądania, zdarzeń ze wszystkich trzech topików, trzech grup konsumentów i workera płatności.

### Co mierzą usługi

Każda usługa udostępnia metryki Prometheusa pod `GET /metrics` ([`metrics.ts`](packages/telemetry/src/metrics.ts)). Są wśród nich czas obsługi żądań w podziale na szablony tras (a nie na pełne adresy, bo każde zamówienie dawałoby osobną serię), próby obsługi wiadomości według zdarzenia i wyniku (obsłużona, ponowiona, wysłana do dead-letter) razem z ich czasem, duplikaty pominięte przez inbox i opublikowane zdarzenia. Do tego dochodzą zaległości outboxa i wiek najstarszego zdarzenia, zamówienia według stanu końcowego razem z czasem sagi, wywołania operatora płatności według wyniku oraz płatności czekające na wysłanie do operatora. Każdy pod co pięć sekund odczytuje zaległości z bazy, więc wszystkie pody jednej usługi podają tę samą wartość.

### Obserwowanie systemu na klastrze

**Jak to zwykle wygląda:** dashboard pełen wykresów CPU i pamięci, a alerty ustawione na tych samych metrykach. Tyle że obciążony pod wcale nie musi szkodzić klientowi, a konsument, który przestał działać, nie raportuje już niczego, więc jego własna metryka lagu milknie dokładnie wtedy, gdy jest najbardziej potrzebna.

**Jak jest tutaj:** Prometheus co pięć sekund odczytuje `/metrics` każdego poda ([`monitors.yaml`](deploy/helm/observability/templates/monitors.yaml)). Lag konsumentów pochodzi od brokerów, a nie od samych konsumentów: komponent extra metrics ze Strimziego odczytuje zatwierdzone offsety trzech grup konsumentów, więc lag konsumenta, który przestał działać, nadal rośnie. Proxy Envoy w bramie raportują kody odpowiedzi, które naprawdę dostali klienci, także błędy zwrócone przez samego Envoya. [Alerty](deploy/helm/observability/rules/alerts.yaml) dotyczą objawów, które odczułby klient: grupa konsumentów zostaje w tyle, usługa przestaje ponawiać wiadomość i odkłada ją do dead-letter, zdarzenie zbyt długo czeka w outboxie, płatność zbyt długo czeka na operatora albo brama zwraca zbyt wiele błędów 5xx. Każdy alert ma [testy jednostkowe](deploy/helm/observability/rules/alerts.test.yaml), które `promtool` uruchamia w CI na przykładowych seriach danych: przy jednych alert musi się włączyć, przy innych nie może. Dwa dashboardy Grafany, przepływ zamówień oraz Kafka z outboxami, są plikami JSON w charcie. Usługi wysyłają spany do kolektora OpenTelemetry, który przekazuje je do Jaegera. `otel.sampleRatio` w charcie pozwala zachować ślady tylko części zamówień. Zachowany ślad ma wtedy spany ze wszystkich usług, bo decyzja o jego zachowaniu przechodzi razem z zamówieniem przez wszystkie usługi.

**Co to daje:** [pipeline klastra](scripts/k8s-observability.ts) sprawdza po demo, że Prometheus odczytuje metryki z każdego poda usług, z eksportera lagu i z bramy, że Prometheus wczytał wszystkie pięć alertów i po bezawaryjnym przebiegu demo żaden się nie włącza, że Grafana udostępnia oba dashboardy i że Jaeger przechowuje ślad obejmujący wszystkie trzy usługi.

### Kafka i bazy na Kubernetesie: operatory zamiast ręcznych StatefulSetów

**Jak zwykle bywa:** Kafka i PostgreSQL są instalowane z ogólnych chartów, topiki zakłada ta aplikacja, która wystartuje pierwsza, a przełączaniem awaryjnym, aktualizacjami i hasłami zajmują się własne skrypty.

**Jak jest tutaj:** [Strimzi](https://strimzi.io/) uruchamia Kafkę w trybie KRaft, a [CloudNativePG](https://cloudnative-pg.io/) osobny klaster PostgreSQL dla każdej usługi. Kafka i bazy są zadeklarowane jako zasoby w [charcie `data`](deploy/helm/data/templates): `Kafka`, `KafkaNodePool`, `KafkaTopic` dla każdego topiku i topiku dead-letter oraz `Cluster` dla każdej bazy. Usługi nie zakładają już topików (`KAFKA_CREATE_TOPICS=false`), a adres bazy czytają z Secretu, który zapisuje operator.

**Co to daje:** partycje, retencja i replikacja leżą w repozytorium obok kodu. Przy nowej instalacji `kafka.replicas: 3` daje każdemu topikowi trzy repliki i `min.insync.replicas` 2 (zmiana na działającym klastrze wymaga też przeniesienia partycji, którego ta konfiguracja nie obejmuje). Domyślnie, lokalnie i w CI, działa jeden broker, żeby całość zmieściła się na maszynie GitHuba.

### Migracje przed nowym kodem

**Jak zwykle bywa:** aplikacja migruje bazę przy starcie. Gdy naraz startują dwie repliki, obie próbują migrować, a nieudana migracja wygląda jak pętla restartów.

**Jak jest tutaj:** [Job](deploy/helm/order-platform/templates/migrations.yaml) uruchamia `prisma migrate deploy` jako hook Helma `pre-install` i `pre-upgrade`. Nowe pody startują dopiero, gdy schemat jest gotowy, a nieudana migracja zatrzymuje wydanie, zanim zmieni się jakikolwiek pod. Migracje tylko rozszerzają schemat (expand), a usunięcia (contract) czekają na kolejne wydanie, bo w trakcie aktualizacji stare pody nadal obsługują ruch. Job korzysta z osobnego obrazu `migrate` z Prisma CLI i migracjami wszystkich trzech usług ([`Dockerfile`](Dockerfile)), więc obrazy usług mają tylko produkcyjne zależności: 534 MB zamiast 974 MB, z czego 333 MB to bazowy obraz Node.js. W Compose to samo robi usługa `*-migrate`, na którą czeka każda usługa.

### Zamykanie bez utraty pracy

**Jak zwykle bywa:** Kubernetes wysyła SIGTERM, gdy load balancer wciąż kieruje ruch do poda, proces kończy się w połowie wiadomości i każde wdrożenie kosztuje kilka nieudanych żądań.

**Jak jest tutaj:** każdy pod najpierw czeka pięć sekund w hooku `preStop`, żeby brama przestała kierować do niego ruch. Po SIGTERM aplikacja zamyka serwer HTTP, zatrzymuje konsumenta Kafki po bieżącej wiadomości, zatwierdza offsety i przez najwyżej pięć sekund publikuje to, co zostało w outboxie. Resztę wyśle inna instancja ([`EventRuntime.stop`](packages/outbox/src/runtime.ts)). Aktualizacja najpierw dodaje nowy pod, a dopiero potem usuwa stary (`maxUnavailable: 0`). Deployment zostawia liczbę replik autoskalerowi, więc aktualizacja nie zmniejsza usługi, którą autoskaler rozbudował. Nowy pod jest gotowy dopiero wtedy, gdy jego konsument dostał partycje. PodDisruptionBudget zostawia przy opróżnianiu węzła co najmniej jeden pod każdej usługi. Działa tylko w usługach z więcej niż jednym podem, bo inaczej blokowałby każde opróżnianie. Pody działają bez roota i z systemem plików tylko do odczytu.

**Co to daje:** [`under-load.ts`](scripts/under-load.ts) składa zamówienia przez bramę, dopóki trwa podane polecenie, i kończy się błędem, jeśli choć jedno żądanie nie dostało 201, choć jedno zamówienie nie dostało statusu CONFIRMED z jedną udaną płatnością albo stan magazynu nie spadł dokładnie o liczbę zamówień. CI uruchamia go w trakcie aktualizacji wszystkich trzech usług i w trakcie [znikania po jednym podzie każdej usługi](scripts/k8s-kill-pods.sh): pody zamówień i magazynu są usuwane normalnie, a kontener płatności jest zabijany sygnałem SIGKILL na swoim węźle, jak przy awarii. Zabity konsument trzyma swoje partycje, dopóki nie wygaśnie jego sesja (tutaj 10 s), więc w tym przebiegu skrypt przyjmuje też zamówienia anulowane po przekroczeniu czasu sagi, jeśli ich płatność została zwrócona albo pominięta, a towar wrócił na stan. W dotychczasowych przebiegach i tak wszystkie zamówienia zostały potwierdzone.

### Kto może rozmawiać z kim

**Jak zwykle bywa:** każdy pod w klastrze może otworzyć połączenie z każdą bazą.

**Jak jest tutaj:** polityki NetworkPolicy ([usługi](deploy/helm/order-platform/templates/services.yaml), [bazy](deploy/helm/data/templates/postgres.yaml)) pozwalają bramie łączyć się z usługami, każdej usłudze tylko z własną bazą i z Kafką, a każdej bazie przyjmować połączenia tylko od swojej usługi, swoich replik i operatora. Z `networkPolicyPeers` ustawionych na listenerze Kafki Strimzi tworzy osobną politykę NetworkPolicy. Redis przyjmuje połączenia tylko od usługi zamówień, z hasłem generowanym i zapisywanym w Secrecie ([`redis.yaml`](deploy/helm/data/templates/redis.yaml)). Usługi w ogóle nie wywołują się nawzajem, więc ruch między nimi jest zablokowany. Kafka sprawdza też, kto się łączy: każda usługa loguje się przez SCRAM-SHA-512 jako własny `KafkaUser`. Jego ACL pozwalają pisać tylko do własnego topiku i do topików dead-letter tych topików, które czyta, czytać tylko topiki, które konsumuje, i używać tylko własnej grupy konsumentów ([`users.yaml`](deploy/helm/data/templates/users.yaml)). Operator Strimzi generuje hasła i zapisuje je w Secretach, z których czytają je pody. Z superużytkownika `ops` korzysta skrypt [`kafka-cli.sh`](scripts/kafka-cli.sh), który uruchamia narzędzia Kafki w podzie brokera, na przykład `scripts/kafka-cli.sh kafka-consumer-groups.sh --describe --group payments`.

**Co to daje:** nawet luka albo wyciek hasła w usłudze zamówień nie daje dostępu do danych płatności. [`k8s-isolation.sh`](scripts/k8s-isolation.sh) sprawdza w CI obie strony: z poda zamówień, który ma własne reguły ruchu wychodzącego, i z gołego poda platformy bez reguł ruchu wychodzącego, którego bazy i usługi i tak nie wpuszczają. Próbuje też pisać do topiku płatności jako usługa magazynu, na co Kafka nie pozwala, i bez logowania: wtedy Kafka zrywa połączenie albo nie odpowiada.

### Ruch z zewnątrz: Gateway API

Usługi stoją za [Envoy Gateway](https://gateway.envoyproxy.io/) skonfigurowanym przez Gateway API Kubernetesa ([`gateway.yaml`](deploy/helm/order-platform/templates/gateway.yaml)): jeden `Gateway` i po jednym `HTTPRoute` na usługę, z podziałem według ścieżki. Gateway API zastępuje Ingress, a reguły ruchu należą do zespołów, które są właścicielami usług. kind nie ma load balancera, więc proxy jest wystawione na porcie węzła zmapowanym na `localhost:8088`.

### Klaster jako kod

[Konfiguracja Terraform](deploy/terraform/kind/main.tf) tworzy klaster kind i wszystkie wydania Helm, z przypiętymi wersjami providerów, chartów i obrazu węzła. Helm czeka na Deploymenty i Joby, ale nie na zasoby niestandardowe (custom resources) tworzone przez operatory, więc Terraform jawnie czeka, aż Kafka, topiki i bazy zgłoszą gotowość, i dopiero wtedy instaluje usługi. Obrazy dostają tag z hasha swoich warstw i konfiguracji ([`k8s-up.sh`](scripts/k8s-up.sh)), więc zmieniony obraz zawsze trafia do klastra, a przebudowany bez zmian nie.

## Jak sprawdzam zmianę

| Pytanie                                                                                       | Skąd odpowiedź                                                                                                                                            |
| --------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Czy saga podejmuje dobrą decyzję dla każdego stanu i wejścia?                                 | [Testy jednostkowe `decide`](apps/orders/src/saga.spec.ts)                                                                                                |
| Czy dwóch kupujących może wziąć tę samą ostatnią sztukę?                                      | [200 równoległych rezerwacji na prawdziwym PostgreSQL](test/inventory-concurrency.int-spec.ts)                                                            |
| Czy da się sprzedać więcej, niż wynosi limit wyprzedaży?                                      | [500 kupujących na 100 sztuk, odrzucona karta, ponowione żądanie i zatrzymany Redis](test/saga.int-spec.ts)                                               |
| Czy dwie instancje relay publikują w złej kolejności?                                         | [Dwa relaye czytające jedną bazę](test/outbox-and-dead-letters.int-spec.ts)                                                                               |
| Czy po awarii zdarzenie ginie albo jego efekt powtarza się dwa razy?                          | [Relay zabity między publikacją a commitem, potem inbox](test/outbox-and-dead-letters.int-spec.ts)                                                        |
| Czy zatruta wiadomość zatrzymuje konsumenta?                                                  | [Test dead-letter z zawodzącym handlerem i niepoprawnym JSON-em](test/outbox-and-dead-letters.int-spec.ts)                                                |
| Czy przy awarii bazy kompensacje trafiają do dead-letter?                                     | [Handler zgłaszający błąd niedostępnej bazy dłużej, niż pozwala limit prób](test/outbox-and-dead-letters.int-spec.ts)                                     |
| Czy jedna zawodząca wiadomość zatrzymuje pozostałe partycje w podzie?                         | [Wiadomość, która ciągle zawodzi, a obok wiadomość z innej partycji i nowy konsument w grupie](test/outbox-and-dead-letters.int-spec.ts)                  |
| Czy anulowanie w trakcie wolnego obciążenia może skończyć się pobraniem pieniędzy bez zwrotu? | [Płatności ze wstrzymaną odpowiedzią operatora](test/payments.int-spec.ts)                                                                                |
| Czy obciążenie ginie, gdy worker padnie w trakcie wywołania?                                  | [Dzierżawa wzięta i nigdy niezwolniona, potem inny worker](test/payments.int-spec.ts)                                                                     |
| Czy trzy usługi zgadzają się co do każdego wyniku?                                            | [Test sagi: trzy aplikacje NestJS, PostgreSQL i Kafka w Testcontainers](test/saga.int-spec.ts)                                                            |
| Czy jedno zamówienie da się prześledzić we wszystkich trzech usługach?                        | [Zamówienie wysłane ze znanym identyfikatorem śladu, potem jego spany i metryki](test/saga.int-spec.ts)                                                   |
| Czy spakowany system działa?                                                                  | CI uruchamia stos z Docker Compose i puszcza na nim [demo](scripts/demo.ts)                                                                               |
| Czy system przetrwa aktualizację i usuwanie podów?                                            | [Zamówienia składane w trakcie aktualizacji i usuwania podów, a potem sprawdzane](scripts/under-load.ts), w [pipeline klastra](.github/workflows/k8s.yml) |
| Czy jedna usługa może sięgnąć do bazy innej usługi?                                           | [Próby połączeń z poda zamówień i z gołego poda](scripts/k8s-isolation.sh), w tym samym pipeline                                                          |
| Czy jedna usługa może pisać do topiku innej usługi?                                           | [Zapis do topiku płatności jako usługa magazynu i bez logowania](scripts/k8s-isolation.sh), w tym samym pipeline                                          |
| Czy alert włącza się wtedy, kiedy powinien, i tylko wtedy?                                    | [Testy jednostkowe reguł w promtool](deploy/helm/observability/rules/alerts.test.yaml), w CI                                                              |
| Czy klaster zbiera to, co raportują usługi?                                                   | [Cele Prometheusa, wczytane alerty, dashboardy i ślad z trzech usług](scripts/k8s-observability.ts), w pipeline klastra                                   |

CI ([`ci.yml`](.github/workflows/ci.yml)) sprawdza formatowanie i typy, uruchamia linter, testy jednostkowe i integracyjne oraz demo na kontenerach, renderuje charty Helm i uruchamia testy jednostkowe reguł alertów. Obrazy skanuje Trivy, a potem CI wysyła je do GitHub Container Registry: obrazy trzech usług i `migrate` dostają tag z SHA commita, tag `main` dla najnowszego buildu gałęzi i numer wersji przy wydaniu. Obraz można pobrać na przykład poleceniem `docker pull ghcr.io/michalsalek/ecommerce-order-platform/orders:main`. CodeQL skanuje kod. Drugi pipeline ([`k8s.yml`](.github/workflows/k8s.yml)) tworzy Terraformem klaster kind i uruchamia na nim demo oraz sprawdzenie obserwowalności i izolacji, a w trakcie składania zamówień aktualizuje i usuwa pody.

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

- Wszędzie działa jeden broker Kafki. W Compose trzy bazy dzieli jeden serwer PostgreSQL, a na kind każda baza ma jedną instancję. Charty pozwalają ustawić więcej (`kafka.replicas`, `postgres.instances`), ale przełączanie awaryjne brokera i bazy nie jest jeszcze sprawdzane.
- Autoskaler skaluje według CPU. Dla konsumentów lepszym sygnałem jest lag. Prometheus już go zbiera, ale skalowanie według niego wymaga adaptera metryk (KEDA albo prometheus-adapter), którego klaster nie ma.
- Prometheus przechowuje metryki przez jeden dzień, a Jaeger trzyma ślady w pamięci do restartu poda. Alerty nie są nigdzie wysyłane, widać je tylko w Prometheusie.
- Konsumenci korzystają z klasycznego protokołu grup Kafki: przy domyślnym przydziale partycji typu eager każdy dodany albo usunięty pod na kilka sekund wstrzymuje partycje grupy na czas rebalansu. Dlatego na Kubernetesie zamówienie czeka do 10 s, a nie 5 s jak w demo na Compose, przy których część zamówień w trakcie aktualizacji klastra została anulowana. Nowszy protokół konsumenta (KIP-848) rebalansuje bez zatrzymywania grupy, ale nie jest jeszcze wypróbowany.
- Ruch wewnątrz klastra nie jest szyfrowany: klienci Kafki logują się przez SCRAM na listenerze bez TLS, a klaster nie ma service mesh. W stosie Compose Kafka w ogóle nie wymaga logowania.
- Operator płatności jest atrapą. Atrapa przechowuje rekordy idempotencji w tabeli bazy płatności, a prawdziwy operator trzyma je u siebie.
- W v0.2.1 i v0.2.2 zmienił się sposób, w jaki usługa płatności zapisuje i wykonuje obciążenie. Starsze pody nie znają nowych stanów i kroków, więc działające wydanie v0.2.0 albo v0.2.1 trzeba aktualizować po zatrzymaniu usługi płatności ([migracja 0002](apps/payments/prisma/migrations/0002_charge_outside_transaction/migration.sql), [migracja 0003](apps/payments/prisma/migrations/0003_settle_in_worker/migration.sql)). Nowej instalacji to nie dotyczy.
- Aktualizacja działającego klastra z v0.2.1 do v0.2.2 odcina też usługi od Kafki na kilka minut: broker zaczyna wymagać logowania, zanim nowe pody dostaną dane logowania, a zamówienia złożone w tym czasie kończą się przekroczeniem czasu. Stos Compose uruchomiony przed v0.2.2 zachowuje stare ustawienia topików, dopóki nie zostanie utworzony od nowa po `docker compose down`.
- `npm audit` zgłasza podatności pakietu `tar`, którego instalator klienta Kafki (node-pre-gyp) używa do rozpakowania gotowej binarki klienta pobranej z jego wydań na GitHubie. node-pre-gyp wymaga tar 7, poprawionej wersji 7.x nie ma, a tar 8 psuje instalację. W obrazach nie ma pakietu tar.
- Wyprzedaż w demo pokazuje poprawność, nie przepustowość. Testy obciążeniowe z zapisanymi wynikami przyjdą w kolejnym etapie.
- Nie ma jeszcze uwierzytelniania. Endpoint ustawiający stan magazynu to narzędzie operatora na potrzeby demo.

## Dalej

Następne będą zapisane eksperymenty obciążeniowe (wyprzedaż z limitem i bez, więcej konsumentów, aktualizacja i zabity konsument pod obciążeniem) oraz nowszy protokół grup konsumentów w Kafce (KIP-848), a na końcu API GraphQL ze statusem zamówienia na żywo, kolejka e-maili na RabbitMQ i mały panel w Next.js.

## Licencja

MIT
