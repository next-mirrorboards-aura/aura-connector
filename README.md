# aura-connector

Łącznik komórki (FW-182, FW-338). Program usługi woła inne usługi tylko przez niego, a łącznik przepuszcza
wywołania z listy połączeń, którą osoba zatwierdziła przy wdrożeniu. Klucz podpisu usługi zna łącznik,
a program nie. Łącznik ma tylko komórka usługi z niepustą listą.

**Ta wersja nie wysyła jeszcze żadnego wywołania.** Przyjmuje klucze, sprawdza wywołania programu i każdemu
odmawia. Wywołanie, które byłoby przepuszczone, dostaje `not_sending`: nic nie wyszło, a wołana usługa nie ma
z tym nic wspólnego.

To biblioteka. Program łącznika w komórce buduje aura-cell (`aura-cell connector`), więc komórka ma jeden obraz.

## Gniazda

| Gniazdo | Kto po drugiej stronie | Co |
|---|---|---|
| `keys.sock` | aura-cell | klucze usługi i lista połączeń; każda dostawa zastępuje całą poprzednią |
| `connector.sock` | program, użytkownik 64793 | wywołania |

O tym, kto jest po drugiej stronie, mówi jądro (`SO_PEERCRED`). Inny użytkownik nie dostaje ani bajtu.

## Klucze

- Są tylko w pamięci. Znikają po terminie z dostawy (najwyżej 7 dni, FW-333), z końcem łącza z aura-cell i gdy
  komórka je odwoła.
- Każdy zasób z listy jest w dostawie dokładnie raz: z kluczem, z powodem odmowy albo jako zasób bez klucza.
  Część, która nie zgadza się z listą, najmem albo tożsamością usługi, jest odrzucana w całości.
- Podpisu delegacji łącznik nie sprawdza: klucz tożsamości zna tylko łańcuch, a sprawdza go strażnik wołanej usługi.

## Wywołanie z programu

Zwykłe wywołanie Connect po HTTP/1.1 na gnieździe `connector.sock`:

```text
POST /aura.xs3.v1.Bucket/GetObject HTTP/1.1
Host: aura-connector
Aura-Connection: files
Content-Type: application/proto
Content-Length: 12
```

`Aura-Connection` to nazwa połączenia z listy. Bez strumieni, kompresji, trailerów i parametrów w ścieżce.

Każda odmowa łącznika ma nagłówek `Aura-Connect-Refusal` i znaczy, że nic nie zostało wysłane. Żądanie, które
nie jest poprawnym HTTP/1.1, dostaje samo `400` albo `431` bez tego nagłówka:

| Odmowa | Status | Kiedy |
|---|---|---|
| `request`, `host`, `origin` | 400 | wywołanie ma inny kształt niż wyżej |
| `not_listed` | 403 | na liście nie ma takiego połączenia albo takiej metody |
| `withheld` | 403 | usługa kluczy nie wydała kluczy zasobu; powód jest w treści |
| `not_ready` | 503 | łącznik czeka na klucze albo ich termin minął (`keys_expired`) |
| `not_sending` | 501 | ta wersja łącznika nie wysyła wywołań |
| `busy` | 429 | program ma otwarte 64 połączenia |

Sprawdzenia idą w tej kolejności: kształt, host, `Origin`, klucze, lista. Do żadnego łącznik nie czyta ciała.
