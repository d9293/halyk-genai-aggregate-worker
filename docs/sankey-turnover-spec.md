# Техническая спецификация: Диаграмма SanKey «Перетоки оборотов между БВУ»

## 1. Общее описание

Функционал расчёта и отображения диаграммы SanKey с кредитовыми оборотами клиентов
(продукты Halyk) между банками (БВУ) в разрезе годов. Диаграмма отображает узлы банков
по годам (ТОП5 банков) и потоки перетоков оборотов между банками и годами.

**Стек:** Backend — Go, BPM — Camunda 7, Frontend — React, БД — PostgreSQL.

## 2. Источники данных

### 2.1. Выборка клиентов — Camunda

- `processDefinitionKey`: `GenAiCommitteeKD` (подпроцесс в основной заявке)
- Переменная процесса: `divisionClients`

Структура переменной:

```json
{
  "gkBin": "031040008002",
  "allCompanies": 1,
  "allDivisions": 1,
  "divisions": [
    {
      "name": "test name",
      "clients": [
        {
          "clientCode": "123456.123456",
          "clientBin": "031040008002",
          "clientName": "client name",
          "isMain": true
        }
      ]
    }
  ]
}
```

**Правила обработки:**

- Поля `gkBin`, `allCompanies`, `allDivisions`, `isMain` — игнорируются.
- Список БИН для фильтрации = все `clientBin` из всех `divisions[].clients[]` (дедупликация на усмотрение разработчика).
- Ожидаемый размер списка: < 100, максимум 1000 → допустим `IN (...)` в SQL.

### 2.2. Обороты — витрина `dm.v_bs_transaction_info` (PostgreSQL)

| # | Поле | Тип | Использование |
|---|---|---|---|
| 1 | `date_value` | date | год для агрегации |
| 6 | `amount_dt_nat` | numeric | сумма (если банк получателя ≠ HSBKKZKX) |
| 8 | `amount_kt_nat` | numeric | сумма (если банк получателя = HSBKKZKX) |
| 12 | `payer_bank_name` | varchar(200) | «from» в flows |
| 13 | `recipient_biniin` | varchar(50) | фильтр по выборке клиентов |
| 15 | `recipient_bank` | varchar(50) | BIC, проверка `= HSBKKZKX` |
| 16 | `recipient_bank_name` | varchar(200) | группировка банков |

Не используемые поля: `date_change`, `biniin`, `currency`, `amount_dt`, `amount_kt`,
`payer_biniin`, `payer_name`, `payer_bank`, `recipient_name`, `knp`, `knp_name`,
`payment_purpose`, `sign_internet_div`.

**Допущения по данным:**

- Валюта — только национальная.
- Строки с суммой 0 допустимы (не влияют на итог).
- Выбор поля суммы (`amount_kt_nat` / `amount_dt_nat`) определяется **только банком получателя**:
  - `recipient_bank = 'HSBKKZKX'` → `amount_kt_nat`
  - иначе → `amount_dt_nat`
- Группировка по `recipient_bank_name`; данные предположительно из справочника (Кольвир),
  нормализация названий на старте не требуется.

## 3. Логика расчёта

### 3.1. Датасет 1 — `values` (обороты по банкам, ТОП5)

1. Фильтр: `recipient_biniin IN (список БИН из divisionClients)`.
2. Агрегация: по `recipient_bank_name`.
3. Агрегация: по `date_value` (только год).
4. Сумма: по правилу из п. 2.2 (HSBKKZKX → `amount_kt_nat`, иначе → `amount_dt_nat`).
5. ТОП5 банков: ранжирование по сумме оборотов **за самый последний год, ближайший к текущей дате**.
6. Итог: 5 банков × годы.

Пример:

```json
"values": {
  "halyk": { "2023": 2900, "2024": 2900, "2025": 1800 },
  "bcc":   { "2023": 800, "2024": 600, "2025": 600 },
  "forte": { "2023": 0, "2024": 200, "2025": 400 }
}
```

### 3.2. Датасет 2 — `flows` (перетоки между банками)

1. Фильтр: `recipient_biniin IN (список БИН)`.
2. Фильтр: `recipient_bank_name IN (ТОП5 из п. 3.1)` — банк получателя всегда из ТОП5
   (строим кредитовые обороты, банк определяется по получателю).
3. Агрегация: по уникальным парам `payer_bank_name` + `recipient_bank_name`.
4. Агрегация: по `date_value` (год).
5. Сумма: по правилу из п. 2.2.
6. Связка годов: из года операции `Y` формируется пара `fromYear = Y`, `toYear = Y + 1`
   (напр. 2023 → пара 2023–2024).
7. Внутренние перетоки (halyk → halyk) **не исключаются**, если банк получателя входит в ТОП5.
8. Потоки формируют ширину линий SanKey.

Пример:

```json
"flows": [
  { "from": "halyk", "to": "halyk", "fromYear": 2023, "toYear": 2024, "value": 1200 },
  { "from": "kaspi", "to": "kaspi", "fromYear": 2023, "toYear": 2024, "value": 600 },
  { "from": "kaspi", "to": "forte", "fromYear": 2023, "toYear": 2024, "value": 200 },
  { "from": "halyk", "to": "halyk", "fromYear": 2024, "toYear": 2025, "value": 1500 },
  { "from": "kaspi", "to": "kaspi", "fromYear": 2024, "toYear": 2025, "value": 600 },
  { "from": "kaspi", "to": "halyk", "fromYear": 2024, "toYear": 2025, "value": 100 },
  { "from": "forte", "to": "forte", "fromYear": 2024, "toYear": 2025, "value": 300 }
]
```

## 4. Реализация — Camunda worker (Go)

- Go-воркер, подписанный на задачу (external task) в процессе `GenAiCommitteeKD`.
- Шаги:
  1. Читать переменную `divisionClients` из задачи/процесса.
  2. Собрать список БИН.
  3. Выполнить расчёты п. 3.1 и 3.2 по витрине `dm.v_bs_transaction_info`.
  4. Сформировать JSON-ответ и положить в переменную процесса.
- Имя выходной переменной: `sankeyTurnoverData` *(предложение, разработчик может изменить)*.

### Контракт выходного JSON (задан фронтом)

```json
{
  "years": [2023, 2024, 2025],
  "banks": [
    { "key": "halyk", "name": "Halyk Bank" },
    { "key": "kaspi", "name": "Kaspi Bank" },
    { "key": "forte", "name": "Forte Bank" }
  ],
  "values": {
    "halyk": { "2023": 1200, "2024": 1500, "2025": 1800 },
    "kaspi": { "2023": 800, "2024": 700, "2025": 600 },
    "forte": { "2023": 0, "2024": 300, "2025": 400 }
  },
  "flows": [
    { "from": "halyk", "to": "halyk", "fromYear": 2023, "toYear": 2024, "value": 1200 }
  ]
}
```

- `banks` — ТОП5 банков (key — нормализованный ключ, name — `recipient_bank_name`).
- `values` — суммы по банкам и годам (все года, присутствующие в данных).
- `flows` — перетоки парами годов.

## 5. Frontend (React)

- Визуализация SanKey: узлы банков по годам (колонки), ширина потоков = `value` из `flows`.
- Пример визуала: узлы «Halyk», «Bank Center Credit», «ForteBank» по колонкам 2024/2025/2026
  с подписями сумм и потоками между годами.

## 6. Edge cases

- Данных по клиенту нет / банков < 5 → отображаем фактическое количество (до 5).
- Пустая переменная `divisionClients` / недоступность витрины → обработка ошибок
  на усмотрение разработчика (п. 7).

## 7. НФТ

- Обработка ошибок, retry, логирование, авторизация, SLA — на усмотрение разработчика
  (приняты стандартные практики команды).
