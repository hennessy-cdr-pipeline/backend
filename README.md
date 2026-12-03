# CDR generator

Запустите из каталога `backend`:

```bash
go run ./cmd/generator
```

По умолчанию генератор создаёт 10 записей в `cdr_report.csv`, используя справочник `data/subscribers.csv`.

Параметры можно задать так:

```bash
go run ./cmd/generator -count 100 -out result.csv -subscribers data/subscribers.csv
```

Чтобы задать количество звонков и SMS по отдельности:

```bash
go run ./cmd/generator -voice-count 70 -sms-count 30 -out result.csv
```

Без этих флагов `-count` задаёт общий объём, который делится примерно поровну. При нечётном объёме дополнительная запись — звонок. Если указан только один из флагов `-voice-count` и `-sms-count`, для второго потока создаётся 5 записей. Значение `0` отключает соответствующий поток. Используйте `-count` или флаги отдельных потоков.

Для повторения того же набора записей укажите тот же seed:

```bash
go run ./cmd/generator -count 100 -seed 42 -out result.csv
```

По умолчанию используется seed `42`.

## Генератор местоположений

Из каталога `backend` запустите:

```bash
go run ./cmd/location-generator
```

Будет создан `locations.csv` с 10 000 строками. Количество, имя файла и seed можно задать флагами:

```bash
go run ./cmd/location-generator -count 20000 -out locations.csv -seed 42
```

CSV связывает LAC и cell ID с сетевым элементом, charging ID, source file, временем поступления и часовым поясом. Offset в `ingest_time` соответствует значению `time_zone`.

На данный момент генерация абсолютно тупая. Пойдёт для начала работы над медиацией
