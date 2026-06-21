[English](README.md) · [Русский](README.ru.md)

# connector-cdc

учебный проект с 3 реализациями коннектора для kafka connect, который:
- читает изменения из postgres;
- отправляет события в kafka;
- может писать результат в файл.

## структура

- `custom` — java-код коннектора;
- `connector-plugins` — конфиги для kafka connect;
- `docker-compose.yaml` — локальный стенд с postgres, kafka, schema registry и connect.

## 3 реализации

1. полностью своя с поллом
   - приложение раз в несколько секунд читает новые строки из таблицы по id
   - после отправки в kafka сохраняет offset в файл

2. полностью своя потоковая
   - приложение читает wal postgres через logical replication
   - события уходят в kafka почти сразу, без периодического полла
   - режим для стримингового cdc без kafka connect api

3. потоковая через api kafka connect
   - используется `sourceconnector` и `sourcetask` из kafka connect api
   - внутри тоже читается wal, но запуск и lifecycle управляет kafka connect
   - необходим, когда нужен полноценный connect-плагин

## зависимости

- docker и docker compose
- java 17
- maven

## старт

1. `docker compose up -d`
2. `cd custom && mvn clean package`
3. выбрать режим запуска:
   - свои реализации: запустить основной класс приложения из модуля `custom`
   - через kafka connect api: положить jar в `connector-plugins` и запустить `kafka-connect`

