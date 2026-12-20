# Db2 to Postgres through Kafka and Debezium

```text
Db2 ──► db2json ──► Kafka ──► Debezium JDBC sink (Kafka Connect) ──► Postgres
```

Debezium's source connectors read databases themselves and take no events from outside. So here
db2json does the source connector's job: it writes events to Kafka in Debezium's format, and
Debezium's own sink connector applies them to Postgres.

Requires Docker and about 8 GB of disk. For trying out only: default passwords, no TLS, one
Kafka broker.

## Run it

From this directory:

```sh
docker compose up --detach --build --wait db2json connect
docker compose up connect-setup      # registers the connector, then exits
```

Change some rows in Db2:

```sh
docker compose exec db2 su - db2inst1 -c "db2 connect to TESTDB;
  db2 \"INSERT INTO ORDERS VALUES (1, 'NEW', 9.99), (2, 'NEW', 20.00)\";
  db2 \"UPDATE ORDERS SET STATUS = 'SHIPPED' WHERE ORDER_ID = 1\";
  db2 \"DELETE FROM ORDERS WHERE ORDER_ID = 2\""
```

A few seconds later they are in Postgres:

```sh
docker compose exec postgres psql -U postgres -c 'SELECT * FROM orders'
```

```text
 order_id | status  | amount
----------+---------+--------
        1 | SHIPPED |   9.99
```

See the events themselves, or how the connector is doing:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic db2.DB2INST1.ORDERS --from-beginning
curl http://localhost:8083/connectors/postgres-sink/status
```

Remove everything, with its data:

```sh
docker compose down --volumes
```

The host ports are 50001 (Db2) and 8083 (Kafka Connect). `DB2_PORT` and `CONNECT_PORT` change them.

## What to know before using this for real

- **Rows from before db2json started are not copied.** It reads the log and takes no snapshot.
- **Each table needs a primary key.** The sink finds rows by it, and stops at a table without one.
  Leave such tables out with `EXCLUDE_TABLES`.
- **Some values are not in the log**, such as a long LOB. db2json leaves the column out of the row
  and names it in `source.unavailable_columns`. Postgres then keeps the value it had, which may be
  out of date, or has null in a new row.
- **`buffer.mode` must be `passthrough`** in `jdbc-sink.json`. By default the sink merges changes to
  one row and keeps only the last. A column left out of that one would lose its earlier change.
- **Table names:** `collection.name.format` is `${source.table}`, so tables of the same name in two
  schemas would share a table in Postgres.
- `OFFSET_FLUSH_INTERVAL_MS` is how often the sink writes. It is 1 second here; Kafka Connect's
  default is a minute.

Topics, types and delivery are described under [Kafka](../../README.md#kafka) in the main README.
