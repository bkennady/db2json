//! Writes events the way a Debezium source connector does, for Kafka: JSON as Kafka
//! Connect's `JsonConverter` reads it with `schemas.enable=true`.
//!
//! A receiver takes a null for a null, so a column whose value is not known is left
//! out of the row and of the row's schema instead, and named in the source block.

use std::collections::HashMap;

use anyhow::{Context, anyhow, bail, ensure};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{DateTime, NaiveDate};
use serde_json::{Map, Value, json};

use crate::event::{Change, ChangeEvent, Operation};
use crate::schema::{Column, ColumnType, TableInfo, TableName, TextEncoding};

type Row = Map<String, Value>;

/// Longest topic name Kafka allows.
const MAX_TOPIC: usize = 249;

/// One Kafka message.
#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    pub topic: String,
    /// `None` for a table without a primary key, and for a `TRUNCATE`.
    pub key: Option<Value>,
    /// `None` for a tombstone, which follows a delete so that Kafka can compact the
    /// topic.
    pub value: Option<Value>,
}

/// Turns events into messages, one topic for each table.
pub struct Converter {
    prefix: String,
    /// Which table each topic belongs to.
    topics: HashMap<String, TableName>,
}

impl Converter {
    pub fn new(prefix: &str) -> anyhow::Result<Self> {
        ensure!(
            !prefix.is_empty() && prefix.chars().all(allowed_in_topic),
            "topic prefix {prefix:?} may only have letters, digits, '.', '_' and '-'"
        );
        Ok(Self {
            prefix: prefix.to_string(),
            topics: HashMap::new(),
        })
    }

    /// The messages for one change, to be sent in order. `now_ms` is the time to give
    /// as the one it was processed at.
    pub fn convert(&mut self, change: &Change, now_ms: i64) -> anyhow::Result<Vec<Message>> {
        let Change { event, table } = change;
        self.messages(event, table, now_ms).with_context(|| {
            format!(
                "converting the change to {} at LRI {} for Debezium",
                table.schema.name, event.metadata.lri
            )
        })
    }

    fn messages(
        &mut self,
        event: &ChangeEvent,
        table: &TableInfo,
        now_ms: i64,
    ) -> anyhow::Result<Vec<Message>> {
        let topic = self.topic(&table.schema.name)?;
        let key = |row: &Row| key(&topic, event, table, row);
        let message = |key, op, before, after| {
            Ok::<_, anyhow::Error>(Message {
                topic: topic.clone(),
                key,
                value: Some(envelope(
                    &self.prefix,
                    &topic,
                    event,
                    table,
                    now_ms,
                    op,
                    [before, after],
                )?),
            })
        };
        let tombstone = |key| Message {
            topic: topic.clone(),
            key: Some(key),
            value: None,
        };
        let missing = || anyhow!("the event has no row image");
        let (before, after) = (event.before.as_ref(), event.after.as_ref());
        Ok(match event.metadata.operation {
            Operation::Insert => {
                let after = after.with_context(missing)?;
                vec![message(key(after)?, "c", None, Some(after))?]
            }
            Operation::Delete => {
                let before = before.with_context(missing)?;
                let key = key(before)?;
                let mut out = vec![message(key.clone(), "d", Some(before), None)?];
                out.extend(key.map(tombstone));
                out
            }
            Operation::Update => {
                let (before, after) = (before.with_context(missing)?, after.with_context(missing)?);
                let (old, new) = (key(before)?, key(after)?);
                match old {
                    // To a receiver that finds rows by key, this is another row.
                    Some(old) if Some(&old) != new.as_ref() => vec![
                        message(Some(old.clone()), "d", Some(before), None)?,
                        tombstone(old),
                        message(new, "c", None, Some(after))?,
                    ],
                    _ => vec![message(new, "u", Some(before), Some(after))?],
                }
            }
            Operation::Truncate => vec![message(None, "t", None, None)?],
        })
    }

    /// `PREFIX.SCHEMA.TABLE`, as Debezium names them, with `_` for what Kafka does not
    /// allow.
    fn topic(&mut self, table: &TableName) -> anyhow::Result<String> {
        let topic: String = format!("{}.{}.{}", self.prefix, table.schema, table.name)
            .chars()
            .map(|c| if allowed_in_topic(c) { c } else { '_' })
            .collect();
        ensure!(
            topic.len() <= MAX_TOPIC,
            "topic name {topic} is longer than the {MAX_TOPIC} characters Kafka allows"
        );
        match self.topics.get(&topic) {
            Some(known) if known == table => {}
            Some(known) => bail!(
                "tables {known} and {table} would both go to topic {topic}; leave one out with \
                 EXCLUDE_TABLES"
            ),
            None => {
                self.topics.insert(topic.clone(), table.clone());
            }
        }
        Ok(topic)
    }
}

fn allowed_in_topic(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')
}

/// The message key: the primary key's columns, or `None` for a table without one.
fn key(
    topic: &str,
    event: &ChangeEvent,
    table: &TableInfo,
    row: &Row,
) -> anyhow::Result<Option<Value>> {
    let names = table.key.as_ref().context(
        "the table's primary key is not known yet, because its definition is being changed; \
         restart db2json when that transaction has ended",
    )?;
    if names.is_empty() {
        return Ok(None);
    }
    let (mut fields, mut payload) = (Vec::new(), Map::new());
    for name in names {
        let column = table
            .schema
            .columns
            .iter()
            .find(|c| c.name == *name)
            .with_context(|| {
                format!("the row has no column {name}, which is in the primary key")
            })?;
        ensure!(
            !unavailable(event, column, row),
            "the log does not carry the value of {name}, which is in the primary key"
        );
        fields.push(field(column, false));
        payload.insert(name.clone(), column_value(column, row)?);
    }
    Ok(Some(json!({
        "schema": {"type": "struct", "fields": fields, "optional": false, "name": format!("{topic}.Key")},
        "payload": payload,
    })))
}

/// Whether `column` is null in `row` only because its value is not known.
fn unavailable(event: &ChangeEvent, column: &Column, row: &Row) -> bool {
    event.metadata.unavailable_columns.contains(&column.name)
        && row.get(&column.name).is_none_or(Value::is_null)
}

fn envelope(
    prefix: &str,
    topic: &str,
    event: &ChangeEvent,
    table: &TableInfo,
    now_ms: i64,
    op: &str,
    images: [Option<&Row>; 2],
) -> anyhow::Result<Value> {
    let image = |name: &str, row: Option<&Row>| {
        let (mut fields, mut payload) = (Vec::new(), Map::new());
        for column in &table.schema.columns {
            if row.is_some_and(|row| unavailable(event, column, row)) {
                continue;
            }
            fields.push(field(column, column.nullable));
            if let Some(row) = row {
                payload.insert(column.name.clone(), column_value(column, row)?);
            }
        }
        let schema = json!({
            "type": "struct", "fields": fields, "optional": true,
            "name": format!("{topic}.Value"), "field": name,
        });
        let payload = row.map_or(Value::Null, |_| payload.into());
        anyhow::Ok((schema, payload))
    };
    let [before, after] = images;
    let (before_schema, before) = image("before", before)?;
    let (after_schema, after) = image("after", after)?;

    let meta = &event.metadata;
    let commit_ms = DateTime::parse_from_rfc3339(&meta.commit_ts)
        .context("reading the commit time")?
        .timestamp_millis();
    let optional = |ty, name| json!({"type": ty, "optional": true, "field": name});
    let required = |ty, name| json!({"type": ty, "optional": false, "field": name});
    let source_schema = json!({
        "type": "struct", "optional": false, "name": "db2json.Source", "field": "source",
        "fields": [
            required("string", "version"),
            required("string", "connector"),
            required("string", "name"),
            required("int64", "ts_ms"),
            optional("string", "snapshot"),
            required("string", "db"),
            required("string", "schema"),
            required("string", "table"),
            required("string", "lri"),
            optional("string", "commit_lri"),
            required("string", "tx_id"),
            required("int64", "tx_seq"),
            optional("int32", "log_stream"),
            {
                "type": "array", "optional": false, "field": "unavailable_columns",
                "items": {"type": "string", "optional": false},
            },
        ],
    });
    let source = json!({
        "version": meta.source_version.as_deref().unwrap_or("unknown"),
        "connector": meta.source,
        "name": prefix,
        "ts_ms": commit_ms,
        "snapshot": "false",
        "db": meta.database,
        "schema": meta.schema,
        "table": meta.table,
        "lri": meta.lri.to_string(),
        "commit_lri": meta.commit_lri.map(|lri| lri.to_string()),
        "tx_id": meta.tx_id,
        "tx_seq": meta.tx_seq,
        "log_stream": meta.log_stream,
        "unavailable_columns": meta.unavailable_columns,
    });
    Ok(json!({
        "schema": {
            "type": "struct", "optional": false,
            // Debezium's sinks know an envelope by the end of this name.
            "name": format!("{topic}.Envelope"),
            "fields": [
                before_schema,
                after_schema,
                source_schema,
                required("string", "op"),
                optional("int64", "ts_ms"),
            ],
        },
        "payload": {"before": before, "after": after, "source": source, "op": op, "ts_ms": now_ms},
    }))
}

/// How a column travels.
enum Wire {
    /// A JSON number, boolean or string as the event already has it.
    Plain(&'static str),
    /// Hex in the event, base64 here.
    Bytes,
    Decimal {
        precision: u8,
        scale: u8,
    },
    /// Days since 1970.
    Date,
    /// Milliseconds since midnight.
    Time,
    /// Milliseconds since 1970.
    Millis,
    /// Microseconds since 1970.
    Micros,
}

fn wire(ty: ColumnType) -> Wire {
    use ColumnType::*;
    match ty {
        SmallInt => Wire::Plain("int16"),
        Integer => Wire::Plain("int32"),
        BigInt => Wire::Plain("int64"),
        Real => Wire::Plain("float"),
        Double => Wire::Plain("double"),
        Boolean => Wire::Plain("boolean"),
        Decimal { precision, scale } => Wire::Decimal { precision, scale },
        Char {
            encoding: TextEncoding::Binary,
            ..
        }
        | VarChar {
            encoding: TextEncoding::Binary,
        }
        | Clob {
            encoding: TextEncoding::Binary,
        }
        | Binary { .. }
        | VarBinary
        | Blob => Wire::Bytes,
        Char { .. } | VarChar { .. } | Clob { .. } | Graphic { .. } | VarGraphic | DbClob => {
            Wire::Plain("string")
        }
        // No Connect type holds its infinities and NaN, and it has no fixed scale.
        DecFloat16 | DecFloat34 => Wire::Plain("string"),
        Date => Wire::Date,
        Time => Wire::Time,
        Timestamp { scale: 0..=3 } => Wire::Millis,
        Timestamp { scale: 4..=6 } => Wire::Micros,
        // 64 bits of nanoseconds only reach from 1677 to 2262, and Db2 goes on to
        // picoseconds.
        Timestamp { .. } => Wire::Plain("string"),
        // Never in the log, so never in a row.
        Xml | LongField => Wire::Plain("string"),
    }
}

fn field(column: &Column, optional: bool) -> Value {
    let named = |ty: &str, name: &str| json!({"type": ty, "optional": optional, "name": name, "version": 1, "field": column.name});
    match wire(column.ty) {
        Wire::Plain(ty) => json!({"type": ty, "optional": optional, "field": column.name}),
        Wire::Bytes => json!({"type": "bytes", "optional": optional, "field": column.name}),
        Wire::Decimal { precision, scale } => {
            let mut field = named("bytes", "org.apache.kafka.connect.data.Decimal");
            field["parameters"] = json!({
                "scale": scale.to_string(),
                "connect.decimal.precision": precision.to_string(),
            });
            field
        }
        Wire::Date => named("int32", "io.debezium.time.Date"),
        Wire::Time => named("int32", "io.debezium.time.Time"),
        Wire::Millis => named("int64", "io.debezium.time.Timestamp"),
        Wire::Micros => named("int64", "io.debezium.time.MicroTimestamp"),
    }
}

fn column_value(column: &Column, row: &Row) -> anyhow::Result<Value> {
    let name = &column.name;
    let value = row
        .get(name)
        .with_context(|| format!("the row has no column {name}"))?;
    if value.is_null() {
        return Ok(Value::Null);
    }
    // The value itself stays out of the message: errors are logged.
    convert_value(wire(column.ty), value).with_context(|| {
        format!(
            "column {name} of type {:?} has a value that cannot be written for Debezium",
            column.ty
        )
    })
}

fn convert_value(wire: Wire, value: &Value) -> anyhow::Result<Value> {
    let text = || value.as_str().context("it is not text");
    Ok(match wire {
        Wire::Plain(ty) => {
            let fits = match ty {
                "string" => value.is_string(),
                "boolean" => value.is_boolean(),
                // NaN and infinity are strings in the event.
                _ => value.is_number(),
            };
            ensure!(fits, "it is not a {ty}");
            value.clone()
        }
        Wire::Bytes => BASE64.encode(unhex(text()?)?).into(),
        Wire::Decimal { scale, .. } => BASE64.encode(unscaled(text()?, scale.into())?).into(),
        Wire::Date => days(text()?)?.into(),
        Wire::Time => (seconds(text()?)? * 1000).into(),
        Wire::Millis => since_epoch(text()?, 3)?.into(),
        Wire::Micros => since_epoch(text()?, 6)?.into(),
    })
}

fn unhex(text: &str) -> anyhow::Result<Vec<u8>> {
    let digit = |b: u8| char::from(b).to_digit(16).context("it is not hexadecimal");
    text.as_bytes()
        .chunks(2)
        .map(|pair| match pair {
            [high, low] => Ok(u8::try_from(digit(*high)? << 4 | digit(*low)?)?),
            _ => bail!("it has an odd number of hexadecimal digits"),
        })
        .collect()
}

/// A decimal without its point, as the shortest big-endian two's complement: what
/// Java's `BigInteger` reads.
fn unscaled(text: &str, scale: usize) -> anyhow::Result<Vec<u8>> {
    let fraction = text.split_once('.').map_or(0, |(_, f)| f.len());
    ensure!(fraction == scale, "it does not have {scale} decimals");
    // At most 31 digits, which an i128 holds.
    let number: i128 = text
        .replace('.', "")
        .parse()
        .context("it is not a decimal")?;
    let bytes = number.to_be_bytes();
    let extends = |i: usize| {
        (bytes[i] == 0 && bytes[i + 1] < 0x80) || (bytes[i] == 0xFF && bytes[i + 1] >= 0x80)
    };
    let first = (0..bytes.len() - 1)
        .find(|&i| !extends(i))
        .unwrap_or(bytes.len() - 1);
    Ok(bytes[first..].to_vec())
}

/// Days from 1970-01-01 to `YYYY-MM-DD`.
fn days(text: &str) -> anyhow::Result<i64> {
    let mut parts = text.splitn(3, '-');
    let mut next = || parts.next().context("it is not a date");
    let (year, month, day) = (next()?.parse()?, next()?.parse()?, next()?.parse()?);
    let date = NaiveDate::from_ymd_opt(year, month, day).context("there is no such date")?;
    Ok(date.signed_duration_since(NaiveDate::default()).num_days())
}

/// Seconds from midnight to `HH:MM:SS`. Db2 also has 24:00:00.
fn seconds(text: &str) -> anyhow::Result<i64> {
    let mut parts = text.splitn(3, ':');
    let mut next = || parts.next().context("it is not a time");
    let (h, m, s): (i64, i64, i64) = (next()?.parse()?, next()?.parse()?, next()?.parse()?);
    Ok(h * 3600 + m * 60 + s)
}

/// Units of 10^-`digits` seconds from 1970 to `YYYY-MM-DDTHH:MM:SS[.f]`.
fn since_epoch(text: &str, digits: usize) -> anyhow::Result<i64> {
    let (date, time) = text.split_once('T').context("it is not a timestamp")?;
    let (time, fraction) = time.split_once('.').unwrap_or((time, ""));
    ensure!(
        fraction.len() <= digits,
        "it has more than {digits} decimals"
    );
    let mut units = days(date)? * 86_400 + seconds(time)?;
    for i in 0..digits {
        let digit = match fraction.as_bytes().get(i) {
            Some(b) => char::from(*b)
                .to_digit(10)
                .context("it is not a timestamp")?,
            None => 0,
        };
        units = units * 10 + i64::from(digit);
    }
    Ok(units)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::event::Metadata;
    use crate::lri::Lri;
    use crate::schema::TableSchema;

    fn column(name: &str, ty: ColumnType) -> Column {
        Column {
            name: name.into(),
            ty,
            nullable: name != "ID",
        }
    }

    fn change(operation: Operation, before: Value, after: Value) -> Change {
        let schema = TableSchema {
            name: TableName {
                schema: "APP".into(),
                name: "T".into(),
            },
            columns: vec![
                column("ID", ColumnType::Integer),
                column(
                    "NOTE",
                    ColumnType::VarChar {
                        encoding: TextEncoding::Utf8,
                    },
                ),
            ],
        };
        Change {
            event: ChangeEvent {
                metadata: Metadata {
                    source: "db2json".into(),
                    database: "DB".into(),
                    schema: "APP".into(),
                    table: "T".into(),
                    operation,
                    tx_id: "00".into(),
                    log_stream: None,
                    tx_seq: 3,
                    lri: Lri::new(5, 6),
                    commit_ts: "2026-12-15T13:14:15Z".into(),
                    commit_lri: Some(Lri::new(5, 7)),
                    source_version: Some("0.1.0".into()),
                    unavailable_columns: vec![],
                },
                before: before.as_object().cloned(),
                after: after.as_object().cloned(),
            },
            table: Arc::new(TableInfo {
                schema,
                key: Some(vec!["ID".into()]),
            }),
        }
    }

    fn convert(change: &Change) -> anyhow::Result<Vec<Message>> {
        Converter::new("p").unwrap().convert(change, 99)
    }

    /// Each message as its key's ID and its value's `op`, `before` and `after`.
    fn summary(change: &Change) -> Vec<Value> {
        let of = |m: Message| {
            assert_eq!(m.topic, "p.APP.T");
            let payload = m.value.map(|v| v["payload"].clone()).unwrap_or_default();
            json!([
                m.key.unwrap_or_default()["payload"]["ID"],
                payload["op"],
                payload["before"],
                payload["after"]
            ])
        };
        convert(change).unwrap().into_iter().map(of).collect()
    }

    #[test]
    fn each_operation_becomes_what_debezium_would_send() {
        let a = json!({"ID": 1, "NOTE": "a"});
        let b = json!({"ID": 1, "NOTE": null});
        let moved = json!({"ID": 2, "NOTE": "a"});
        let null = Value::Null;
        use Operation::*;
        for (op, before, after, expected) in [
            (Insert, &null, &a, vec![json!([1, "c", null, a])]),
            (Update, &a, &b, vec![json!([1, "u", a, b])]),
            (
                Delete,
                &a,
                &null,
                vec![json!([1, "d", a, null]), json!([1, null, null, null])],
            ),
            (
                Update,
                &a,
                &moved,
                vec![
                    json!([1, "d", a, null]),
                    json!([1, null, null, null]),
                    json!([2, "c", null, moved]),
                ],
            ),
            (Truncate, &null, &null, vec![json!([null, "t", null, null])]),
        ] {
            assert_eq!(
                summary(&change(op, before.clone(), after.clone())),
                expected
            );
        }
    }

    #[test]
    fn the_envelope_says_where_the_change_came_from() {
        let change = change(
            Operation::Insert,
            Value::Null,
            json!({"ID": 1, "NOTE": "a"}),
        );
        let value = convert(&change).unwrap().remove(0).value.unwrap();
        assert_eq!(value["schema"]["name"], "p.APP.T.Envelope");
        let payload = &value["payload"];
        assert_eq!(payload["ts_ms"], 99);
        assert_eq!(payload["source"]["ts_ms"], 1_797_340_455_000_i64);
        assert_eq!(payload["source"]["lri"], "5:6");
        assert_eq!(payload["source"]["commit_lri"], "5:7");
        // Connect refuses a payload field its schema does not have.
        let declared: Vec<_> = value["schema"]["fields"][2]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["field"].as_str().unwrap())
            .collect();
        let sent: Vec<_> = payload["source"].as_object().unwrap().keys().collect();
        assert_eq!(declared, sent);
    }

    #[test]
    fn a_value_that_is_not_known_is_left_out_rather_than_sent_as_null() {
        let mut change = change(
            Operation::Update,
            json!({"ID": 1, "NOTE": "a"}),
            json!({"ID": 1, "NOTE": null}),
        );
        change.event.metadata.unavailable_columns = vec!["NOTE".into()];
        let value = convert(&change).unwrap().remove(0).value.unwrap();
        assert_eq!(value["payload"]["after"], json!({"ID": 1}));
        assert_eq!(
            value["payload"]["source"]["unavailable_columns"],
            json!(["NOTE"])
        );
        assert_eq!(value["payload"]["before"], json!({"ID": 1, "NOTE": "a"}));
        let fields = |i: usize| {
            value["schema"]["fields"][i]["fields"]
                .as_array()
                .unwrap()
                .len()
        };
        assert_eq!((fields(0), fields(1)), (2, 1));
    }

    #[test]
    fn a_key_that_is_not_known_is_an_error() {
        let insert = || {
            change(
                Operation::Insert,
                Value::Null,
                json!({"ID": null, "NOTE": "a"}),
            )
        };
        let error = |change: &Change| format!("{:#}", convert(change).unwrap_err());

        let mut unavailable = insert();
        unavailable.event.metadata.unavailable_columns = vec!["ID".into()];
        assert!(error(&unavailable).contains("does not carry the value of ID"));

        let mut not_loaded = insert();
        Arc::make_mut(&mut not_loaded.table).key = None;
        assert!(error(&not_loaded).contains("not known yet"));

        let mut gone = insert();
        Arc::make_mut(&mut gone.table).key = Some(vec!["OTHER".into()]);
        assert!(error(&gone).contains("no column OTHER"));
    }

    #[test]
    fn a_table_without_a_key_has_no_message_key_and_no_tombstones() {
        let mut delete = change(
            Operation::Delete,
            json!({"ID": 1, "NOTE": "a"}),
            Value::Null,
        );
        Arc::make_mut(&mut delete.table).key = Some(vec![]);
        let messages = convert(&delete).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].key, None);
    }

    #[test]
    fn two_tables_never_share_a_topic() {
        let mut converter = Converter::new("p").unwrap();
        let mut send = |name: &str| {
            let mut change = change(Operation::Truncate, Value::Null, Value::Null);
            Arc::make_mut(&mut change.table).schema.name.name = name.into();
            converter.convert(&change, 0).map(|m| m[0].topic.clone())
        };
        assert_eq!(send("A$B").unwrap(), "p.APP.A_B");
        assert_eq!(send("A$B").unwrap(), "p.APP.A_B");
        let error = format!("{:#}", send("A#B").unwrap_err());
        assert!(error.contains("APP.A$B and APP.A#B"), "{error}");
        assert!(send(&"X".repeat(250)).is_err());
        assert!(Converter::new("").is_err());
        assert!(Converter::new("a b").is_err());
    }

    #[test]
    fn values_keep_their_meaning_in_every_type() {
        use ColumnType::*;
        let text = TextEncoding::Utf8;
        let bits = TextEncoding::Binary;
        let (precision, scale) = (31, 2);
        let nano = "0001-01-01T00:00:00.123456789012";
        for (ty, value, schema, expected) in [
            (SmallInt, json!(-1), "int16", json!(-1)),
            (BigInt, json!(i64::MIN), "int64", json!(i64::MIN)),
            (Real, json!(1.5), "float", json!(1.5)),
            (Boolean, json!(true), "boolean", json!(true)),
            (DecFloat34, json!("NaN"), "string", json!("NaN")),
            (VarChar { encoding: text }, json!("é"), "string", json!("é")),
            (
                VarChar { encoding: bits },
                json!("00ff"),
                "bytes",
                json!("AP8="),
            ),
            (Blob, json!(""), "bytes", json!("")),
            (
                Decimal { precision, scale },
                json!("0.00"),
                "bytes",
                json!("AA=="),
            ),
            (
                Decimal { precision, scale },
                json!("1.27"),
                "bytes",
                json!("fw=="),
            ),
            // 128 and -128: the first needs a byte for its sign.
            (
                Decimal { precision, scale },
                json!("1.28"),
                "bytes",
                json!("AIA="),
            ),
            (
                Decimal { precision, scale },
                json!("-1.28"),
                "bytes",
                json!("gA=="),
            ),
            (
                Decimal { precision, scale },
                json!("-1.29"),
                "bytes",
                json!("/38="),
            ),
            (Date, json!("1970-01-01"), "int32", json!(0)),
            (Date, json!("0001-01-01"), "int32", json!(-719_162)),
            (Date, json!("9999-12-31"), "int32", json!(2_932_896)),
            (Time, json!("24:00:00"), "int32", json!(86_400_000)),
            (
                Timestamp { scale: 0 },
                json!("1969-12-31T23:59:59"),
                "int64",
                json!(-1000),
            ),
            (
                Timestamp { scale: 1 },
                json!("1970-01-01T00:00:01.5"),
                "int64",
                json!(1500),
            ),
            (
                Timestamp { scale: 6 },
                json!("1969-12-31T23:59:59.999999"),
                "int64",
                json!(-1),
            ),
            (
                Timestamp { scale: 6 },
                json!("9999-12-31T23:59:59.999999"),
                "int64",
                json!(253_402_300_799_999_999_i64),
            ),
            (Timestamp { scale: 12 }, json!(nano), "string", json!(nano)),
        ] {
            let column = column("C", ty);
            assert_eq!(field(&column, true)["type"], schema, "{ty:?}");
            let row = json!({"C": value});
            let converted = column_value(&column, row.as_object().unwrap()).unwrap();
            assert_eq!(converted, expected, "{ty:?} {value}");
        }
    }

    #[test]
    fn a_value_that_does_not_fit_is_an_error_that_does_not_show_it() {
        for (ty, value) in [
            (ColumnType::Double, "NaN"),
            (ColumnType::Date, "2026-02-30"),
            (
                ColumnType::Decimal {
                    precision: 5,
                    scale: 2,
                },
                "123.4",
            ),
            (ColumnType::VarBinary, "abc"),
        ] {
            let row = json!({"C": value});
            let error = column_value(&column("C", ty), row.as_object().unwrap()).unwrap_err();
            let error = format!("{error:#}");
            assert!(error.contains("column C"), "{error}");
            assert!(!error.contains(value), "{error}");
        }
    }
}
