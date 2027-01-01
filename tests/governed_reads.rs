//! What a scan returns when tables have a history: renamed columns, NULLs under a row filter,
//! partitions that live in metadata only, files without field ids, catalogs with a path prefix.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Int32Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema as ArrowSchema};
use berglens::error::Error;
use berglens::session::{Lens, QueryOutput};
use berglens::trace::Correlation;
use iceberg::spec::{
    Literal, NestedField, PrimitiveType, Schema, Struct, Transform, Type, UnboundPartitionSpec,
};
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};
use support::{Lake, Policy, fid};

async fn run(lake: &Lake, sql: &str) -> Result<QueryOutput, Error> {
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    lens.query(cred, corr, sql).await
}

/// The rows as `a|b|…`, sorted; NULL is empty.
async fn rows(lake: &Lake, sql: &str) -> Vec<String> {
    let out = run(lake, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut v = Vec::new();
    for b in &out.batches {
        let f: Vec<_> = b
            .columns()
            .iter()
            .map(|c| {
                arrow::util::display::ArrayFormatter::try_new(c.as_ref(), &Default::default())
                    .unwrap()
            })
            .collect();
        for r in 0..b.num_rows() {
            v.push(
                f.iter()
                    .map(|c| c.value(r).to_string())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    v.sort();
    v
}

/// Client planning, then server planning.
fn both() -> [Policy; 2] {
    [false, true].map(|server_planning| Policy {
        server_planning,
        ..Default::default()
    })
}

fn filter(f: Value) -> Option<Value> {
    Some(json!({"required-row-filter": f}))
}

fn rename(lake: &Lake, table: &str, names: &[(&str, &str)]) {
    lake.evolve("sales", table, |fields| {
        for f in fields {
            if let Some((_, to)) = names.iter().find(|(from, _)| f["name"] == *from) {
                f["name"] = json!(to);
            }
        }
    });
}

#[tokio::test]
async fn columns_are_found_by_field_id_after_a_rename() {
    let lake = Lake::new().await;
    // The names of two string columns trade places, a third is new to the files.
    rename(&lake, "events", &[("kind", "note"), ("note", "kind")]);
    for p in both() {
        lake.policy("", p);
        assert_eq!(
            rows(&lake, "select id, note from sales.events where note = 'a'").await,
            ["1|a", "3|a"]
        );
        assert_eq!(
            rows(
                &lake,
                "select id, kind from sales.events where kind is not null"
            )
            .await,
            ["2|x", "4|y"]
        );
    }
}

#[tokio::test]
async fn a_mask_follows_its_field_id_through_a_rename() {
    let lake = Lake::new().await;
    rename(&lake, "events", &[("kind", "note"), ("note", "kind")]);
    for p in both() {
        lake.policy(
            "",
            Policy {
                restrictions: Some(json!({
                    "required-column-projections": [{"field-id": 2, "action": "replace-with-null"}],
                    "required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 4}, "right": "x"},
                })),
                ..p
            },
        );
        assert_eq!(
            rows(&lake, "select id, note, kind from sales.events").await,
            ["2||x"]
        );
        // Every snapshot is read with the columns the restrictions were written for.
        for at in ["audit", "v1"] {
            let sql = format!("select id, note, kind from sales.\"events@{at}\"");
            assert_eq!(rows(&lake, &sql).await, ["2||x"], "{at}");
        }
    }
}

#[tokio::test]
async fn a_tag_has_the_schema_of_its_time_and_a_branch_the_current_one() {
    let lake = Lake::new().await;
    rename(&lake, "events", &[("kind", "category")]);
    for p in both() {
        lake.policy("", p);
        let n = |t: &str, c: &str| format!("select count({c}) from sales.\"events@{t}\"");
        assert_eq!(rows(&lake, &n("v1", "kind")).await, ["3"]);
        assert_eq!(rows(&lake, &n("audit", "category")).await, ["9"]);
        assert!(run(&lake, &n("audit", "kind")).await.is_err());
    }
    let asked: Vec<bool> = lake
        .recorded()
        .iter()
        .filter(|r| r.path.ends_with("/plan"))
        .map(|r| r.body["use-snapshot-schema"].as_bool().unwrap())
        .collect();
    assert_eq!(asked, [true, false]);
}

/// A column dropped since a snapshot was written may have been masked before: it stays out of reach.
#[tokio::test]
async fn a_dropped_column_does_not_come_back_on_a_restricted_table() {
    let lake = Lake::new().await;
    lake.evolve("sales", "events", |fields| {
        fields.retain(|f| f["name"] != "note")
    });
    let old = "select * from sales.\"events@v1\" limit 1";
    lake.policy("", Policy::default());
    assert!(
        run(&lake, old)
            .await
            .unwrap()
            .schema
            .column_with_name("note")
            .is_some()
    );
    for p in both() {
        lake.policy(
            "",
            Policy {
                restrictions: Some(json!({
                    "required-column-projections": [{"field-id": 2, "action": "replace-with-null"}],
                })),
                ..p
            },
        );
        let out = run(&lake, old).await.unwrap();
        assert!(out.schema.column_with_name("note").is_none());
        assert!(
            run(&lake, "select note from sales.\"events@v1\"")
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn row_filters_are_two_valued() {
    let lake = Lake::new().await;
    // `note` in main: NULL, x, NULL, y, NULL, NULL for ids 1..=6.
    let note = json!({"type": "reference", "id": 4});
    let cmp = |op: &str, v: &str| json!({"type": op, "left": note, "right": v});
    let not = |p: Value| json!({"type": "not", "child": p});
    let set = |op: &str| json!({"type": op, "child": note, "values": ["x", "y"]});
    let is_null = json!({"type": "is-null", "child": note});
    let id_is = |v: i64| json!({"type": "eq", "left": {"type": "reference", "id": 1}, "right": v});
    let cases = [
        (cmp("eq", "x"), "2"),
        (cmp("not-eq", "x"), "1,3,4,5,6"),
        (not(cmp("eq", "x")), "1,3,4,5,6"),
        (not(cmp("not-eq", "x")), "2"),
        (cmp("lt", "y"), "2"),
        (not(cmp("lt", "y")), "4"),
        (cmp("starts-with", "x"), "2"),
        (cmp("not-starts-with", "x"), "1,3,4,5,6"),
        (not(cmp("starts-with", "x")), "1,3,4,5,6"),
        (set("in"), "2,4"),
        (set("not-in"), "1,3,5,6"),
        (not(set("in")), "1,3,5,6"),
        (not(is_null.clone()), "2,4"),
        // NOT (note IS NULL OR id = 2)
        (
            not(json!({"type": "or", "left": is_null, "right": id_is(2)})),
            "4",
        ),
        (
            json!({"type": "and", "left": cmp("not-eq", "x"), "right": not(id_is(1))}),
            "3,4,5,6",
        ),
        (not(json!(false)), "1,2,3,4,5,6"),
        (json!({"type": "false"}), ""),
    ];
    for (f, want) in cases {
        for p in both() {
            lake.policy(
                "",
                Policy {
                    restrictions: filter(f.clone()),
                    ..p
                },
            );
            let got = rows(&lake, "select id from sales.events").await;
            assert_eq!(got.join(","), want, "{f}");
        }
    }
}

fn long(id: i32, name: &str) -> NestedField {
    NestedField::optional(id, name, Type::Primitive(PrimitiveType::Long))
}

fn batch(cols: Vec<(Field, ArrayRef)>) -> RecordBatch {
    let (fields, arrays): (Vec<_>, Vec<_>) = cols.into_iter().unzip();
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays).unwrap()
}

fn longs(name: &str, id: Option<i32>, v: &[i64]) -> (Field, ArrayRef) {
    let f = Field::new(name, DataType::Int64, true);
    let f = match id {
        Some(id) => fid(f, id),
        None => f,
    };
    (f, Arc::new(Int64Array::from(v.to_vec())))
}

fn schema(fields: Vec<NestedField>) -> Schema {
    Schema::builder()
        .with_fields(fields.into_iter().map(Arc::new))
        .build()
        .unwrap()
}

/// `sales.parted`: identity partitions on `day` (long), which the files do not store.
async fn parted(lake: &Lake) {
    let spec = UnboundPartitionSpec::builder()
        .add_partition_field(2, "day", Transform::Identity)
        .unwrap()
        .build();
    let file = |ids: &[i64], day: i64| {
        (
            batch(vec![longs("id", Some(1), ids)]),
            Struct::from_iter([Some(Literal::long(day))]),
        )
    };
    lake.add_table(
        "parted",
        schema(vec![long(1, "id"), long(2, "day")]),
        Some(spec),
        vec![file(&[1, 2], 10), file(&[3], 20)],
        WriterProperties::default(),
    )
    .await;
}

#[tokio::test]
async fn partition_values_that_files_do_not_store_are_filled_in() {
    let lake = Lake::new().await;
    parted(&lake).await;
    for p in both() {
        lake.policy("", p.clone());
        assert_eq!(
            rows(&lake, "select id, day from sales.parted").await,
            ["1|10", "2|10", "3|20"]
        );
        let out = run(&lake, "select id from sales.parted where day = 20")
            .await
            .unwrap();
        assert_eq!(out.provenance.rows, 1);
        if !p.server_planning {
            assert_eq!(out.provenance.files(), 1, "the other partition is skipped");
        }
        // The catalog's own filter on such a column.
        lake.policy(
            "",
            Policy {
                restrictions: filter(
                    json!({"type": "eq", "left": {"type": "reference", "id": 2}, "right": 20}),
                ),
                ..p
            },
        );
        assert_eq!(
            rows(&lake, "select id, day from sales.parted").await,
            ["3|20"]
        );
    }
}

#[tokio::test]
async fn a_dropped_partition_column_does_not_break_the_table() {
    let lake = Lake::new().await;
    parted(&lake).await;
    // The table is no longer partitioned by the column, so it can go; old files still are.
    lake.edit_metadata("sales", "parted", |md| {
        let specs = md["partition-specs"].as_array_mut().unwrap();
        specs.push(json!({"spec-id": 1, "fields": []}));
        md["default-spec-id"] = json!(1);
    });
    lake.evolve("sales", "parted", |f| f.retain(|f| f["name"] != "day"));
    for p in both() {
        lake.policy("", p);
        assert_eq!(
            rows(&lake, "select * from sales.parted").await,
            ["1", "2", "3"]
        );
    }
}

#[tokio::test]
async fn a_filter_on_a_widened_column_keeps_its_rows() {
    let lake = Lake::new().await;
    let int = NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int));
    let ids: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let file = batch(vec![(fid(Field::new("id", DataType::Int32, true), 1), ids)]);
    lake.add_table(
        "widened",
        schema(vec![int]),
        None,
        vec![(file, Struct::empty())],
        WriterProperties::default(),
    )
    .await;
    lake.evolve("sales", "widened", |f| f[0]["type"] = json!("long"));
    for p in both() {
        lake.policy("", p);
        assert_eq!(
            rows(&lake, "select id from sales.widened where id >= 2").await,
            ["2", "3"]
        );
        // No `int` holds this literal.
        assert_eq!(
            rows(&lake, "select id from sales.widened where id < 5000000000").await,
            ["1", "2", "3"]
        );
    }
}

#[tokio::test]
async fn files_without_field_ids_need_a_name_mapping_under_restrictions() {
    let lake = Lake::new().await;
    // Written in another order than the table's columns, as a migrated file may be.
    let file = batch(vec![longs("secret", None, &[7]), longs("id", None, &[1])]);
    lake.add_table(
        "migrated",
        schema(vec![long(1, "id"), long(2, "secret")]),
        None,
        vec![(file, Struct::empty())],
        WriterProperties::default(),
    )
    .await;
    let masked = |p: Policy| Policy {
        restrictions: Some(
            json!({"required-column-projections": [{"field-id": 2, "action": "replace-with-null"}]}),
        ),
        ..p
    };
    for p in both() {
        lake.policy("", masked(p));
        let e = run(&lake, "select id from sales.migrated")
            .await
            .unwrap_err();
        assert!(e.to_string().contains("no field ids"), "{e}");
    }
    lake.edit_metadata("sales", "migrated", |md| {
        md["properties"]["schema.name-mapping.default"] = json!(
            json!([{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["secret"]}])
                .to_string()
        );
    });
    for p in both() {
        lake.policy("", p.clone());
        assert_eq!(
            rows(&lake, "select id, secret from sales.migrated").await,
            ["1|7"]
        );
        lake.policy("", masked(p));
        assert_eq!(
            rows(&lake, "select id, secret from sales.migrated").await,
            ["1|"]
        );
    }
}

#[tokio::test]
async fn only_an_unrestricted_plan_request_carries_the_users_filter() {
    let lake = Lake::new().await;
    let sql = "select id from sales.events where kind = 'b' and id > 1";
    let server = Policy {
        server_planning: true,
        plan_tasks: true,
        ..Default::default()
    };
    lake.policy("", server.clone());
    assert_eq!(rows(&lake, sql).await, ["2", "4", "6"]);
    lake.policy(
        "",
        Policy {
            restrictions: filter(
                json!({"type": "lt", "left": {"type": "reference", "id": 1}, "right": 5}),
            ),
            ..server
        },
    );
    assert_eq!(rows(&lake, sql).await, ["2", "4"]);
    let plans: Vec<Value> = lake
        .recorded()
        .into_iter()
        .filter(|r| r.path.ends_with("/plan"))
        .map(|r| r.body)
        .collect();
    assert_eq!(
        plans[0]["filter"],
        json!({
            "type": "and",
            "left": {"type": "eq", "term": "kind", "value": "b"},
            "right": {"type": "gt", "term": "id", "value": 1},
        })
    );
    assert!(plans[1].get("filter").is_none(), "{}", plans[1]);
    let expanded = lake
        .recorded()
        .iter()
        .filter(|r| r.path.ends_with("/tasks"))
        .count();
    assert_eq!(expanded, 4, "two files in each query");
}

#[tokio::test]
async fn paths_use_the_prefix_as_sent_and_the_separator_as_advertised() {
    let lake = Lake::new().await;
    lake.stub.0.lock().unwrap().overrides = HashMap::from([
        ("prefix".to_string(), "team/lake%20one".to_string()),
        ("namespace-separator".to_string(), "%2E".to_string()),
    ]);
    assert_eq!(rows(&lake, "select x from \"a.b\".t").await, ["42"]);
    let listed = rows(
        &lake,
        "select table_schema, table_name from information_schema.tables where table_schema = 'a.b'",
    )
    .await;
    assert_eq!(listed, ["a.b|t"]);
}

#[tokio::test]
async fn a_closed_namespace_does_not_hide_the_others() {
    let lake = Lake::new().await;
    lake.policy(
        "",
        Policy {
            closed: vec!["shop".into()],
            ..Default::default()
        },
    );
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let tables = lens.tables(cred, corr, None).await.unwrap();
    assert!(
        tables
            .iter()
            .any(|t| t.name == "orders" && t.namespace == ["sales"])
    );
    assert!(tables.iter().all(|t| t.namespace != ["shop"]));
    let schemas = rows(
        &lake,
        "select distinct table_schema from information_schema.tables",
    )
    .await;
    assert!(schemas.contains(&"sales".to_string()));
    let e = run(&lake, "select * from sales.ordrs").await.unwrap_err();
    assert!(e.to_string().contains("sales.orders"), "{e}");
}

#[tokio::test]
async fn listing_names_loads_no_table() {
    let lake = Lake::new().await;
    rows(
        &lake,
        "select table_name, table_type from information_schema.tables",
    )
    .await;
    let loads = lake
        .recorded()
        .iter()
        .filter(|r| r.path.contains("/tables/"))
        .count();
    assert_eq!(loads, 0);
}

#[tokio::test]
async fn a_large_file_is_split_and_every_row_read_once() {
    let lake = Lake::new().await;
    // 80 MB in 10 row groups: incompressible, so the file is as large as the data.
    let n = 10_000_000i64;
    let v: Vec<i64> = (0..n)
        .map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15u64 as i64))
        .collect();
    let sum = v.iter().fold(0i64, |a, b| a.wrapping_add(*b));
    lake.add_table(
        "large",
        schema(vec![long(1, "v")]),
        None,
        vec![(batch(vec![longs("v", Some(1), &v)]), Struct::empty())],
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build(),
    )
    .await;
    let out = run(&lake, "select count(*), sum(v) from sales.large")
        .await
        .unwrap();
    let col = |i: usize| {
        out.batches[0]
            .column(i)
            .as_primitive::<Int64Type>()
            .value(0)
    };
    assert_eq!((col(0), col(1)), (n, sum));
    assert_eq!(out.provenance.files(), 1);
    let plan = rows(&lake, "explain select sum(v) from sales.large")
        .await
        .join("\n");
    assert!(plan.contains("files=1"), "{plan}");
}

/// Timestamps prune files but never reach the reader's row filter; the answer is the same.
#[tokio::test]
async fn a_filter_on_a_timestamp_keeps_its_rows() {
    let lake = Lake::new().await;
    let ts = NestedField::optional(1, "at", Type::Primitive(PrimitiveType::Timestamp));
    let file = |micros: Vec<i64>| {
        let unit = DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None);
        let at: ArrayRef = Arc::new(arrow::array::TimestampMicrosecondArray::from(micros));
        let field = fid(Field::new("at", unit, true), 1);
        (batch(vec![(field, at)]), Struct::empty())
    };
    lake.add_table(
        "clock",
        schema(vec![ts]),
        None,
        // 2023 and 2027, then 2023 only.
        vec![
            file(vec![1_700_000_000_000_000, 1_800_000_000_000_000]),
            file(vec![1_700_000_000_000_000]),
        ],
        WriterProperties::default(),
    )
    .await;
    for p in both() {
        lake.policy("", p);
        let later = "select count(*) from sales.clock where at > timestamp '2025-01-01T00:00:00'";
        assert_eq!(rows(&lake, later).await, ["1"]);
    }
}

/// A column added with a default has it in files written before.
#[tokio::test]
async fn a_filter_on_a_defaulted_column_keeps_its_rows() {
    let lake = Lake::new().await;
    lake.add_table(
        "defaulted",
        schema(vec![long(1, "id")]),
        None,
        vec![(batch(vec![longs("id", Some(1), &[1, 2])]), Struct::empty())],
        WriterProperties::default(),
    )
    .await;
    lake.edit_metadata("sales", "defaulted", |md| {
        md["format-version"] = json!(3);
        md["next-row-id"] = json!(0);
    });
    lake.evolve("sales", "defaulted", |f| {
        f.push(json!({"id": 2, "name": "tier", "required": false, "type": "long", "initial-default": 5, "write-default": 5}));
    });
    for p in both() {
        lake.policy("", p);
        assert_eq!(
            rows(&lake, "select id, tier from sales.defaulted where tier = 5").await,
            ["1|5", "2|5"]
        );
    }
}

/// Columns are found by field id, also when a rename and a reorder leave the types in place.
#[tokio::test]
async fn ids_survive_a_rename_with_a_reorder() {
    let lake = Lake::new().await;
    lake.evolve("sales", "events", |f| {
        f[1]["name"] = json!("category");
        let note = f.remove(3);
        f.insert(1, note);
    });
    let sql = "select id, note, category from sales.events where id = 2";
    for p in both() {
        lake.policy("", p.clone());
        assert_eq!(rows(&lake, sql).await, ["2|x|b"]);
        lake.policy(
            "",
            Policy {
                restrictions: Some(json!({"required-column-projections":
                    [{"field-id": 2, "action": "replace-with-null"}]})),
                ..p
            },
        );
        assert_eq!(rows(&lake, sql).await, ["2|x|"]);
    }
}

/// Page indexes the reader cannot read are not consulted.
#[tokio::test]
async fn null_checks_work_on_every_type() {
    use arrow::array::{BinaryArray, FixedSizeBinaryArray};
    let lake = Lake::new().await;
    let uuid = FixedSizeBinaryArray::try_from_iter([[1u8; 16], [2; 16]].into_iter()).unwrap();
    let raw = BinaryArray::from(vec![Some(&[0xffu8, 0xfe][..]), None]);
    let file = batch(vec![
        (
            fid(Field::new("u", DataType::FixedSizeBinary(16), true), 1),
            Arc::new(uuid) as ArrayRef,
        ),
        (fid(Field::new("b", DataType::Binary, true), 2), {
            Arc::new(raw) as ArrayRef
        }),
    ]);
    let optional = |id, name: &str, t| NestedField::optional(id, name, Type::Primitive(t));
    lake.add_table(
        "odd",
        schema(vec![
            optional(1, "u", PrimitiveType::Uuid),
            optional(2, "b", PrimitiveType::Binary),
        ]),
        None,
        vec![(file, Struct::empty())],
        WriterProperties::default(),
    )
    .await;
    for (filter, n) in [("u is not null", "2"), ("b is null", "1")] {
        let sql = format!("select count(*) from sales.odd where {filter}");
        assert_eq!(rows(&lake, &sql).await, [n], "{filter}");
    }
}

/// A literal that does not fit its column would be rounded, and show rows the policy hides.
#[tokio::test]
async fn policies_are_applied_as_written_or_not_at_all() {
    let lake = Lake::new().await;
    let filter = |id: i64, right: Value| Policy {
        restrictions: Some(json!({"required-row-filter":
            {"type": "gt-eq", "left": {"type": "reference", "id": id}, "right": right}})),
        ..Default::default()
    };
    let sql = "select count(*) from sales.events";
    lake.policy("", filter(1, json!(2)));
    assert!(run(&lake, sql).await.is_ok());
    for (id, right) in [
        (1, json!(1.5)),
        (1, json!("1.5")),
        (4_294_967_297, json!(2)),
    ] {
        lake.policy("", filter(id, right.clone()));
        assert!(run(&lake, sql).await.is_err(), "{id} {right}");
    }
    lake.policy(
        "",
        Policy {
            restrictions: Some(json!({"required-column-projections":
                [{"field-id": 4_294_967_298i64, "action": "replace-with-null"}]})),
            ..Default::default()
        },
    );
    assert!(run(&lake, sql).await.is_err());
}

/// An equality delete on a partition column the file does not store: the reader would take the
/// value for NULL and keep the deleted row.
#[tokio::test]
async fn deletes_that_cannot_be_applied_fail_the_query() {
    let lake = Lake::new().await;
    parted(&lake).await;
    let delete = |ids: Value, file: &(String, u64)| Policy {
        server_planning: true,
        position_delete: Some(file.clone()),
        delete_extra: Some(json!({"content": "equality-deletes", "equality-ids": ids})),
        ..Default::default()
    };
    let sql = "select id from sales.parted";
    let all = rows(&lake, sql).await;
    let id = batch(vec![longs("id", Some(1), &[1])]);
    let by_id = lake.write_parquet("by-id", &id);
    lake.policy("", delete(json!([1]), &by_id));
    assert_eq!(rows(&lake, sql).await.len(), all.len() - 1);
    let day = batch(vec![longs("day", Some(2), &[10])]);
    let by_day = lake.write_parquet("by-day", &day);
    lake.policy("", delete(json!([2]), &by_day));
    let e = run(&lake, sql).await.unwrap_err().to_string();
    assert!(e.contains("deletes cannot be applied"), "{e}");
    lake.policy("", delete(json!(null), &by_id));
    let e = run(&lake, sql).await.unwrap_err().to_string();
    assert!(e.contains("without equality-ids"), "{e}");
}

/// A restriction on a field inside a column needs that field's id or name in the file.
#[tokio::test]
async fn nested_restrictions_are_matched_or_refused() {
    use arrow::array::StructArray;
    let lake = Lake::new().await;
    let inner = Field::new("country", DataType::Int64, true);
    let person = StructArray::from(vec![(
        Arc::new(inner.clone()),
        Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
    )]);
    let file = batch(vec![
        longs("id", None, &[1, 2]),
        (
            Field::new("person", DataType::Struct(vec![inner].into()), true),
            Arc::new(person),
        ),
    ]);
    let person = Type::Struct(iceberg::spec::StructType::new(vec![Arc::new(
        NestedField::optional(3, "country", Type::Primitive(PrimitiveType::Long)),
    )]));
    lake.add_table(
        "people",
        schema(vec![
            long(1, "id"),
            NestedField::optional(2, "person", person),
        ]),
        None,
        vec![(file, Struct::empty())],
        WriterProperties::default(),
    )
    .await;
    lake.edit_metadata("sales", "people", |md| {
        md["properties"]["schema.name-mapping.default"] = json!(
            json!([{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["person"],
                "fields": [{"field-id": 3, "names": ["country"]}]}])
            .to_string()
        );
    });
    for p in both() {
        lake.policy(
            "",
            Policy {
                restrictions: Some(json!({"required-row-filter":
                    {"type": "not-eq", "left": {"type": "reference", "id": 3}, "right": 1}})),
                ..p
            },
        );
        let e = run(&lake, "select id from sales.people").await;
        let e = e.map(|o| o.provenance.rows).unwrap_err().to_string();
        assert!(e.contains("a field inside a column"), "{e}");
    }
}

#[tokio::test]
async fn show_tables_works_behind_a_comment() {
    let lake = Lake::new().await;
    for sql in [
        "show tables",
        "/* all */ show tables",
        "-- all\nSHOW TABLES",
    ] {
        assert!(!rows(&lake, sql).await.is_empty(), "{sql}");
    }
}
