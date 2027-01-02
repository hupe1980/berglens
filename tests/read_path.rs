//! The read path against a stub REST catalog: client and server planning, pre-signed files,
//! deletes, listings, read-only refusals, errors.

mod support;

use arrow::array::{AsArray, Int64Array};
use berglens::error::Error;
use berglens::session::Lens;
use berglens::trace::Correlation;
use serde_json::json;
use support::{Lake, Policy};

async fn run(
    lake: &Lake,
    token: Option<&str>,
    sql: &str,
) -> Result<berglens::session::QueryOutput, Error> {
    let lens = Lens::new(&lake.config(token)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    lens.query(cred, corr, sql).await
}

fn count(out: &berglens::session::QueryOutput) -> i64 {
    out.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn client_planned_query_with_provenance() {
    let lake = Lake::new().await;
    let out = run(&lake, None, "select count(*) from sales.orders")
        .await
        .unwrap();
    assert_eq!(count(&out), 10);
    let p = &out.provenance;
    assert_eq!(p.tables.len(), 1);
    assert_eq!(p.tables[0].table, "sales.orders");
    assert!(p.tables[0].snapshot_id.is_some());
    assert_eq!(p.tables[0].planning, "client");
    assert_eq!(p.files(), 1);
    assert!(p.bytes() > 0);
    assert_eq!(p.identity, "direct");
}

const RECREATED: &str = "11111111-2222-3333-4444-555555555555";

/// A name and a snapshot id do not identify a table: one dropped and created again may have both.
#[tokio::test]
async fn provenance_names_the_table_not_only_its_name() {
    let lake = Lake::new().await;
    lake.policy(
        "planned",
        Policy {
            server_planning: true,
            ..Default::default()
        },
    );
    // Two scans, merged into one entry.
    let sql = "select id from sales.orders union all select id from sales.orders";
    let read = async |token| {
        let mut out = run(&lake, token, sql).await.unwrap();
        assert_eq!(out.provenance.tables.len(), 1);
        out.provenance.tables.remove(0)
    };
    let (first, first_planned) = (read(None).await, read(Some("planned")).await);
    lake.edit_metadata("sales", "orders", |m| m["table-uuid"] = json!(RECREATED));
    let (second, second_planned) = (read(None).await, read(Some("planned")).await);
    assert_eq!(first_planned.planning, "server");
    assert_eq!(first.table_uuid, first_planned.table_uuid);
    assert_ne!(first.table_uuid, second.table_uuid);
    for t in [&second, &second_planned] {
        assert_eq!(t.table_uuid.as_deref(), Some(RECREATED));
        assert_eq!((&t.table, t.snapshot_id), (&first.table, first.snapshot_id));
    }

    // The metadata has more to tell than a caller should hear: locations, credentials.
    let v = serde_json::to_value(&second).unwrap();
    let mut keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "bytes",
            "files",
            "planning",
            "restrictions",
            "snapshot_id",
            "table",
            "table_uuid"
        ]
    );

    // What the parser fills in for a v1 table without a UUID is not one.
    lake.edit_metadata("sales", "orders", |m| {
        m["table-uuid"] = json!("00000000-0000-0000-0000-000000000000");
    });
    for token in [None, Some("planned")] {
        let v = serde_json::to_value(read(token).await).unwrap();
        assert!(v.get("table_uuid").is_none(), "{v}");
    }
}

/// The catalog plans by name, after the load: the files of a table created meanwhile must not be read
/// under the restrictions of the one before.
#[tokio::test]
async fn a_table_replaced_before_the_catalog_plans_is_not_read() {
    let lake = Lake::new().await;
    lake.policy(
        "planned",
        Policy {
            server_planning: true,
            ..Default::default()
        },
    );
    lake.replace_after("orders", 1, RECREATED);
    let sql = "select count(*) from sales.orders";
    let e = run(&lake, Some("planned"), sql).await.unwrap_err();
    assert!(
        matches!(&e, berglens::error::Error::Upstream(m) if m.contains("sales.orders was replaced")),
        "{e:?}"
    );
    assert!(lake.recorded().iter().any(|r| r.path.ends_with("/plan")));
    // Again, as the message says.
    let out = run(&lake, Some("planned"), sql).await.unwrap();
    assert_eq!(count(&out), 10);
}

/// Each name of a table is loaded for itself: what differs between them is never merged away.
#[tokio::test]
async fn refs_and_replaced_tables_stay_apart_in_provenance() {
    let lake = Lake::new().await;
    let sql = r#"select id from sales.events union all select id from sales."events@main""#;
    let out = run(&lake, None, sql).await.unwrap();
    let t = &out.provenance.tables;
    assert_eq!(t.len(), 2, "{t:?}");
    assert_eq!(t[0].snapshot_id, t[1].snapshot_id);
    assert_eq!(t[0].table_uuid, t[1].table_uuid);
    let mut refs = [t[0].reference.as_deref(), t[1].reference.as_deref()];
    refs.sort_unstable();
    assert_eq!(refs, [None, Some("main")]);
    let footer = berglens::output::footer(&out.provenance, false);
    assert!(!footer.contains(t[0].table_uuid.as_deref().unwrap()));

    lake.replace_after("events", 1, RECREATED);
    let out = run(&lake, None, sql).await.unwrap();
    let t = &out.provenance.tables;
    assert_eq!(t.len(), 2, "{t:?}");
    assert_ne!(t[0].table_uuid, t[1].table_uuid);
    let footer = berglens::output::footer(&out.provenance, false);
    assert!(footer.contains(&format!("({RECREATED})")), "{footer}");
}

#[tokio::test]
async fn server_planning_with_presigned_urls_and_deletes() {
    let lake = Lake::new().await;
    let (data, _) = lake.orders_data_file().await;
    let del = lake.write_position_deletes(&data, &[0, 1]);
    lake.policy(
        "",
        Policy {
            server_planning: true,
            presign: true,
            position_delete: Some(del.clone()),
            delete_references: Some(data.clone()),
            ..Default::default()
        },
    );
    let out = run(&lake, None, "select count(*) from sales.orders")
        .await
        .unwrap();
    assert_eq!(
        count(&out),
        8,
        "two rows deleted by the position delete file"
    );
    assert_eq!(out.provenance.tables[0].planning, "server");
    assert!(lake.recorded().iter().any(|r| r.path.ends_with("/plan")));
    // Without referenced-data-file the original location is unknown: fail, never resurrect rows.
    lake.policy(
        "",
        Policy {
            server_planning: true,
            presign: true,
            position_delete: Some(del),
            ..Default::default()
        },
    );
    let e = run(&lake, None, "select count(*) from sales.orders")
        .await
        .unwrap_err();
    assert!(
        e.to_string().contains("will not return deleted rows"),
        "{e}"
    );
    assert!(!e.to_string().contains("SECRETSIG"));
}

#[tokio::test]
async fn client_planned_deletes_are_applied_without_presign() {
    let lake = Lake::new().await;
    let (data, _) = lake.orders_data_file().await;
    let del = lake.write_position_deletes(&data, &[9]);
    lake.policy(
        "",
        Policy {
            server_planning: true,
            position_delete: Some(del),
            ..Default::default()
        },
    );
    let out = run(&lake, None, "select count(*) from sales.orders")
        .await
        .unwrap();
    assert_eq!(count(&out), 9);
}

#[tokio::test]
async fn uncovered_file_is_refused_without_its_signature() {
    let lake = Lake::new().await;
    lake.policy(
        "",
        Policy {
            server_planning: true,
            cred_prefix: Some("s3://elsewhere".into()),
            ..Default::default()
        },
    );
    let e = run(&lake, None, "select count(*) from sales.orders")
        .await
        .unwrap_err();
    assert!(
        e.to_string()
            .contains("no credential returned by the catalog covers"),
        "{e}"
    );
}

#[tokio::test]
async fn empty_table_and_multi_level_namespace() {
    let lake = Lake::new().await;
    let out = run(&lake, None, "select count(*) from sales.empty")
        .await
        .unwrap();
    assert_eq!(count(&out), 0);
    assert_eq!(out.provenance.tables[0].snapshot_id, None);
    let out = run(&lake, None, "select x from \"a.b\".t").await.unwrap();
    assert_eq!(
        out.batches[0]
            .column(0)
            .as_primitive::<arrow::datatypes::Int32Type>()
            .value(0),
        42
    );
}

#[tokio::test]
async fn unknown_table_suggests_close_names() {
    let lake = Lake::new().await;
    let e = run(&lake, None, "select * from sales.ordrs")
        .await
        .unwrap_err();
    match e {
        Error::TableNotFound { suggestion, .. } => {
            assert!(suggestion.contains("sales.orders"), "{suggestion}")
        }
        other => panic!("{other}"),
    }
}

#[tokio::test]
async fn writes_and_local_files_are_refused() {
    let lake = Lake::new().await;
    for sql in [
        "insert into sales.orders select * from sales.orders",
        "create table x as select 1",
        "create external table x stored as csv location '/etc/passwd'",
        "copy (select 1) to '/tmp/x.csv'",
        "set datafusion.execution.batch_size = 1",
        "drop table sales.orders",
    ] {
        let e = run(&lake, None, sql).await.unwrap_err();
        assert!(matches!(e, Error::ReadOnly(_)), "{sql}: {e}");
    }
    for sql in [
        "select * from '/etc/passwd'",
        "select * from read_csv('/etc/passwd')",
    ] {
        assert!(run(&lake, None, sql).await.is_err(), "{sql}");
    }
}

#[tokio::test]
async fn tables_listing_marks_restricted() {
    let lake = Lake::new().await;
    lake.policy("", Policy { restrictions: Some(serde_json::json!({"required-row-filter": {"type": "eq", "left": {"type": "reference", "id": 2}, "right": "EU"}})), ..Default::default() });
    let lens = Lens::new(&lake.config(None)).unwrap();
    let corr = Correlation::new(None, None);
    let cred = lens.identity().for_cli(&corr).await.unwrap();
    let t = lens.tables(cred, corr, None).await.unwrap();
    let orders = t.iter().find(|t| t.name == "orders").unwrap();
    assert_eq!(orders.restricted, Some(true));
    assert!(
        t.iter()
            .any(|t| t.namespace == vec!["a", "b"] && t.name == "t")
    );
}

#[tokio::test]
async fn information_schema_lists_tables() {
    let lake = Lake::new().await;
    let out = run(&lake, None, "select table_schema, table_name from information_schema.tables where table_catalog = 'iceberg' order by 1, 2").await.unwrap();
    let names: Vec<String> = out
        .batches
        .iter()
        .flat_map(|b| {
            b.column(1)
                .as_string::<i32>()
                .iter()
                .map(|v| v.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(names.contains(&"orders".to_string()), "{names:?}");
}
