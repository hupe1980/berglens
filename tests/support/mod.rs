//! Hermetic test fixtures: real Iceberg tables in a temp dir, served by an in-process stub REST
//! catalog that also plays the identity provider and a pre-signing file server.
#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{
    ArrayRef, Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use berglens::config::{Config, IdentityMode};
use berglens::secret::Secret;
use futures::TryStreamExt;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Literal, NestedField, PrimitiveType, Schema,
    Struct, StructType, Type, UnboundPartitionSpec,
};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};

pub const PEM: &str = include_str!("test_rsa.pem");
pub const N: &str = include_str!("test_rsa.n");
pub const ISSUER_PATH: &str = "/idp";
pub const AUDIENCE: &str = "berglens";

/// What the stub catalog does for a caller presenting a given token.
#[derive(Clone, Debug, Default)]
pub struct Policy {
    /// `read-restrictions` JSON for every table (None: unrestricted).
    pub restrictions: Option<Value>,
    /// Apply `restrictions` only to the table with this name.
    pub only_table: Option<String>,
    /// `server` to require server-side planning.
    pub server_planning: bool,
    /// Serve planned files as pre-signed http URLs instead of their paths.
    pub presign: bool,
    /// Storage-credential prefix returned with loads and plans; None = warehouse root.
    pub cred_prefix: Option<String>,
    /// Attach this position-delete file to every planned task: (path, size).
    pub position_delete: Option<(String, u64)>,
    /// Keys to set on that delete file, over those of a position-delete file.
    pub delete_extra: Option<Value>,
    /// Set `referenced-data-file` on that delete file to this location.
    pub delete_references: Option<String>,
    /// Tables (`ns.table`) the catalog says do not exist for this caller.
    pub hidden: Vec<String>,
    /// Tables (`ns.table`) whose load the catalog answers with 503.
    pub unavailable: Vec<String>,
    /// Namespaces (dotted) whose tables this caller may not list.
    pub closed: Vec<String>,
    /// Hand out each planned file as a plan task of its own.
    pub plan_tasks: bool,
}

#[derive(Clone, Debug)]
pub struct Recorded {
    pub method: String,
    pub path: String,
    pub authorization: Option<String>,
    pub request_id: Option<String>,
    pub traceparent: Option<String>,
    /// JSON body, for plan requests.
    pub body: Value,
}

#[derive(Default)]
pub struct StubState {
    pub tables: HashMap<String, (Value, String)>, // "ns\u{1f}name" -> (metadata, location)
    pub namespaces: Vec<Vec<String>>,
    pub policies: HashMap<String, Policy>, // bearer token ("" = anonymous) -> policy
    pub recorded: Vec<Recorded>,
    pub delay: Option<Duration>,
    pub loop_page_token: bool,
    pub warehouse: String,
    pub base: String,
    pub exchanges: Vec<(String, String)>, // (subject_token, issued)
    pub overrides: HashMap<String, String>, // sent by /v1/config
    pub fail_jwks: bool,
    /// Appended to the issuer the discovery document names.
    pub issuer_suffix: String,
    /// What the token endpoint answers instead of a token: status and OAuth error code.
    pub refuse_token: Option<(u16, String)>,
    /// Tables dropped and created again: once `ns\u{1f}name` was loaded that many times, it has this
    /// UUID and is otherwise the same, snapshot ids included.
    pub replace_after: HashMap<String, (usize, String)>,
}

#[derive(Clone)]
pub struct Stub(pub Arc<Mutex<StubState>>);

pub struct Lake {
    pub dir: tempfile::TempDir,
    pub base: String,
    pub stub: Stub,
    pub catalog: Arc<dyn Catalog>,
}

pub fn orders_schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "email", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(4, "card", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(5, "amount", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(6, "ts", Type::Primitive(PrimitiveType::Timestamptz)).into(),
            NestedField::optional(7, "day", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(8, "code", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(
                9,
                "customer",
                Type::Struct(StructType::new(vec![
                    NestedField::optional(10, "ssn", Type::Primitive(PrimitiveType::String)).into(),
                ])),
            )
            .into(),
        ])
        .build()
        .unwrap()
}

pub fn fid(f: Field, id: i32) -> Field {
    f.with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        id.to_string(),
    )]))
}

/// The ten rows of `sales.orders`: ids 1..=10, regions alternate EU/US, x = id.
pub fn orders_batch() -> RecordBatch {
    let ssn = fid(Field::new("ssn", DataType::Utf8, true), 10);
    let schema = Arc::new(ArrowSchema::new(vec![
        fid(Field::new("id", DataType::Int64, false), 1),
        fid(Field::new("region", DataType::Utf8, true), 2),
        fid(Field::new("email", DataType::Utf8, true), 3),
        fid(Field::new("card", DataType::Utf8, true), 4),
        fid(Field::new("amount", DataType::Float64, true), 5),
        fid(
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                true,
            ),
            6,
        ),
        fid(Field::new("day", DataType::Date32, true), 7),
        fid(Field::new("code", DataType::Int32, true), 8),
        fid(
            Field::new("customer", DataType::Struct(vec![ssn.clone()].into()), true),
            9,
        ),
    ]));
    let ids: Vec<i64> = (1..=10).collect();
    let region: Vec<&str> = ids
        .iter()
        .map(|i| if i % 2 == 1 { "EU" } else { "US" })
        .collect();
    let email: Vec<String> = ids.iter().map(|i| format!("user{i}@example.org")).collect();
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.clone())),
        Arc::new(StringArray::from(region)),
        Arc::new(StringArray::from(email)),
        Arc::new(StringArray::from(vec!["4111-1111-1111-4444"; 10])),
        Arc::new(Float64Array::from(
            ids.iter().map(|i| *i as f64 * 10.0).collect::<Vec<_>>(),
        )),
        Arc::new(
            TimestampMicrosecondArray::from(vec![1_721_052_000_000_000i64; 10])
                .with_timezone("+00:00"),
        ),
        Arc::new(Date32Array::from(vec![19919; 10])),
        Arc::new(Int32Array::from(
            ids.iter().map(|i| *i as i32).collect::<Vec<_>>(),
        )),
        Arc::new(StructArray::from(vec![(
            Arc::new(ssn),
            Arc::new(StringArray::from(vec!["123-45-6789"; 10])) as ArrayRef,
        )])),
    ];
    RecordBatch::try_new(schema, cols).unwrap()
}

impl Lake {
    /// A warehouse with `sales.orders` (10 rows), `sales.empty` (no snapshot) and `a.b.t` (1 row).
    pub async fn new() -> Lake {
        let dir = tempfile::tempdir().unwrap();
        let warehouse = format!("file://{}", dir.path().join("wh").display());
        let catalog: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .with_storage_factory(Arc::new(
                    iceberg_storage_opendal::OpenDalResolvingStorageFactory::new(),
                ))
                .load(
                    "memory",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse.clone())]),
                )
                .await
                .unwrap(),
        );
        let sales = NamespaceIdent::new("sales".into());
        catalog
            .create_namespace(&sales, HashMap::new())
            .await
            .unwrap();
        let ab = NamespaceIdent::from_strs(["a", "b"]).unwrap();
        catalog
            .create_namespace(&NamespaceIdent::new("a".into()), HashMap::new())
            .await
            .unwrap();
        catalog.create_namespace(&ab, HashMap::new()).await.unwrap();
        create_with_rows(
            &catalog,
            &sales,
            "orders",
            orders_schema(),
            Some(orders_batch()),
        )
        .await;
        create_with_rows(&catalog, &sales, "empty", orders_schema(), None).await;
        let small = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let b = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![fid(
                Field::new("x", DataType::Int32, false),
                1,
            )])),
            vec![Arc::new(Int32Array::from(vec![42]))],
        )
        .unwrap();
        create_with_rows(&catalog, &ab, "t", small, Some(b)).await;
        let events_snapshots = create_events(&catalog, &sales).await;

        // The Ossie wide-table worked examples (Appendix B.1/B.2).
        let shop = NamespaceIdent::new("shop".into());
        catalog
            .create_namespace(&shop, HashMap::new())
            .await
            .unwrap();
        let s = |v: &[&str]| Col::Str(v.iter().map(|x| Some(x.to_string())).collect());
        let n = |v: &[f64]| Col::F64(v.to_vec());
        create_cols(
            &catalog,
            &shop,
            "customers",
            vec![
                ("customer_id", s(&["C1", "C2", "C3", "C4"])),
                ("region", s(&["EAST", "EAST", "WEST", "NORTH"])),
                ("segment", s(&["SMB", "ENT", "SMB", "SMB"])),
                ("rate", n(&[1.0, 1.0, 1.0, 1.0])),
            ],
        )
        .await;
        create_cols(
            &catalog,
            &shop,
            "orders",
            vec![
                ("order_id", s(&["O1", "O2", "O3", "O4"])),
                ("customer_id", s(&["C1", "C1", "C2", "C3"])),
                ("amount", n(&[100.0, 200.0, 50.0, 300.0])),
                ("status", s(&["open", "done", "done", "open"])),
            ],
        )
        .await;
        create_cols(
            &catalog,
            &shop,
            "returns",
            vec![
                ("return_id", s(&["R1", "R2"])),
                ("customer_id", s(&["C1", "C4"])),
                ("amount", n(&[25.0, 10.0])),
                ("reason", s(&["damaged", "late"])),
            ],
        )
        .await;
        create_cols(
            &catalog,
            &shop,
            "visits",
            vec![
                ("visit_id", s(&["V1", "V2", "V3"])),
                ("customer_id", s(&["C4", "C4", "C3"])),
                ("channel", s(&["web", "app", "Germany shop"])),
            ],
        )
        .await;

        create_scott(&catalog).await;

        let mut st = StubState {
            warehouse: warehouse.clone(),
            ..Default::default()
        };
        st.namespaces = vec![
            vec!["sales".into()],
            vec!["a".into()],
            vec!["a".into(), "b".into()],
            vec!["shop".into()],
            vec!["scott".into()],
        ];
        for (ns, name) in [
            (vec!["sales"], "orders"),
            (vec!["sales"], "empty"),
            (vec!["sales"], "events"),
            (vec!["a", "b"], "t"),
            (vec!["shop"], "customers"),
            (vec!["shop"], "orders"),
            (vec!["shop"], "returns"),
            (vec!["shop"], "visits"),
            (vec!["scott"], "dept"),
            (vec!["scott"], "emp"),
            (vec!["scott"], "bonus"),
            (vec!["scott"], "salgrade"),
            (vec!["scott"], "pet"),
        ] {
            let ident = TableIdent::from_strs(ns.iter().copied().chain([name])).unwrap();
            let t = catalog.load_table(&ident).await.unwrap();
            let mut md = serde_json::to_value(t.metadata()).unwrap();
            if name == "events" {
                // main stays at the second append; the third is staged on branch `audit`
                // (write-audit-publish), and tag `v1` marks the first.
                let [s1, s2, s3] = events_snapshots;
                md["current-snapshot-id"] = json!(s2);
                md["refs"] = json!({
                    "main": {"snapshot-id": s2, "type": "branch"},
                    "audit": {"snapshot-id": s3, "type": "branch"},
                    "v1": {"snapshot-id": s1, "type": "tag"},
                });
            }
            st.tables.insert(
                format!("{}\u{1f}{name}", ns.join("\u{1f}")),
                (md, t.metadata_location().unwrap_or_default().to_string()),
            );
        }
        st.policies.insert(String::new(), Policy::default());
        let stub = Stub(Arc::new(Mutex::new(st)));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        stub.0.lock().unwrap().base = base.clone();
        let app = router(stub.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Lake {
            dir,
            base,
            stub,
            catalog,
        }
    }

    /// Set a key of the current snapshot's summary as the catalog serves it (e.g. to claim delete
    /// files, which iceberg-rust cannot commit).
    pub fn set_summary(&self, ns: &str, table: &str, key: &str, value: &str) {
        let mut st = self.stub.0.lock().unwrap();
        let (md, _) = st.tables.get_mut(&format!("{ns}\u{1f}{table}")).unwrap();
        let current = md["current-snapshot-id"].clone();
        for snap in md["snapshots"].as_array_mut().unwrap() {
            if snap["snapshot-id"] == current {
                snap["summary"][key] = json!(value);
            }
        }
    }

    /// Replace `sales.<table>` by one with `uuid` and the same snapshots, after `loads` more loads.
    pub fn replace_after(&self, table: &str, loads: usize, uuid: &str) {
        let key = format!("sales\u{1f}{table}");
        let mut st = self.stub.0.lock().unwrap();
        st.replace_after.insert(key, (loads, uuid.into()));
    }

    /// Edit the table metadata the catalog serves.
    pub fn edit_metadata(&self, ns: &str, table: &str, f: impl FnOnce(&mut Value)) {
        let mut st = self.stub.0.lock().unwrap();
        let (md, _) = st.tables.get_mut(&format!("{ns}\u{1f}{table}")).unwrap();
        f(md);
    }

    /// Add `sales.<name>`, one commit per file, each with its partition values. Files are written
    /// exactly as given: a batch without field ids gives a file without field ids.
    pub async fn add_table(
        &self,
        name: &str,
        schema: Schema,
        spec: Option<UnboundPartitionSpec>,
        files: Vec<(RecordBatch, Struct)>,
        props: WriterProperties,
    ) {
        let ns = NamespaceIdent::new("sales".into());
        let creation = TableCreation::builder()
            .name(name.to_string())
            .schema(schema);
        let creation = match spec {
            Some(s) => creation.partition_spec(s).build(),
            None => creation.build(),
        };
        let mut table = self.catalog.create_table(&ns, creation).await.unwrap();
        for (i, (batch, partition)) in files.into_iter().enumerate() {
            // Not by name: file systems may not tell `Orders` from `orders`.
            let file = format!("wh/{}-{i}.parquet", table.metadata().uuid());
            let path = self.dir.path().join(file);
            let mut w = parquet::arrow::ArrowWriter::try_new(
                std::fs::File::create(&path).unwrap(),
                batch.schema(),
                Some(props.clone()),
            )
            .unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
            let file = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(format!("file://{}", path.display()))
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(std::fs::metadata(&path).unwrap().len())
                .record_count(batch.num_rows() as u64)
                .partition(partition)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .build()
                .unwrap();
            let tx = Transaction::new(&table);
            let tx = tx
                .fast_append()
                .add_data_files(vec![file])
                .apply(tx)
                .unwrap();
            table = tx.commit(self.catalog.as_ref()).await.unwrap();
        }
        self.stub.0.lock().unwrap().tables.insert(
            format!("sales\u{1f}{name}"),
            (
                serde_json::to_value(table.metadata()).unwrap(),
                table.metadata_location().unwrap_or_default().to_string(),
            ),
        );
    }

    /// Make `edit` of the current schema's fields the table's new current schema.
    pub fn evolve(&self, ns: &str, table: &str, edit: impl FnOnce(&mut Vec<Value>)) {
        self.edit_metadata(ns, table, |md| {
            let current = md["current-schema-id"].clone();
            let schemas = md["schemas"].as_array_mut().unwrap();
            let mut next = schemas
                .iter()
                .find(|s| s["schema-id"] == current)
                .unwrap()
                .clone();
            edit(next["fields"].as_array_mut().unwrap());
            let id = schemas.len();
            next["schema-id"] = json!(id);
            schemas.push(next);
            md["current-schema-id"] = json!(id);
        });
    }

    pub fn policy(&self, token: &str, p: Policy) {
        self.stub
            .0
            .lock()
            .unwrap()
            .policies
            .insert(token.to_string(), p);
    }

    /// Create a table with rows and serve it.
    pub async fn add_rows(&self, ns: &str, table: &str, cols: Vec<(&str, Col)>) {
        create_cols(&self.catalog, &NamespaceIdent::new(ns.into()), table, cols).await;
        let ident = TableIdent::from_strs([ns, table]).unwrap();
        let t = self.catalog.load_table(&ident).await.unwrap();
        self.stub.0.lock().unwrap().tables.insert(
            format!("{ns}\u{1f}{table}"),
            (
                serde_json::to_value(t.metadata()).unwrap(),
                t.metadata_location().unwrap_or_default().to_string(),
            ),
        );
    }

    pub fn recorded(&self) -> Vec<Recorded> {
        self.stub.0.lock().unwrap().recorded.clone()
    }

    pub fn issuer(&self) -> String {
        format!("{}{ISSUER_PATH}", self.base)
    }

    /// A config pointing at the stub with `direct` identity and `token`, with the shop model.
    pub fn config(&self, token: Option<&str>) -> Config {
        let mut c = Config::default();
        c.metrics.models = vec![std::path::PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/shop.ossie.yaml"
        ))];
        c.catalog.url = Some(self.base.clone());
        c.identity.mode = Some(IdentityMode::Direct);
        c.identity.token = token.map(Secret::new);
        c
    }

    /// Location of the first data file of sales.orders.
    pub async fn orders_data_file(&self) -> (String, u64) {
        let t = self
            .catalog
            .load_table(&TableIdent::from_strs(["sales", "orders"]).unwrap())
            .await
            .unwrap();
        let tasks: Vec<_> = t
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        (
            tasks[0].data_file_path().to_string(),
            tasks[0].file_size_in_bytes(),
        )
    }

    /// Write a position-delete file deleting `positions` of `data_file`; returns (path, size).
    pub fn write_position_deletes(&self, data_file: &str, positions: &[i64]) -> (String, u64) {
        let schema = Arc::new(ArrowSchema::new(vec![
            fid(Field::new("file_path", DataType::Utf8, false), 2147483546),
            fid(Field::new("pos", DataType::Int64, false), 2147483545),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![data_file; positions.len()])),
                Arc::new(Int64Array::from(positions.to_vec())),
            ],
        )
        .unwrap();
        self.write_parquet("pos-deletes", &batch)
    }

    /// Write a Parquet file no table knows of; returns (path, size).
    pub fn write_parquet(&self, name: &str, batch: &RecordBatch) -> (String, u64) {
        let path = self.dir.path().join("wh").join(format!("{name}.parquet"));
        let f = std::fs::File::create(&path).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(batch).unwrap();
        w.close().unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        (format!("file://{}", path.display()), size)
    }
}

pub enum Col {
    Str(Vec<Option<String>>),
    F64(Vec<f64>),
    OptF64(Vec<Option<f64>>),
    I32(Vec<Option<i32>>),
    /// Days since 1970-01-01.
    Date(Vec<i32>),
}

/// The SCOTT schema of Apache Ossie's query compliance cases (compliance/query/scott/scott.sql).
async fn create_scott(catalog: &Arc<dyn Catalog>) {
    let ns = NamespaceIdent::new("scott".into());
    catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
    let s = |v: &[&str]| Col::Str(v.iter().map(|x| Some(x.to_string())).collect());
    let i = |v: &[i32]| Col::I32(v.iter().map(|x| Some(*x)).collect());
    let day = |d: &str| {
        let d: jiff::civil::Date = d.parse().unwrap();
        (d - jiff::civil::date(1970, 1, 1)).get_days()
    };
    create_cols(
        catalog,
        &ns,
        "dept",
        vec![
            ("deptno", i(&[10, 20, 30, 40])),
            (
                "dname",
                s(&["ACCOUNTING", "RESEARCH", "SALES", "OPERATIONS"]),
            ),
            ("loc", s(&["NEW YORK", "DALLAS", "CHICAGO", "BOSTON"])),
        ],
    )
    .await;
    // empno, ename, job, mgr, hiredate, sal, comm, deptno
    type Emp<'a> = (
        i32,
        &'a str,
        &'a str,
        Option<i32>,
        &'a str,
        f64,
        Option<f64>,
        i32,
    );
    let emp: [Emp; 14] = [
        (
            7369,
            "SMITH",
            "CLERK",
            Some(7902),
            "1980-12-17",
            800.0,
            None,
            20,
        ),
        (
            7499,
            "ALLEN",
            "SALESMAN",
            Some(7698),
            "1981-02-20",
            1600.0,
            Some(300.0),
            30,
        ),
        (
            7521,
            "WARD",
            "SALESMAN",
            Some(7698),
            "1981-02-22",
            1250.0,
            Some(500.0),
            30,
        ),
        (
            7566,
            "JONES",
            "MANAGER",
            Some(7839),
            "1981-02-04",
            2975.0,
            None,
            20,
        ),
        (
            7654,
            "MARTIN",
            "SALESMAN",
            Some(7698),
            "1981-09-28",
            1250.0,
            Some(1400.0),
            30,
        ),
        (
            7698,
            "BLAKE",
            "MANAGER",
            Some(7839),
            "1981-01-05",
            2850.0,
            None,
            30,
        ),
        (
            7782,
            "CLARK",
            "MANAGER",
            Some(7839),
            "1981-06-09",
            2450.0,
            None,
            10,
        ),
        (
            7788,
            "SCOTT",
            "ANALYST",
            Some(7566),
            "1987-04-19",
            3000.0,
            None,
            20,
        ),
        (
            7839,
            "KING",
            "PRESIDENT",
            None,
            "1981-11-17",
            5000.0,
            None,
            10,
        ),
        (
            7844,
            "TURNER",
            "SALESMAN",
            Some(7698),
            "1981-09-08",
            1500.0,
            Some(0.0),
            30,
        ),
        (
            7876,
            "ADAMS",
            "CLERK",
            Some(7788),
            "1987-05-23",
            1100.0,
            None,
            20,
        ),
        (
            7900,
            "JAMES",
            "CLERK",
            Some(7698),
            "1981-12-03",
            950.0,
            None,
            30,
        ),
        (
            7902,
            "FORD",
            "ANALYST",
            Some(7566),
            "1981-12-03",
            3000.0,
            None,
            20,
        ),
        (
            7934,
            "MILLER",
            "CLERK",
            Some(7782),
            "1982-01-23",
            1300.0,
            None,
            10,
        ),
    ];
    create_cols(
        catalog,
        &ns,
        "emp",
        vec![
            ("empno", i(&emp.map(|e| e.0))),
            ("ename", s(&emp.map(|e| e.1))),
            ("job", s(&emp.map(|e| e.2))),
            ("mgr", Col::I32(emp.map(|e| e.3).to_vec())),
            ("hiredate", Col::Date(emp.map(|e| day(e.4)).to_vec())),
            ("sal", Col::F64(emp.map(|e| e.5).to_vec())),
            ("comm", Col::OptF64(emp.map(|e| e.6).to_vec())),
            ("deptno", i(&emp.map(|e| e.7))),
        ],
    )
    .await;
    create_cols(
        catalog,
        &ns,
        "bonus",
        vec![
            ("ename", s(&["JONES", "JONES", "KING"])),
            ("job", s(&["MANAGER", "MANAGER", "PRESIDENT"])),
            ("sal", Col::F64(vec![2975.0, 2975.0, 5000.0])),
            ("comm", Col::F64(vec![200.0, 300.0, 1000.0])),
        ],
    )
    .await;
    create_cols(
        catalog,
        &ns,
        "salgrade",
        vec![
            ("grade", i(&[1, 2, 3, 4, 5])),
            ("losal", i(&[700, 1201, 1401, 2001, 3001])),
            ("hisal", i(&[1200, 1400, 2000, 3000, 9999])),
        ],
    )
    .await;
    create_cols(
        catalog,
        &ns,
        "pet",
        vec![
            (
                "pname",
                s(&[
                    "FELIX", "HAMMY", "OREO", "RUBY", "SNOOPY", "STEALTH", "TIGER", "TRAMP",
                ]),
            ),
            (
                "empno",
                Col::I32(vec![
                    Some(7566),
                    Some(7876),
                    Some(7566),
                    Some(7566),
                    Some(7499),
                    Some(7902),
                    Some(7788),
                    None,
                ]),
            ),
            (
                "species",
                s(&["CAT", "HAMSTER", "CAT", "DOG", "DOG", "CAT", "CAT", "DOG"]),
            ),
            ("age", i(&[5, 1, 2, 7, 7, 5, 3, 4])),
        ],
    )
    .await;
}

/// `sales.events`: three appends of three rows (one file each); returns the snapshot ids.
async fn create_events(catalog: &Arc<dyn Catalog>, ns: &NamespaceIdent) -> [i64; 3] {
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "kind", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "day", Type::Primitive(PrimitiveType::Date)).into(),
            NestedField::optional(4, "note", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder()
        .name("events".to_string())
        .schema(schema)
        .build();
    catalog.create_table(ns, creation).await.unwrap();
    let ident = TableIdent::new(ns.clone(), "events".into());
    let arrow = Arc::new(ArrowSchema::new(vec![
        fid(Field::new("id", DataType::Int64, false), 1),
        fid(Field::new("kind", DataType::Utf8, true), 2),
        fid(Field::new("day", DataType::Date32, true), 3),
        fid(Field::new("note", DataType::Utf8, true), 4),
    ]));
    // `note` has nulls in every file: 2, 2 and 2.
    let notes = [
        [None, Some("x"), None],
        [Some("y"), None, None],
        [None, None, Some("z")],
    ];
    let mut ids = [0; 3];
    for (i, kinds) in [["a", "b", "a"], ["b", "c", "b"], ["c", "a", "c"]]
        .iter()
        .enumerate()
    {
        let first = i as i64 * 3 + 1;
        let b = RecordBatch::try_new(
            arrow.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(first..first + 3)),
                Arc::new(StringArray::from(kinds.to_vec())),
                // 2026-01-01 is day 20454
                Arc::new(Date32Array::from_iter_values(
                    (0..3).map(|d| 20454 + i as i32 * 10 + d),
                )),
                Arc::new(StringArray::from(notes[i].to_vec())),
            ],
        )
        .unwrap();
        let table = catalog.load_table(&ident).await.unwrap();
        append(catalog, &table, b).await;
        ids[i] = catalog
            .load_table(&ident)
            .await
            .unwrap()
            .metadata()
            .current_snapshot()
            .unwrap()
            .snapshot_id();
    }
    ids
}

/// A table of optional string/double columns with the given rows.
async fn create_cols(
    catalog: &Arc<dyn Catalog>,
    ns: &NamespaceIdent,
    name: &str,
    cols: Vec<(&str, Col)>,
) {
    let mut fields = Vec::new();
    let mut afields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for (i, (n, c)) in cols.into_iter().enumerate() {
        let id = i as i32 + 1;
        match c {
            Col::Str(v) => {
                fields.push(
                    NestedField::optional(id, n, Type::Primitive(PrimitiveType::String)).into(),
                );
                afields.push(fid(Field::new(n, DataType::Utf8, true), id));
                arrays.push(Arc::new(StringArray::from(v)));
            }
            Col::F64(v) => {
                fields.push(
                    NestedField::optional(id, n, Type::Primitive(PrimitiveType::Double)).into(),
                );
                afields.push(fid(Field::new(n, DataType::Float64, true), id));
                arrays.push(Arc::new(Float64Array::from(v)));
            }
            Col::OptF64(v) => {
                fields.push(
                    NestedField::optional(id, n, Type::Primitive(PrimitiveType::Double)).into(),
                );
                afields.push(fid(Field::new(n, DataType::Float64, true), id));
                arrays.push(Arc::new(Float64Array::from(v)));
            }
            Col::I32(v) => {
                fields
                    .push(NestedField::optional(id, n, Type::Primitive(PrimitiveType::Int)).into());
                afields.push(fid(Field::new(n, DataType::Int32, true), id));
                arrays.push(Arc::new(Int32Array::from(v)));
            }
            Col::Date(v) => {
                fields.push(
                    NestedField::optional(id, n, Type::Primitive(PrimitiveType::Date)).into(),
                );
                afields.push(fid(Field::new(n, DataType::Date32, true), id));
                arrays.push(Arc::new(Date32Array::from(v)));
            }
        }
    }
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(afields)), arrays).unwrap();
    create_with_rows(catalog, ns, name, schema, Some(batch)).await;
}

async fn create_with_rows(
    catalog: &Arc<dyn Catalog>,
    ns: &NamespaceIdent,
    name: &str,
    schema: Schema,
    batch: Option<RecordBatch>,
) {
    let creation = TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .build();
    let table = catalog.create_table(ns, creation).await.unwrap();
    let Some(batch) = batch else { return };
    append(catalog, &table, batch).await;
}

/// Commit one data file with `batch` to `table`.
async fn append(catalog: &Arc<dyn Catalog>, table: &iceberg::table::Table, batch: RecordBatch) {
    let loc = DefaultLocationGenerator::new(table.metadata()).unwrap();
    let names = DefaultFileNameGenerator::new(
        format!("data-{}", table.metadata().snapshots().count()),
        None,
        DataFileFormat::Parquet,
    );
    let pw = ParquetWriterBuilder::new(
        WriterProperties::builder().build(),
        table.metadata().current_schema().clone(),
    );
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        pw,
        table.file_io().clone(),
        loc,
        names,
    );
    let mut w = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .unwrap();
    w.write(batch).await.unwrap();
    let files = w.close().await.unwrap();
    let tx = Transaction::new(table);
    let tx = tx.fast_append().add_data_files(files).apply(tx).unwrap();
    tx.commit(catalog.as_ref()).await.unwrap();
}

/// A signed RS256 token from the stub issuer.
pub fn token(issuer: &str, audience: &str, sub: &str, exp_offset: i64) -> String {
    token_with_scope(issuer, audience, sub, exp_offset, "berglens:metrics")
}

/// A signed RS256 token with a `scope` claim.
pub fn token_with_scope(
    issuer: &str,
    audience: &str,
    sub: &str,
    exp_offset: i64,
    scope: &str,
) -> String {
    let now = chrono_now();
    let claims = json!({"iss": issuer, "aud": audience, "sub": sub, "exp": now + exp_offset, "iat": now, "scope": scope});
    let mut h = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    h.kid = Some("k1".into());
    jsonwebtoken::encode(
        &h,
        &claims,
        &jsonwebtoken::EncodingKey::from_rsa_pem(PEM.as_bytes()).unwrap(),
    )
    .unwrap()
}

pub fn chrono_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

/// A path prefix the stub also answers under (`overrides["prefix"]`).
pub const PREFIX: &str = "team/lake one";

fn router(stub: Stub) -> Router {
    let api = Router::new()
        .route("/namespaces", get(namespaces))
        .route("/namespaces/{ns}/tables", get(tables))
        .route("/namespaces/{ns}/tables/{t}", get(load))
        .route("/namespaces/{ns}/tables/{t}/plan", post(plan))
        .route("/namespaces/{ns}/tables/{t}/tasks", post(tasks));
    Router::new()
        .route("/v1/config", get(config))
        .nest("/v1", api.clone())
        .nest("/v1/team/lake%20one", api)
        .route("/files/{*path}", get(file))
        .route("/idp/.well-known/openid-configuration", get(discovery))
        .route("/idp/jwks", get(jwks))
        .route("/idp/token", post(token_endpoint))
        .with_state(stub)
}

impl Stub {
    fn record(&self, method: &str, path: &str, h: &HeaderMap) {
        let g = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_string);
        self.0.lock().unwrap().recorded.push(Recorded {
            method: method.into(),
            path: path.into(),
            authorization: g("authorization"),
            request_id: g("x-request-id"),
            traceparent: g("traceparent"),
            body: Value::Null,
        });
    }

    /// Namespace levels joined by U+001F, however the configured separator wrote them.
    fn levels(&self, ns: &str) -> String {
        match self.0.lock().unwrap().overrides.get("namespace-separator") {
            Some(s) => ns.replace(&s.replace("%2E", "."), "\u{1f}"),
            None => ns.to_string(),
        }
    }

    fn policy(&self, h: &HeaderMap) -> Result<Policy, Response> {
        let tok = h
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        self.0
            .lock()
            .unwrap()
            .policies
            .get(tok)
            .cloned()
            .ok_or_else(|| (StatusCode::UNAUTHORIZED, Json(json!({"error": {"message": "bad token", "type": "NotAuthorized", "code": 401}}))).into_response())
    }

    async fn delay(&self) {
        let d = self.0.lock().unwrap().delay;
        if let Some(d) = d {
            tokio::time::sleep(d).await;
        }
    }
}

async fn config(State(s): State<Stub>, h: HeaderMap) -> Response {
    s.record("GET", "/v1/config", &h);
    s.delay().await;
    if let Err(r) = s.policy(&h) {
        return r;
    }
    let overrides = s.0.lock().unwrap().overrides.clone();
    Json(json!({"defaults": {}, "overrides": overrides})).into_response()
}

async fn namespaces(
    State(s): State<Stub>,
    h: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    s.record("GET", "/v1/namespaces", &h);
    if let Err(r) = s.policy(&h) {
        return r;
    }
    let parent: Option<Vec<String>> = q
        .get("parent")
        .map(|p| s.levels(p))
        .map(|p| p.split('\u{1f}').map(str::to_string).collect());
    let st = s.0.lock().unwrap();
    let list: Vec<&Vec<String>> = st
        .namespaces
        .iter()
        .filter(|n| match &parent {
            None => n.len() == 1,
            Some(p) => n.len() == p.len() + 1 && n.starts_with(p),
        })
        .collect();
    let mut body = json!({"namespaces": list});
    if st.loop_page_token {
        body["next-page-token"] = json!("again");
    }
    Json(body).into_response()
}

/// Pages of one entry when asked for pages; a refusal otherwise, as for a list too long to send whole.
async fn tables(
    State(s): State<Stub>,
    h: HeaderMap,
    Path(ns): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    s.record("GET", &format!("/v1/namespaces/{ns}/tables"), &h);
    let p = match s.policy(&h) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let ns = s.levels(&ns);
    if p.closed.contains(&ns.replace('\u{1f}', ".")) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let st = s.0.lock().unwrap();
    let ids: Vec<Value> = st
        .tables
        .keys()
        .filter_map(|k| {
            let (n, t) = k.rsplit_once('\u{1f}')?;
            (n == ns)
                .then(|| json!({"namespace": n.split('\u{1f}').collect::<Vec<_>>(), "name": t}))
        })
        .collect();
    let Some(token) = q.get("pageToken") else {
        return (StatusCode::BAD_REQUEST, "too many tables, use pageToken").into_response();
    };
    let at: usize = token.parse().unwrap_or(0);
    let mut body = json!({"identifiers": ids.get(at).into_iter().collect::<Vec<_>>()});
    if at + 1 < ids.len() {
        body["next-page-token"] = json!((at + 1).to_string());
    }
    Json(body).into_response()
}

fn creds(st: &StubState, p: &Policy) -> Value {
    json!([{"prefix": p.cred_prefix.clone().unwrap_or_else(|| st.warehouse.clone()), "config": {}}])
}

async fn load(
    State(s): State<Stub>,
    h: HeaderMap,
    Path((ns, t)): Path<(String, String)>,
) -> Response {
    s.record("GET", &format!("/v1/namespaces/{ns}/tables/{t}"), &h);
    s.delay().await;
    let p = match s.policy(&h) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let ns = s.levels(&ns);
    let mut st = s.0.lock().unwrap();
    let full = format!("{}.{t}", ns.replace('\u{1f}', "."));
    if p.unavailable.contains(&full) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let hidden = p
        .hidden
        .iter()
        .any(|h| *h == format!("{}.{t}", ns.replace('\u{1f}', ".")));
    let Some((md, loc)) = st.tables.get(&format!("{ns}\u{1f}{t}")).filter(|_| !hidden) else {
        return (StatusCode::NOT_FOUND, Json(json!({"error": {"message": "no such table", "type": "NoSuchTableException", "code": 404}}))).into_response();
    };
    let mut body = json!({"metadata-location": loc, "metadata": md, "config": {}, "storage-credentials": creds(&st, &p)});
    if p.server_planning {
        body["config"]["scan-planning-mode"] = json!("server");
    }
    if let Some(r) = &p.restrictions
        && p.only_table
            .as_deref()
            .is_none_or(|only| only == t || only == format!("{ns}.{t}"))
    {
        body["read-restrictions"] = r.clone();
    }
    let key = format!("{ns}\u{1f}{t}");
    let now = st.replace_after.get_mut(&key).and_then(|(left, uuid)| {
        *left = left.saturating_sub(1);
        (*left == 0).then(|| uuid.clone())
    });
    if let Some(uuid) = now {
        st.replace_after.remove(&key);
        st.tables.get_mut(&key).unwrap().0["table-uuid"] = json!(uuid);
    }
    Json(body).into_response()
}

async fn plan(
    State(s): State<Stub>,
    h: HeaderMap,
    Path((ns, t)): Path<(String, String)>,
    Json(req): Json<Value>,
) -> Response {
    s.record("POST", &format!("/v1/namespaces/{ns}/tables/{t}/plan"), &h);
    if let Some(r) = s.0.lock().unwrap().recorded.last_mut() {
        r.body = req.clone();
    }
    let p = match s.policy(&h) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let (md, base, warehouse) = {
        let st = s.0.lock().unwrap();
        let Some((md, _)) = st.tables.get(&format!("{ns}\u{1f}{t}")).cloned() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        (md, st.base.clone(), st.warehouse.clone())
    };
    let metadata: iceberg::spec::TableMetadata = serde_json::from_value(md).unwrap();
    let table = iceberg::table::Table::builder()
        .metadata(Arc::new(metadata))
        .identifier(TableIdent::from_strs(ns.split('\u{1f}').chain([t.as_str()])).unwrap())
        .file_io(
            iceberg::io::FileIOBuilder::new(Arc::new(
                iceberg_storage_opendal::OpenDalResolvingStorageFactory::new(),
            ))
            .build(),
        )
        .runtime(iceberg::Runtime::current())
        .readonly(true)
        .build()
        .unwrap();
    let select: Vec<String> = req["select"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    // A real server binds names to the snapshot's schema only when told to; ids are the same.
    let _ = select;
    let mut scan = table.scan().select_empty();
    if let Some(id) = req["snapshot-id"].as_i64() {
        scan = scan.snapshot_id(id);
    }
    let tasks: Vec<_> = scan
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let to_url = |path: &str| -> String {
        if p.presign {
            format!(
                "{base}/files/{}?X-Amz-Signature=SECRETSIG",
                path.trim_start_matches("file://").trim_start_matches('/')
            )
        } else {
            path.to_string()
        }
    };
    let mut delete_files = vec![];
    if let Some((dpath, dsize)) = &p.position_delete {
        let mut d = json!({"content": "position-deletes", "file-path": to_url(dpath), "file-format": "parquet", "spec-id": 0, "partition": [], "file-size-in-bytes": dsize, "record-count": 1});
        if let Some(r) = &p.delete_references {
            d["referenced-data-file"] = json!(r);
        }
        for (k, v) in p.delete_extra.iter().flat_map(|e| e.as_object().unwrap()) {
            d[k.as_str()] = v.clone();
        }
        delete_files.push(d);
    }
    let fst: Vec<Value> = tasks
        .iter()
        .map(|task| {
            json!({
                "data-file": {"content": "data", "file-path": to_url(task.data_file_path()), "file-format": "parquet", "spec-id": task.partition_spec().map(|s| s.spec_id()).unwrap_or(0), "partition": partition_json(task),
                    "file-size-in-bytes": task.file_size_in_bytes(), "record-count": task.record_count().unwrap_or(0)},
                "delete-file-references": if delete_files.is_empty() { vec![] } else { vec![0] },
            })
        })
        .collect();
    let _ = warehouse;
    let st = s.0.lock().unwrap();
    if p.plan_tasks {
        let plan_tasks: Vec<String> = fst.iter().map(Value::to_string).collect();
        return Json(json!({"status": "completed", "plan-tasks": plan_tasks, "storage-credentials": creds(&st, &p)})).into_response();
    }
    Json(json!({"status": "completed", "file-scan-tasks": fst, "delete-files": delete_files, "storage-credentials": creds(&st, &p)})).into_response()
}

/// A plan task is the JSON of its one file scan task.
async fn tasks(
    State(s): State<Stub>,
    h: HeaderMap,
    Path((ns, t)): Path<(String, String)>,
    Json(req): Json<Value>,
) -> Response {
    s.record("POST", &format!("/v1/namespaces/{ns}/tables/{t}/tasks"), &h);
    s.delay().await;
    let task: Value = serde_json::from_str(req["plan-task"].as_str().unwrap()).unwrap();
    Json(json!({"file-scan-tasks": [task]})).into_response()
}

fn partition_json(task: &iceberg::scan::FileScanTask) -> Vec<Value> {
    let (Some(spec), Some(values)) = (task.partition_spec(), task.partition()) else {
        return vec![];
    };
    let types = spec.partition_type(task.schema()).unwrap();
    values
        .fields()
        .iter()
        .zip(types.fields())
        .map(|(v, f)| match v {
            Some(v) => Literal::try_into_json(v.clone(), &f.field_type).unwrap(),
            None => Value::Null,
        })
        .collect()
}

async fn file(
    Path(path): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    h: HeaderMap,
) -> Response {
    if q.get("X-Amz-Signature").map(String::as_str) != Some("SECRETSIG") {
        return StatusCode::FORBIDDEN.into_response();
    }
    let bytes = match std::fs::read(format!("/{path}")) {
        Ok(b) => b,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let total = bytes.len();
    if let Some(r) = h
        .get("range")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
    {
        let (a, b) = r.split_once('-').unwrap();
        let a: usize = a.parse().unwrap();
        let b: usize = b.parse::<usize>().unwrap().min(total - 1);
        return Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header("content-range", format!("bytes {a}-{b}/{total}"))
            .body(Body::from(bytes[a..=b].to_vec()))
            .unwrap();
    }
    Response::new(Body::from(bytes))
}

async fn discovery(State(s): State<Stub>) -> Json<Value> {
    let (base, suffix) = {
        let st = s.0.lock().unwrap();
        (st.base.clone(), st.issuer_suffix.clone())
    };
    Json(
        json!({"issuer": format!("{base}{ISSUER_PATH}{suffix}"), "jwks_uri": format!("{base}{ISSUER_PATH}/jwks"), "token_endpoint": format!("{base}{ISSUER_PATH}/token")}),
    )
}

async fn jwks(State(s): State<Stub>, h: HeaderMap) -> Response {
    s.record("GET", "/idp/jwks", &h);
    if s.0.lock().unwrap().fail_jwks {
        return StatusCode::BAD_GATEWAY.into_response();
    }
    Json(
        json!({"keys": [{"kty": "RSA", "kid": "k1", "use": "sig", "alg": "RS256", "n": N.trim(), "e": "AQAB"}]}),
    ).into_response()
}

async fn token_endpoint(State(s): State<Stub>, h: HeaderMap, body: String) -> Response {
    s.record("POST", "/idp/token", &h);
    if let Some((status, code)) = s.0.lock().unwrap().refuse_token.clone() {
        let status = StatusCode::from_u16(status).unwrap();
        return (status, Json(json!({"error": code}))).into_response();
    }
    let form: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect();
    let issued = match form.get("grant_type").map(String::as_str) {
        Some("urn:ietf:params:oauth:grant-type:token-exchange") => {
            let sub = form.get("subject_token").cloned().unwrap_or_default();
            let claims: Value = sub
                .split('.')
                .nth(1)
                .and_then(base64_decode)
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or(json!({}));
            let issued = format!("exchanged-{}", claims["sub"].as_str().unwrap_or("?"));
            s.0.lock().unwrap().exchanges.push((sub, issued.clone()));
            issued
        }
        Some("client_credentials") => "service-token".to_string(),
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    Json(json!({"access_token": issued, "token_type": "Bearer", "expires_in": 300})).into_response()
}

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = Vec::new();
    let mut buf = 0u32;
    let mut bits = 0;
    for c in s.bytes() {
        let v = A.iter().position(|x| *x == c)? as u32;
        buf = (buf << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
            buf &= (1 << bits) - 1;
        }
    }
    Some(out)
}
