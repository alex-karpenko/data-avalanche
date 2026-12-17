//! Throwaway probe P12 (DA-SINK-22): can a marker live in Delta table state, beyond log cleanup?

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use deltalake::kernel::transaction::{CommitBuilder, CommitProperties};
use deltalake::kernel::{Action, DataType, DomainMetadata, PrimitiveType, StructField, Transaction};
use deltalake::protocol::{DeltaOperation, OutputMode, SaveMode};
use deltalake::writer::{DeltaWriter, RecordBatchWriter};
use deltalake::{DeltaTable, DeltaTableBuilder};
use url::Url;

const DOMAIN: &str = "data-avalanche.p";
const APP: &str = "data-avalanche/p/owner";

fn url(dir: &tempfile::TempDir) -> Url {
    Url::from_directory_path(dir.path()).unwrap()
}

async fn create(dir: &tempfile::TempDir, config: Vec<(String, Option<String>)>) -> DeltaTable {
    DeltaTableBuilder::from_url(url(dir))
        .unwrap()
        .build()
        .unwrap()
        .create()
        .with_columns(vec![StructField::new(
            "id",
            DataType::Primitive(PrimitiveType::Long),
            true,
        )])
        .with_configuration(config)
        .with_raise_if_key_not_exists(false)
        .with_save_mode(SaveMode::Ignore)
        .await
        .unwrap()
}

fn batch(ids: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", ArrowType::Int64, true)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
}

async fn reload(dir: &tempfile::TempDir) -> DeltaTable {
    let mut t = DeltaTableBuilder::from_url(url(dir)).unwrap().build().unwrap();
    t.load().await.unwrap();
    t
}

async fn domain(t: &DeltaTable) -> Option<String> {
    t.snapshot()
        .unwrap()
        .snapshot()
        .domain_metadata(t.log_store().as_ref(), DOMAIN)
        .await
        .unwrap()
}

async fn txn(t: &DeltaTable) -> Option<i64> {
    t.snapshot()
        .unwrap()
        .transaction_version(t.log_store().as_ref(), APP)
        .await
        .unwrap()
}

/// Files, a domain metadata action and the fence's txn, in one commit.
async fn append_with_marker(t: &DeltaTable, ids: &[i64], marker: &str) -> Result<u64, String> {
    let mut w = RecordBatchWriter::for_table(t).map_err(|e| e.to_string())?;
    w.write(batch(ids)).await.map_err(|e| e.to_string())?;
    let adds = w.flush().await.map_err(|e| e.to_string())?;
    let mut actions: Vec<Action> = adds.into_iter().map(Action::Add).collect();
    actions.push(Action::DomainMetadata(DomainMetadata {
        domain: DOMAIN.into(),
        configuration: marker.into(),
        removed: false,
    }));
    let props = CommitProperties::default()
        .with_application_transaction(Transaction::new(APP, 1))
        .with_create_checkpoint(false);
    CommitBuilder::from(props)
        .with_actions(actions)
        .build(
            Some(t.snapshot().map_err(|e| e.to_string())?),
            t.log_store(),
            DeltaOperation::StreamingUpdate {
                output_mode: OutputMode::Append,
                query_id: APP.into(),
                epoch_id: 1,
            },
        )
        .await
        .map(|c| c.version() as u64)
        .map_err(|e| e.to_string())
}

/// A checkpoint at the latest version, then every commit file before it removed.
async fn checkpoint_and_clean(dir: &tempfile::TempDir) {
    let t = reload(dir).await;
    let latest = t.version().unwrap();
    deltalake::checkpoints::create_checkpoint(&t, None).await.unwrap();
    for v in 0..latest {
        let _ = std::fs::remove_file(dir.path().join(format!("_delta_log/{v:020}.json")));
    }
}

fn protocol(t: &DeltaTable) -> String {
    let p = t.snapshot().unwrap().protocol();
    format!(
        "reader {} writer {} writer features {:?}",
        p.min_reader_version(),
        p.min_writer_version(),
        p.writer_features()
    )
}

#[tokio::test]
async fn p12a_the_domain_metadata_feature_and_writes() {
    let dir = tempfile::tempdir().unwrap();
    let t = create(
        &dir,
        vec![("delta.feature.domainMetadata".into(), Some("supported".into()))],
    )
    .await;
    eprintln!("P12a protocol: {}", protocol(&t));
    let w = t.clone().write(vec![batch(&[1])]).with_save_mode(SaveMode::Append).await;
    eprintln!("P12a write: {:?}", w.as_ref().map(|t| t.version()).map_err(|e| e.to_string()));
    let t = reload(&dir).await;
    eprintln!("P12a marker commit: {:?}", append_with_marker(&t, &[2], "{\"m\":1}").await);
    let t = reload(&dir).await;
    eprintln!("P12a domain read: {:?}", domain(&t).await);
    let o = t.clone().optimize().await.map(|(t, _)| t.version()).map_err(|e| e.to_string());
    eprintln!("P12a optimize: {o:?}");
}

#[tokio::test]
async fn p12b_domain_metadata_without_the_feature() {
    let dir = tempfile::tempdir().unwrap();
    let t = create(&dir, vec![]).await;
    eprintln!("P12b protocol: {}", protocol(&t));
    eprintln!("P12b marker commit: {:?}", append_with_marker(&t, &[1], "{\"m\":1}").await);
    let t = reload(&dir).await;
    eprintln!("P12b domain read: {:?}", domain(&t).await);
    eprintln!("P12b protocol after: {}", protocol(&t));
}

#[tokio::test]
async fn p12c_the_txn_survives_a_checkpoint_and_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let t = create(&dir, vec![]).await;
    let t = t
        .write(vec![batch(&[1])])
        .with_save_mode(SaveMode::Append)
        .with_commit_properties(
            CommitProperties::default().with_application_transaction(Transaction::new(APP, 7)),
        )
        .await
        .unwrap();
    let (t, _) = t.optimize().await.unwrap();
    eprintln!("P12c before: version {:?}, txn {:?}", t.version(), txn(&t).await);
    checkpoint_and_clean(&dir).await;
    let t = reload(&dir).await;
    let files: Vec<_> = std::fs::read_dir(dir.path().join("_delta_log"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    eprintln!("P12c after: log {files:?}, txn {:?}", txn(&t).await);
}

#[tokio::test]
async fn p12d_a_table_with_the_feature_as_another_writer_makes_it() {
    let dir = tempfile::tempdir().unwrap();
    create(&dir, vec![]).await;
    std::fs::write(
        dir.path().join("_delta_log/00000000000000000001.json"),
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,\"writerFeatures\":[\"domainMetadata\"]}}\n\
         {\"commitInfo\":{\"operation\":\"UPGRADE PROTOCOL\"}}\n",
    )
    .unwrap();
    let t = reload(&dir).await;
    eprintln!("P12d protocol: {}", protocol(&t));
    let w = t.clone().write(vec![batch(&[1])]).with_save_mode(SaveMode::Append).await;
    eprintln!("P12d write: {:?}", w.map(|t| t.version()).map_err(|e| e.to_string()));
    let t = reload(&dir).await;
    eprintln!("P12d marker commit: {:?}", append_with_marker(&t, &[2], "{\"m\":1}").await);
    let t = reload(&dir).await;
    eprintln!("P12d domain read: {:?}", domain(&t).await);
}

#[tokio::test]
async fn p12e_the_domain_survives_optimize_a_checkpoint_and_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let t = create(&dir, vec![]).await;
    append_with_marker(&t, &[1], "{\"m\":1}").await.unwrap();
    let t = reload(&dir).await;
    append_with_marker(&t, &[2], "{\"m\":2}").await.unwrap();
    let t = reload(&dir).await;
    let (t, _) = t.optimize().await.unwrap();
    eprintln!("P12e after optimize: version {:?}, domain {:?}", t.version(), domain(&t).await);
    checkpoint_and_clean(&dir).await;
    let t = reload(&dir).await;
    let files: Vec<_> = std::fs::read_dir(dir.path().join("_delta_log"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    eprintln!("P12e after cleanup: log {files:?}, domain {:?}, txn {:?}", domain(&t).await, txn(&t).await);
    // A later plain append (no domain action) keeps it.
    let t = t.write(vec![batch(&[3])]).with_save_mode(SaveMode::Append).await.unwrap();
    eprintln!("P12e after a plain append: {:?}", domain(&t).await);
    eprintln!("P12e table at {}", dir.path().display());
    std::mem::forget(dir);
}
