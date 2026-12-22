//! A read from a store that accepts connections and never answers ends within the read
//! timeouts (DA-API-22), on every backend. Hermetic: the "store" is a local listener.

use std::net::TcpListener;
use std::time::{Duration, Instant};

use data_avalanche_core::{Sink, SinkError};
use data_avalanche_sink_delta::{DeltaLocation, TableDefaults};
use data_avalanche_storage::{Backend, Timeouts};

use crate::common::{items, sink};

const FAST: Timeouts = Timeouts {
    request: Duration::from_millis(300),
    connect: Duration::from_millis(300),
    max_retries: 1,
    retry_timeout: Duration::from_millis(500),
};

/// A listener that accepts every connection, keeps it open and never answers.
fn silent_endpoint() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming().flatten() {
            held.push(stream);
        }
    });
    format!("http://{addr}")
}

fn locations(url: &str) -> Vec<DeltaLocation> {
    let bucket = |backend: Backend, options: Vec<(&str, &str)>| DeltaLocation::Bucket {
        backend,
        bucket: "lake".into(),
        prefix: "p".into(),
        options: options
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    };
    vec![
        bucket(
            Backend::S3,
            vec![
                ("endpoint", url),
                ("allow_http", "true"),
                ("region", "us-east-1"),
                ("access_key_id", "k"),
                ("secret_access_key", "s"),
            ],
        ),
        bucket(
            Backend::Azure {
                account: Some("devstoreaccount1".into()),
            },
            vec![
                ("use_emulator", "false"),
                ("endpoint", url),
                ("account_key", "a2V5"),
                ("allow_http", "true"),
            ],
        ),
        bucket(
            Backend::Gcs,
            vec![
                ("google_base_url", url),
                ("google_skip_signature", "true"),
                ("allow_http", "true"),
            ],
        ),
    ]
}

#[tokio::test]
async fn a_read_from_a_hung_store_ends_within_the_timeouts() {
    let url = silent_endpoint();
    for location in locations(&url) {
        let what = format!("{location:?}");
        let s = sink(location.with_timeouts(&FAST), TableDefaults::default());
        let start = Instant::now();
        let e = s.facts(&items()).await.unwrap_err();
        let took = start.elapsed();
        assert!(matches!(e, SinkError::Transient { .. }), "{what}: {e:?}");
        let host = url.trim_start_matches("http://");
        assert!(
            e.to_string().contains(host),
            "{what}: not the silent endpoint: {e}"
        );
        assert!(took < Duration::from_secs(5), "{what}: took {took:?}");
    }
}

/// The control: without the timeouts, the same read is still waiting after 3 s.
#[tokio::test]
async fn without_the_timeouts_a_read_from_a_hung_store_waits() {
    let url = silent_endpoint();
    for location in locations(&url) {
        let what = format!("{location:?}");
        let s = sink(location, TableDefaults::default());
        let r = tokio::time::timeout(Duration::from_secs(3), s.facts(&items())).await;
        assert!(r.is_err(), "{what}: ended {r:?}");
    }
}
