#[cfg(test)]
mod tests {
    use feldera_types::config::TransportConfig;
    use feldera_types::transport::s2::{S2InputConfig, S2OutputConfig, S2StartFrom};
    use serde_json::{self, json};

    /// The output reports the endpoint reference when the SDK rejects the endpoint scheme.
    #[test]
    fn new_redacts_basin_on_invalid_endpoint() {
        use crate::transport::s2::S2OutputEndpoint;
        use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
        use feldera_types::secret_redaction::SecretRedactor;
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        let value = "private-output-basin";
        let reference = "${secret:kubernetes:s2-output/basin}";
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, value);
        let config = S2OutputConfig {
            basin: value.to_string(),
            stream: "stream".to_string(),
            auth_token: "token".into(),
            endpoint: Some("bad scheme://localhost".to_string()),
        };
        let error = S2OutputEndpoint::new(config, redactor, CancellationToken::new())
            .err()
            .expect("invalid endpoint");
        let diagnostic = error.downcast_ref::<ConnectorDiagnostic>().unwrap();
        assert_eq!(
            diagnostic.message(),
            format!(
                "S2 output initialization failed for stream 'stream' in basin '{reference}': invalid endpoint scheme: only http and https are supported"
            )
        );
    }

    #[test]
    fn config_wire_format_and_checkpoint_metadata() {
        use crate::transport::s2::S2Metadata as Metadata;

        let minimal: S2InputConfig =
            serde_json::from_str(r#"{"basin":"b","stream":"s","auth_token":"t"}"#).unwrap();
        assert_eq!(minimal.start_from, S2StartFrom::Beginning);
        assert_eq!(minimal.endpoint, None);
        assert!(
            !serde_json::to_string(&minimal)
                .unwrap()
                .contains("endpoint")
        );

        for (variant, expected) in [
            (r#"{"SeqNum":10}"#, S2StartFrom::SeqNum(10)),
            (r#"{"Timestamp":1000}"#, S2StartFrom::Timestamp(1000)),
            (r#"{"TailOffset":5}"#, S2StartFrom::TailOffset(5)),
            (r#""Beginning""#, S2StartFrom::Beginning),
            (r#""Tail""#, S2StartFrom::Tail),
        ] {
            let parsed: S2InputConfig = serde_json::from_str(&format!(
                r#"{{"basin":"b","stream":"s","auth_token":"t","start_from":{variant}}}"#
            ))
            .unwrap();
            assert_eq!(parsed.start_from, expected);
        }

        for (transport, name) in [
            (TransportConfig::S2Input(minimal), "s2_input"),
            (
                TransportConfig::S2Output(S2OutputConfig {
                    basin: "b".to_string(),
                    stream: "s".to_string(),
                    auth_token: "t".into(),
                    endpoint: Some("http://localhost:8080".to_string()),
                }),
                "s2_output",
            ),
        ] {
            assert_eq!(transport.name(), name);
            let roundtripped: TransportConfig =
                serde_json::from_value(serde_json::to_value(&transport).unwrap()).unwrap();
            assert_eq!(roundtripped, transport);
        }

        // Fresh and legacy checkpoints (missing `position_resolved`) deserialize as unresolved.
        let fresh = Metadata::from_resume_info(None).unwrap();
        assert_eq!(
            (fresh.seq_num_range, fresh.position_resolved),
            (0..0, false)
        );
        let legacy = Metadata::from_resume_info(Some(json!({
            "seq_num_range": { "start": 0, "end": 0 }
        })))
        .unwrap();
        assert_eq!(
            (legacy.seq_num_range, legacy.position_resolved),
            (0..0, false)
        );
        let modern = Metadata::from_resume_info(Some(
            serde_json::to_value(Metadata {
                seq_num_range: 6..10,
                position_resolved: true,
            })
            .unwrap(),
        ))
        .unwrap();
        assert_eq!(
            (modern.seq_num_range, modern.position_resolved),
            (6..10, true)
        );
    }

    #[test]
    fn output_parse_records_splits_lines_and_validates_eagerly() {
        use crate::transport::s2::output::parse_output_records;
        use s2_sdk::types::BatchLimits;

        let records = parse_output_records(b"\n{\"a\":1}\n\n{\"a\":2}").unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].body().as_ref(), b"{\"a\":1}");
        assert_eq!(records[1].body().as_ref(), b"{\"a\":2}");
        assert!(parse_output_records(b"\n\n").unwrap().is_empty());

        let mut buf = b"{\"ok\":true}\n".to_vec();
        buf.extend(std::iter::repeat_n(b'x', BatchLimits::MAX.bytes));
        assert!(
            parse_output_records(&buf)
                .unwrap_err()
                .to_string()
                .contains("failed to validate AppendRecord")
        );
    }

    #[test]
    fn output_endpoint_lifecycle_memory_and_inflight_shutdown() {
        use crate::transport::s2::S2OutputEndpoint;
        use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
        use feldera_adapterlib::test::MockOutputCallbacks;
        use feldera_adapterlib::transport::OutputEndpoint;
        use std::net::TcpListener;
        use std::sync::{Arc, mpsc};
        use std::thread;
        use std::time::{Duration, Instant};
        use tokio_util::sync::CancellationToken;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let server = thread::spawn(move || {
            if let Ok((_stream, _)) = listener.accept() {
                let _ = accepted_tx.send(());
                let _ = done_rx.recv_timeout(Duration::from_secs(5));
            }
        });

        let shutdown = CancellationToken::new();
        let mut endpoint = S2OutputEndpoint::new(
            S2OutputConfig {
                basin: "test-basin".to_string(),
                stream: "test-stream".to_string(),
                auth_token: "tok_test123".into(),
                endpoint: Some(format!("http://{addr}")),
            },
            Arc::default(),
            shutdown.clone(),
        )
        .unwrap();
        endpoint.connect(Arc::new(MockOutputCallbacks)).unwrap();

        assert!(!endpoint.is_fault_tolerant());
        assert_eq!(endpoint.memory(), 0);
        endpoint.push_buffer(b"\n\n").unwrap();
        endpoint.batch_end().unwrap();

        let key_err = endpoint.push_key(Some(b"k"), Some(b"v"), &[]).unwrap_err();
        assert!(key_err.to_string().contains("push_key is not supported"));

        endpoint.push_buffer(b"{\"id\":1}\n").unwrap();
        assert!(endpoint.memory() > 0);

        let shutdown_trigger = shutdown.clone();
        let canceller = thread::spawn(move || {
            let _ = accepted_rx.recv_timeout(Duration::from_secs(2));
            shutdown_trigger.cancel();
        });

        let started = Instant::now();
        let err = endpoint.batch_end().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(
            err.downcast_ref::<ConnectorDiagnostic>()
                .unwrap()
                .message()
                .contains("shutdown")
        );
        assert_eq!(endpoint.memory(), 0);

        let post = endpoint.push_buffer(b"{\"id\":2}\n").unwrap_err();
        assert!(
            post.downcast_ref::<ConnectorDiagnostic>()
                .unwrap()
                .message()
                .contains("shutdown")
        );

        let _ = done_tx.send(());
        canceller.join().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn open_s2_stream_cloud_default_and_validation() {
        use crate::transport::s2::open_s2_stream;
        use feldera_types::secret::Secret;

        let (client, stream) = open_s2_stream(
            "test-basin",
            "test-stream",
            &Secret::from("tok_test123"),
            None,
        )
        .unwrap();
        assert_eq!(stream.basin_name().as_ref(), "test-basin");
        assert_eq!(stream.name().as_ref(), "test-stream");
        client.close();

        assert!(open_s2_stream("INVALID_BASIN!", "s", &Secret::from("tok"), None).is_err());
    }
}
