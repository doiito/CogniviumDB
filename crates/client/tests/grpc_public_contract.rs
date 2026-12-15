use std::time::Duration;

use cognivium_client::{GrpcClientOptions, GrpcQueryExecution, GrpcStreamOptions};

#[test]
fn grpc_public_options_have_bounded_production_defaults() {
    let client = GrpcClientOptions::default();
    assert_eq!(client.max_concurrent_streams(), 32);
    assert_eq!(client.close_timeout(), Duration::from_secs(3));

    let stream = GrpcStreamOptions::default()
        .purpose("research")
        .workspace("space-a")
        .page_rows(128)
        .execution(GrpcQueryExecution::Streaming)
        .max_pages(12)
        .max_rows(4096)
        .max_stream_bytes(8 * 1024 * 1024)
        .total_timeout(Duration::from_secs(2));
    assert_eq!(stream.purpose_value(), Some("research"));
    assert_eq!(stream.workspace_value(), Some("space-a"));
    assert_eq!(stream.page_rows_value(), 128);
    assert_eq!(stream.execution_value(), GrpcQueryExecution::Streaming);
    assert_eq!(stream.max_pages_value(), 12);
    assert_eq!(stream.max_rows_value(), 4096);
    assert_eq!(stream.max_stream_bytes_value(), Some(8 * 1024 * 1024));
    assert_eq!(stream.total_timeout_value(), Some(Duration::from_secs(2)));
}
