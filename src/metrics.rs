use axum::{http::StatusCode, routing::get, Extension, Router};
use opentelemetry::global;
use opentelemetry::metrics::{Histogram, MetricsError, Unit, UpDownCounter};
use opentelemetry::sdk::export::metrics::{aggregation, AggregatorSelector};
use opentelemetry::sdk::metrics::aggregators::{histogram, sum, Aggregator};
use opentelemetry::sdk::metrics::sdk_api::Descriptor;
use opentelemetry::sdk::metrics::{controllers, processors};
use opentelemetry_prometheus::PrometheusExporter;
use prometheus::{Encoder, TextEncoder};
use std::sync::Arc;

pub struct Metrics {
    exporter: PrometheusExporter,

    pub ticket_fetch_duration_secs: Histogram<f64>,
    pub websocket_establish_secs: Histogram<f64>,

    pub websockets_count: UpDownCounter<i64>,

    pub webrtc_publisher_created_count: UpDownCounter<i64>,
    pub webrtc_publisher_completed_count: UpDownCounter<i64>,
    pub webrtc_publisher_webrtcup_count: UpDownCounter<i64>,
    pub webrtc_publisher_packet_loss_fraction: Histogram<f64>,

    pub webrtc_subscriber_created_count: UpDownCounter<i64>,
    pub webrtc_subscriber_completed_count: UpDownCounter<i64>,
    pub webrtc_subscriber_webrtcup_count: UpDownCounter<i64>,
    pub webrtc_subscriber_packet_loss_fraction: Histogram<f64>,
}

struct Selector;

impl AggregatorSelector for Selector {
    fn aggregator_for(&self, descriptor: &Descriptor) -> Option<Arc<dyn Aggregator + Send + Sync>> {
        if descriptor.name().ends_with("fraction") {
            Some(Arc::new(histogram(&[0.001, 0.01, 0.1, 0.5, 0.9])))
        } else if descriptor.name().ends_with("count") {
            Some(Arc::new(sum()))
        } else if descriptor.name().ends_with("secs") {
            Some(Arc::new(histogram(&[0.01, 0.1, 0.5, 1.0, 10.0])))
        } else {
            panic!("unknown metric '{}'", descriptor.name());
        }
    }
}

impl Metrics {
    pub fn init() -> Self {
        let controller = controllers::basic(processors::factory(
            Selector,
            aggregation::cumulative_temporality_selector(),
        ))
        .build();

        let exporter = opentelemetry_prometheus::exporter(controller).init();

        let meter = global::meter("real-time-tester");

        Self {
            exporter,
            ticket_fetch_duration_secs: meter
                .f64_histogram("ticket_fetch_duration_secs")
                .with_description("Time taken to fetch a ticket in seconds")
                .with_unit(Unit::new("seconds"))
                .init(),
            websocket_establish_secs: meter
                .f64_histogram("websocket_establish_secs")
                .with_description("Time taken to establish the websocket connection in seconds")
                .with_unit(Unit::new("seconds"))
                .init(),
            websockets_count: meter
                .i64_up_down_counter("websockets_count")
                .with_description("Number of websocket connections")
                .init(),

            webrtc_publisher_created_count: meter
                .i64_up_down_counter("webrtc_publisher_created_count")
                .with_description("Number of created webrtc publisher PeerConnections")
                .init(),
            webrtc_publisher_completed_count: meter
                .i64_up_down_counter("webrtc_publisher_completed_count")
                .with_description("Number of webrtc PeerConnections that have finished candidate collection")
                .init(),
            webrtc_publisher_webrtcup_count: meter
                .i64_up_down_counter("webrtc_publisher_webrtcup_count")
                .with_description("Number of webrtc PeerConnections that have successfully established a connection and the backend told us about it")
                .init(),
            webrtc_publisher_packet_loss_fraction: meter
                .f64_histogram("webrtc_publisher_packet_loss_fraction")
                .with_description("Histogram of recorded packet loss for all publish PeerConnections as a value from 0.0 to 1.0")
                .with_unit(Unit::new("percent"))
                .init(),

            webrtc_subscriber_created_count: meter
                .i64_up_down_counter("webrtc_subscriber_created_count")
                .with_description("Number of created webrtc subscriber PeerConnections")
                .init(),
            webrtc_subscriber_completed_count: meter
                .i64_up_down_counter("webrtc_subscriber_completed_count")
                .with_description("Number of webrtc PeerConnections that have finished candidate collection")
                .init(),
            webrtc_subscriber_webrtcup_count: meter
                .i64_up_down_counter("webrtc_publish_webrtcup_count")
                .with_description("Number of webrtc PeerConnections that have successfully established a connection and the backend told us about it")
                .init(),
            webrtc_subscriber_packet_loss_fraction: meter
                .f64_histogram("webrtc_subscriber_packet_loss_fraction")
                .with_description("Histogram of recorded packet loss for all publish PeerConnections as a value from 0.0 to 1.0")
                .with_unit(Unit::new("percent"))
                .init(),
        }
    }
}

pub fn start_http_server() -> Arc<Metrics> {
    let metrics = Arc::new(Metrics::init());

    // build our application with a single route
    let app = Router::new()
        .route("/metrics", get(endpoint))
        .layer(Extension(metrics.clone()));

    // run it with hyper on localhost:3000
    tokio::spawn(async move {
        if let Err(e) = axum::Server::bind(&"0.0.0.0:8080".parse().unwrap())
            .serve(app.into_make_service())
            .await
        {
            eprintln!("Axum crashed: {e:?}")
        }
    });

    metrics
}

async fn endpoint(Extension(metrics): Extension<Arc<Metrics>>) -> Result<String, StatusCode> {
    let encoder = TextEncoder::new();

    let metric_families = metrics.exporter.registry().gather();
    let mut buf = Vec::new();

    if let Err(err) = encoder.encode(&metric_families[..], &mut buf) {
        global::handle_error(MetricsError::Other(err.to_string()));
        Err(StatusCode::INTERNAL_SERVER_ERROR)
    } else {
        Ok(String::from_utf8(buf).unwrap_or_default())
    }
}
