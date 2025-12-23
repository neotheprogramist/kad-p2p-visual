fn main() {
    shared::logging::init();
    tracing::trace!("Hello Trace!");
    tracing::debug!("Hello Debug!");
    tracing::info!("Hello Info!");
    tracing::warn!("Hello Warn!");
    tracing::error!("Hello Error!");
}
