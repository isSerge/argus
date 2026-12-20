//! Test-only log capture for asserting on emitted `tracing` events.

use std::{
    fmt,
    sync::{Arc, Mutex},
};
use tracing::{
    Event, Id, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Record},
    subscriber::with_default,
};

/// `(level, message)` pairs of every event dispatched while installed;
/// hand-rolled to avoid a `tracing-subscriber` dev-dependency.
#[derive(Clone, Default)]
pub(crate) struct Recording(pub(crate) Arc<Mutex<Vec<(Level, String)>>>);

pub(crate) struct RecordingSubscriber(pub(crate) Recording);

impl Subscriber for RecordingSubscriber {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn event(&self, event: &Event<'_>) {
        let mut visitor = MessageVisitor(String::new());
        event.record(&mut visitor);
        let Recording(events) = &self.0;
        events.lock().unwrap().push((*event.metadata().level(), visitor.0));
    }

    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

pub(crate) struct MessageVisitor(pub(crate) String);

impl Visit for MessageVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

pub(crate) fn capture(flip: impl FnOnce()) -> Vec<(Level, String)> {
    let recording = Recording::default();
    with_default(RecordingSubscriber(recording.clone()), flip);
    recording.0.lock().unwrap().clone()
}
