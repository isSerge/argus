//! Event publishers for different messaging systems (e.g., NATS).

mod error;
#[cfg(feature = "nats")]
mod nats;
mod traits;

pub use error::PublisherError;
#[cfg(feature = "nats")]
pub use nats::NatsEventPublisher;
pub use traits::EventPublisher;
