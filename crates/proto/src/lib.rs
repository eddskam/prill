//! Generated contracts shared by every Crucible service: the gRPC services
//! and the Kafka event messages.

pub mod catalog {
    pub mod v1 {
        #![allow(clippy::all)] // generated code
        tonic::include_proto!("crucible.catalog.v1");
    }
}

pub mod events {
    pub mod v1 {
        #![allow(clippy::all)] // generated code
        tonic::include_proto!("crucible.events.v1");
    }
}

pub mod orchestrator {
    pub mod v1 {
        #![allow(clippy::all)] // generated code
        tonic::include_proto!("crucible.orchestrator.v1");
    }
}

pub mod results {
    pub mod v1 {
        #![allow(clippy::all)] // generated code
        tonic::include_proto!("crucible.results.v1");
    }
}
