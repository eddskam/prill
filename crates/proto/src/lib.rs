//! Generated contracts shared by every Prill service: the gRPC services
//! and the Kafka event messages.

pub mod catalog {
    pub mod v1 {
        #![allow(clippy::all)] // generated code
        tonic::include_proto!("prill.catalog.v1");
    }
}

pub mod events {
    pub mod v1 {
        #![allow(clippy::all)] // generated code
        tonic::include_proto!("prill.events.v1");
    }
}

pub mod orchestrator {
    pub mod v1 {
        #![allow(clippy::all)] // generated code
        tonic::include_proto!("prill.orchestrator.v1");
    }
}

pub mod results {
    pub mod v1 {
        #![allow(clippy::all)] // generated code
        tonic::include_proto!("prill.results.v1");
    }
}
