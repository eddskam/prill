//! Prill BFF: the REST API the React app talks to. It authenticates
//! users, then calls internal services over gRPC on their behalf.

pub mod app;
pub mod auth;
pub mod config;
pub mod dto;
pub mod error;
pub mod extract;
pub mod hub;
pub mod ratelimit;
pub mod routes;
pub mod state;
