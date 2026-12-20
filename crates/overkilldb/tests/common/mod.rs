//! Helpers shared by the integration tests.
//!
//! - [`script`]: random command sequences with the replies a single-threaded
//!   model gives to them. Portable.
//! - [`process`]: starting the server binary and talking to it over TCP.
//!   Linux only, like the server.

// Each test binary uses its own part of this module.
#![allow(dead_code)]

#[cfg(target_os = "linux")]
pub mod process;
pub mod script;
