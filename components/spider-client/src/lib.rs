//! User-facing client library for the Spider services.
//!
//! This library provides the Rust API for interacting with the Spider services to:
//!
//! * Managing Spider resource groups.
//! * Orchestrating Spider jobs.
//!
//! See [`SpiderClient`] for the main client API.

pub mod client;
pub mod error;
pub(crate) mod grpc;

pub use client::SpiderClient;
pub use client::SpiderClientBuilder;
pub use spider_core::job::JobState;
pub use spider_core::task::BytesTypeDescriptor;
pub use spider_core::task::DataTypeDescriptor;
pub use spider_core::task::DataflowDependency;
pub use spider_core::task::DataflowDependencyIndex;
pub use spider_core::task::Error as TaskGraphError;
pub use spider_core::task::ExecutionPolicy;
pub use spider_core::task::FloatTypeDescriptor;
pub use spider_core::task::IntTypeDescriptor;
pub use spider_core::task::MapKeyTypeDescriptor;
pub use spider_core::task::PrimitiveTypeDescriptor;
pub use spider_core::task::Task as TaskGraphTask;
pub use spider_core::task::TaskDescriptor;
pub use spider_core::task::TaskGraph;
pub use spider_core::task::TaskIndex;
pub use spider_core::task::TaskInputOutputIndex;
pub use spider_core::task::TdlContext;
pub use spider_core::task::TerminationTaskDescriptor;
pub use spider_core::task::TimeoutPolicy;
pub use spider_core::task::ValueTypeDescriptor;
pub use spider_core::types::id::JobId;
pub use spider_core::types::id::ResourceGroupId;
pub use spider_core::types::io::SharedInputId;
pub use spider_core::types::io::SharedInputPayload;
pub use spider_core::types::io::TaskGraphInput;
pub use spider_core::types::io::TaskGraphInputBuilder;
pub use spider_core::types::io::TaskGraphInputEntry;
pub use spider_core::types::io::TaskGraphInputError;
pub use spider_core::types::io::TaskOutput;
pub use spider_core::types::resource_group::ExternalResourceGroupCredentials;
pub use spider_core::types::resource_group::ExternalResourceGroupCredentialsError;
pub use spider_utils::grpc::retry::RetryConfig;
