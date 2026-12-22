pub mod error;
pub mod ffi;
pub mod register;
pub mod r#std;
pub mod task;
pub mod task_context;
#[cfg(any(test, feature = "test-utils"))]
mod test_utils;
pub mod version;

pub use error::ExecutionSuccessDecodeError;
pub use error::TdlError;
pub use spider_core::job::submission::CompressedJobSubmission;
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
pub use spider_core::types::id::TaskId;
pub use spider_core::types::id::TaskInstanceId;
pub use spider_core::types::io::SharedInputId;
pub use spider_core::types::io::SharedInputPayload;
pub use spider_core::types::io::TaskGraphInput;
pub use spider_core::types::io::TaskGraphInputBuilder;
pub use spider_core::types::io::TaskGraphInputEntry;
pub use spider_core::types::io::TaskGraphInputError;
pub use spider_core::types::io::TaskOutput;
#[cfg(any(test, feature = "test-utils"))]
pub use spider_core::types::io::TaskOutputsError;
#[cfg(feature = "derive")]
pub use spider_tdl_derive::task;
pub use task::ExecutionResult;
pub use task::ExecutionSuccessOutcome;
pub use task::Task;
pub use task::TaskHandler;
pub use task::TaskHandlerImpl;
pub use task_context::TaskContext;
#[cfg(any(test, feature = "test-utils"))]
pub use test_utils::ChildJobSubmissionHandle;
#[cfg(any(test, feature = "test-utils"))]
pub use test_utils::TaskContextBuilder;
pub use version::Version;
