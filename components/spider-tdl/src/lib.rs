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
