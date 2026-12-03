//! Job trees: the tree control block, the planner, and the check and rebuild of trees at startup.
//!
//! A job tree is a root job and its descendants. Every job of a tree submits its job-level events
//! through the tree's control block to the tree's committer, the single owner of the tree's event
//! receivers and structure. The committer plans rounds of events against the tree's structure.
//! Cancels and terminal failures travel on the fast-forward channel, which the committer reads
//! first; every other event travels on the regular channel.

mod control_block;
mod event;
mod planner;
#[cfg(test)]
mod property;
mod recovery;
mod structure;
#[cfg(test)]
mod test_utils;

pub use control_block::EventReceivers;
pub use control_block::Pending;
pub use control_block::TreeControlBlock;
pub use event::ChildJobUsage;
pub use event::Lane;
pub use event::StateRequirement;
pub use event::TreeEvent;
pub use event::TreeEventKind;
pub use event::TreeEventOutcome;
pub use event::TreeEventReply;
pub use planner::Plan;
pub use planner::Publication;
pub use planner::RoundOutcome;
pub(crate) use recovery::LoadedTree;
pub(crate) use recovery::RecoveredRow;
pub(crate) use recovery::TreeFailure;
pub use structure::TreeNode;
pub use structure::TreeStructure;
pub(crate) use structure::Violation;
