//! dagron-step-csv: clean a CSV with a declarative recipe.
//!
//! The recipe language is in [`spec`] (the `dagron-recipe` crate, which the
//! engine and dagron-api also check recipes with); compiling it against a header and running
//! it over the rows is [`engine`]; what a stopped task does is [`stop`]. The
//! author's subcommands (`init`, `preview`, `test`) are [`commands`]. The binary (`src/main.rs`) is the task-image
//! contract: everything it needs comes from the environment.
pub mod commands;
pub mod engine;
pub mod infer;
pub mod stats;
pub mod stop;
pub mod workflow;
/// The recipe language: `dagron-recipe`, under the name this crate has always
/// used for it.
pub use dagron_recipe as spec;
/// The data files the step reads and writes, as rows: `dagron-files`, under
/// the names this crate has always used for them.
pub use dagron_files::{formats, io};
