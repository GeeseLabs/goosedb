// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

pub use crate::internal_sql::RelationSource;

pub mod cli {
    pub use crate::cli::Cli;
    pub use crate::cli::Command;
    pub use crate::cli::ConfigFiles;
    pub use crate::cli::CopyArgs;
    pub use crate::cli::CopyFormat;
    pub use crate::cli::ExploreTarget;
    pub use crate::cli::FlockCommand;
    pub use crate::cli::InputFormatArg;
    pub use crate::cli::JobCommand;
    pub use crate::cli::LogFormatArg;
    pub use crate::cli::LogLevelArg;
    pub use crate::cli::OutputFormat;
    pub use crate::cli::ShuffleCompressionArg;
    pub use crate::cli::ShuffleModeArg;
    pub use crate::cli::TableJsonFormat as WorkerOutputFormat;
    pub use crate::cli::WorkerCommand;
    pub use crate::cli::WriteOriginArg;
    pub use crate::cli::parse_cli_from;
}
pub mod execution_log {
    pub use crate::execution_log::format_log_record_json;
    pub use crate::execution_log::resolve_log_config;
}
pub mod client {
    pub use crate::client::JobRef;
    pub use crate::client::Remote;
    pub use crate::client::RemoteCatalogCache;
    pub use crate::client::fetch_oauth2_token;
    pub use crate::client::parse_http_error;
}
pub mod completions {
    pub use crate::completions::ShellArg;
    pub use crate::completions::generate;
}
pub mod copy {
    pub use crate::cli::CopyArgs;
    pub use crate::cli::CopyFormat;
    pub use crate::copy::compile_copy_sql;
}
pub mod dataset {
    pub use crate::dataset::DATA_FILE_EXTENSIONS;
    pub use crate::dataset::Dataset;
    pub use crate::dataset::discover;
    pub use crate::dataset::format_name;
    pub use crate::dataset::output_format_name;
}
pub mod diff {
    pub use crate::diff::ColumnDef;
    pub use crate::diff::DiffFormat;
    pub use crate::diff::OrderChange;
    pub use crate::diff::SharedColumn;
    pub use crate::diff::build_keyed_diff_sql;
    pub use crate::diff::build_multiset_diff_sql;
    pub use crate::diff::compute_schema_diff;
}
pub mod config {
    pub use crate::config::ByteSize;
    pub use crate::config::ExecutionSection;
    pub use crate::config::ExpandedMode;
    pub use crate::config::ServerConfigFile;
    pub use crate::config::StageExecutionModeArg;
    pub use crate::config::cluster_credentials;
    pub use crate::config::load_access_policy;
    pub use crate::config::resolve_bool_env;
    pub use crate::config::resolve_grants;
    pub mod client {
        pub use crate::config::client::ClientSettings;
    }
    pub mod diagnostic {
        pub use crate::config::diagnostic::diagnostic;
        pub use crate::config::diagnostic::parse;
    }
    pub mod export {
        pub use crate::config::export::ConfigExportFormat;
        pub use crate::config::export::render_redacted_config;
        pub use crate::repl::settings::dispatch_repl_config;
    }
    pub mod layers {
        pub use crate::config::layers::Layer;
        pub use crate::config::layers::Settings;
    }
}
pub mod diagnostic {
    pub use crate::diagnostic::format_agent_error;
    pub use crate::diagnostic::format_human_error;
}
pub mod entry {
    #[cfg(target_os = "linux")]
    pub use crate::entry::NR_OPEN_PATH;
    pub use crate::entry::clamp_nofile_target;
    #[cfg(target_os = "linux")]
    pub use crate::entry::nr_open_ceiling;
    pub use crate::entry::parse_nr_open;
}
pub mod error {
    pub use crate::error::CliError;
}
pub mod job {
    pub use crate::job::render_job_detail;
    pub use crate::job::render_job_table;
}
pub mod job_ref {
    pub use crate::job_ref::JobSpec;
    pub use crate::job_ref::RecentJob;
    pub use crate::job_ref::ResultCache;
    pub use crate::job_ref::job_function_calls;
    pub use crate::job_ref::load;
    pub use crate::job_ref::record;
    pub use crate::job_ref::resolve;
    pub use crate::job_ref::sanitize_endpoint;
    pub use crate::job_ref::tag_name;
}
pub mod flock {
    pub use crate::flock::LocalWorkers;
    pub mod profile {
        pub use crate::flock::profile::GIB;
        pub use crate::flock::profile::LocalFlockSpec;
        pub use crate::flock::profile::NodeLimits;
        pub use crate::flock::profile::lookup_profile;
        pub use crate::flock::profile::max_local_nodes;
    }
}
pub mod mcp {
    pub use crate::mcp::LineRead;
    pub use crate::mcp::read_bounded_line;
}
pub mod output {
    pub use crate::output::HumanRows;
    pub use crate::output::OutputColumn;
    pub use crate::output::Placement;
    pub use crate::output::QueryOutput;
    pub use crate::output::RenderOptions;
    pub use crate::output::clipped;
    pub use crate::output::render_human;
    pub use crate::output::render_sql_output;
}
pub mod platform {
    pub use crate::platform::derive_memory_envelope;
    pub use crate::platform::resolve_cache_settings;
    pub use crate::platform::resolve_memory_limit_bytes;
    pub use crate::platform::resolve_node_cache_settings;
    pub use crate::platform::resolve_optional_threads;
    pub use crate::platform::resolve_threads;
}
pub mod profile {
    pub use crate::profile::finish_reports;
    pub mod export {
        pub use crate::profile::export::LIMIT;
        pub use crate::profile::export::Limited;
        pub use crate::profile::export::Report;
        pub use crate::profile::export::from_capture;
        pub use crate::profile::export::operator_report;
        pub use crate::profile::export::oversize_message;
        pub use crate::profile::export::write_report;
        pub mod charts {
            pub use crate::profile::export::charts::Bar;
            pub use crate::profile::export::charts::Chart;
            pub use crate::profile::export::charts::CpuProfile;
            pub use crate::profile::export::charts::Lane;
            pub use crate::profile::export::charts::flame;
            pub use crate::profile::export::charts::from_operator_profile;
        }
        pub mod heap {
            pub use crate::profile::export::heap::flame_from_str;
            pub use crate::profile::export::heap::run_symbolizer;
            pub use crate::profile::export::heap::unbias_sampled_bytes;
        }
        pub mod memory {
            pub use crate::profile::export::memory::build_report;
        }
        pub mod timeline {
            pub use crate::profile::export::timeline::compact;
        }
    }
    pub mod memory {
        pub use crate::profile::memory::MemoryCapture;
        pub use crate::profile::memory::Sampler;
        pub use crate::profile::memory::SamplerThreadProbe;
        #[cfg(target_os = "linux")]
        pub use crate::profile::memory::parse_statm_rss_bytes;
        #[cfg(target_os = "linux")]
        pub use crate::profile::memory::parse_status_vm_hwm_bytes;
        #[cfg(target_os = "linux")]
        pub use crate::profile::memory::read_jemalloc_stats;
    }
    pub mod recorder {

        pub use crate::profile::recorder::current_operator;
        pub use crate::profile::recorder::recorded_input_rows;
        pub use crate::profile::recorder::start;
    }
    pub mod samples {
        pub use crate::profile::samples::id;
        pub use crate::profile::samples::retain_samples;
    }
    pub mod scheduler {
        pub use crate::profile::scheduler::Snapshot;
        #[cfg(target_os = "linux")]
        pub mod linux {
            pub use crate::profile::scheduler::linux::steal;
            pub use crate::profile::scheduler::linux::thread;
        }
    }
}
pub mod repl {
    pub use crate::repl::DEFAULT_HISTORY_SIZE;
    pub use crate::repl::OutputFile;
    pub use crate::repl::ReplSettings;
    pub use crate::repl::Session;
    pub use crate::repl::color_enabled;
    pub use crate::repl::output_error;
    pub use crate::repl::run;
    pub mod commands {
        pub use crate::repl::ident::quote_sql_identifier;
        pub use crate::repl::ident::table_matches;
        pub use crate::repl::registry::COMMANDS;
        pub use crate::repl::registry::SETTINGS;
        pub use crate::repl::registry::canonical;
        pub use crate::repl::registry::help;
        pub use crate::repl::registry::lookup_command;
        pub use crate::repl::registry::lookup_setting;
        pub use crate::repl::registry::suggest_command;
    }
    pub mod lexer {
        pub use crate::repl::lexer::declaration_prefix;
        pub use crate::repl::lexer::ends_with_expanded_terminator;
        pub use crate::repl::lexer::is_complete;
        pub use crate::repl::lexer::split_statements;
        pub use crate::repl::lexer::split_workbench_statements;
        pub use crate::repl::lexer::strip_expanded_terminator;
    }
    pub mod helper {
        pub use crate::repl::catalog::CatalogSnapshot;
        pub use crate::repl::complete::CompletionKind;
        pub use crate::repl::complete::complete_sql;
        pub use crate::repl::lexer::declaration_prefix;
        pub use crate::repl::lexer::ends_with_expanded_terminator;
        pub use crate::repl::lexer::is_complete;
        pub use crate::repl::syntax::first_sql_word;
    }
    pub mod history {
        pub use crate::repl::history::ReplHistory;
        pub use crate::repl::history::clear;
        pub use crate::repl::history::load;
        pub use crate::repl::history::path;
        pub use crate::repl::history::save;
        pub use crate::repl::history::should_persist_history;
    }
    pub mod progress {
        pub use crate::repl::progress::CPU_STEP;
        pub use crate::repl::progress::CpuWindow;
        pub use crate::repl::progress::DisplayState;
        pub use crate::repl::progress::LineFields;
    }
}
pub mod serve {
    pub use crate::serve::parse_shuffle_compression_env;
    pub use crate::serve::resolve_serve_config;
}
pub mod sql {
    pub use crate::sql::LocalSql;
    pub use crate::sql::is_explain_analyze;
    pub use crate::sql::open_connection_cancellable;
}
pub mod stdin_sniff {
    pub use crate::stdin_sniff::STDIN_MAX_BYTES;
    pub use crate::stdin_sniff::STDIN_SNIFF_PREFIX_BYTES;
    pub use crate::stdin_sniff::StdinDataFormat;
    pub use crate::stdin_sniff::StdinKind;
    pub use crate::stdin_sniff::classify_data_bytes;
    pub use crate::stdin_sniff::classify_prefix;
    pub use crate::stdin_sniff::effective_stdin_limit;
    pub use crate::stdin_sniff::sql_references_stdin_alias;
}
pub mod tui {
    pub use crate::tui::PanicHookGuard;
    pub use crate::tui::ai::extract_generated_sql;
    pub use crate::tui::app::BackendEvent;
    pub use crate::tui::app::BackendRequest;
    pub use crate::tui::app::FocusPane;
    pub use crate::tui::app::InspectorTab;
    pub use crate::tui::app::Modal;
    pub use crate::tui::app::StatusKind;
    pub use crate::tui::app::WorkbenchApp;
    pub use crate::tui::editor::highlight_sql_line;
    pub use crate::tui::explore::ExplorePipeline;
    pub use crate::tui::theme::Theme;
    pub use crate::tui::theme::ThemeKind;
    pub use crate::tui::theme::has_dsr_cursor_reply;
    pub use crate::tui::theme::parse_colorfgbg;
    pub use crate::tui::theme::parse_osc11_response;
}
pub mod ui {
    pub use crate::ui::resolve_ui_config;
}
pub mod worker {
    pub use crate::worker::connect_tunnel_seeds;
    pub use crate::worker::resolve_worker_config;
    pub use crate::worker::resolve_worker_id;
    pub use crate::worker::resolve_worker_id_with;
    pub use crate::worker::worker_location_policy;
}
pub mod workspace {
    pub use crate::workspace::Fallback;
    pub use crate::workspace::SessionSettings;
    pub use crate::workspace::WorkspaceEditState;
    pub use crate::workspace::edit;
    pub use crate::workspace::load;
    pub use crate::workspace::load_with_profile;
    pub use crate::workspace::location_in as location;
    pub use crate::workspace::parse_text;
    pub use crate::workspace::remote_script_credentials;
}
