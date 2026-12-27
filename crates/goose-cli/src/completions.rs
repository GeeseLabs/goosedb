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

//! Zero-dependency shell completion script generator introspecting `Cli::command()`.

use std::fmt::Write as _;
use std::io;
use std::io::Write as _;

use clap::Args;
use clap::CommandFactory as _;
use clap::ValueEnum;

use crate::cli::Cli;
use crate::error::CliError;

const DATA_FILE_EXTENSIONS: &[&str] =
    &["parquet", "csv", "tsv", "json", "jsonl", "ndjson", "goose"];

const FILE_COMPLETING_COMMANDS: &[&str] = &[
    "goose", "sql", "inspect", "convert", "diff", "copy", "ui", "serve",
];

/// Supported shells for `goose completions <shell>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "lowercase")]
pub enum ShellArg {
    Bash,
    Zsh,
    Fish,
    Powershell,
}

#[derive(Debug, Args)]
#[command(after_help = r#"Examples:
  goose completions bash > ~/.local/share/bash-completion/completions/goose
  goose completions zsh > ~/.zfunc/_goose
  goose completions fish > ~/.config/fish/completions/goose.fish
  goose completions powershell | Out-String | Invoke-Expression"#)]
pub struct CompletionsArgs {
    /// Target shell: bash, zsh, fish, or powershell
    #[arg(value_enum)]
    pub shell: ShellArg,
}

#[derive(Debug, Clone)]
struct FlagSpec {
    long: Option<String>,
    short: Option<char>,
    takes_value: bool,
    values: Vec<String>,
    about: String,
    is_path: bool,
}

#[derive(Debug, Clone)]
struct CmdNode {
    path: Vec<String>,
    subcommands: Vec<(String, String)>,
    flags: Vec<FlagSpec>,
    positional_values: Vec<String>,
    accepts_files: bool,
}

pub(crate) fn run(args: CompletionsArgs) -> exn::Result<(), CliError> {
    let script = generate(args.shell, &Cli::command());
    let mut out = io::stdout().lock();
    out.write_all(script.as_bytes())
        .map_err(CliError::from_output)?;
    out.flush().map_err(CliError::from_output)?;
    Ok(())
}

/// Generates a static completion script for `shell` by introspecting `root`.
pub fn generate(shell: ShellArg, root: &clap::Command) -> String {
    let mut nodes = Vec::new();
    let mut path = vec![root.get_name().to_owned()];
    collect_nodes(root, &mut path, &mut nodes);
    match shell {
        ShellArg::Bash => render_bash(&nodes),
        ShellArg::Zsh => render_zsh(&nodes),
        ShellArg::Fish => render_fish(&nodes),
        ShellArg::Powershell => render_powershell(&nodes),
    }
}

fn collect_nodes(cmd: &clap::Command, path: &mut Vec<String>, out: &mut Vec<CmdNode>) {
    let mut subcommands = Vec::new();
    for sub in cmd.get_subcommands() {
        if sub.is_hide_set() {
            continue;
        }
        let about = first_line(sub.get_about().map(ToString::to_string).unwrap_or_default());
        subcommands.push((sub.get_name().to_owned(), about));
    }
    let mut flags = Vec::new();
    let mut positional_values = Vec::new();
    for arg in cmd.get_arguments() {
        if arg.is_hide_set() {
            continue;
        }
        if arg.is_positional() {
            for pv in arg.get_possible_values() {
                if !pv.is_hide_set() {
                    positional_values.push(pv.get_name().to_owned());
                }
            }
            continue;
        }
        let long = arg.get_long().map(str::to_owned);
        let short = arg.get_short();
        if long.is_none() && short.is_none() {
            continue;
        }
        let takes_value = arg.get_action().takes_values();
        let values: Vec<String> = arg
            .get_possible_values()
            .into_iter()
            .filter(|pv| !pv.is_hide_set())
            .map(|pv| pv.get_name().to_owned())
            .collect();
        let about = first_line(arg.get_help().map(ToString::to_string).unwrap_or_default());
        let is_path = takes_value
            && values.is_empty()
            && arg.get_value_names().unwrap_or_default().iter().any(|vn| {
                matches!(
                    vn.as_str(),
                    "FILE" | "PATH" | "DIR" | "NAME_OR_PATH" | "CATALOG" | "ALIAS=FILE_OR_ID"
                )
            });
        flags.push(FlagSpec {
            long,
            short,
            takes_value,
            values,
            about,
            is_path,
        });
    }
    let leaf = path.last().map(String::as_str).unwrap_or_default();
    let accepts_files = FILE_COMPLETING_COMMANDS.contains(&leaf);
    out.push(CmdNode {
        path: path.clone(),
        subcommands,
        flags,
        positional_values,
        accepts_files,
    });
    for sub in cmd.get_subcommands() {
        if sub.is_hide_set() {
            continue;
        }
        path.push(sub.get_name().to_owned());
        collect_nodes(sub, path, out);
        path.pop();
    }
}

fn first_line(text: String) -> String {
    text.lines().next().unwrap_or_default().trim().to_owned()
}

fn node_key(path: &[String]) -> String {
    path.join("__")
}

fn render_bash(nodes: &[CmdNode]) -> String {
    let mut out = String::from(
        r#"# Bash completion for goose (generated by `goose completions bash`)
_goose_complete_data_files() {
    local cur="$1"
    local IFS=$'\n'
    local dirs files
    dirs="$(compgen -d -- "$cur")"
    files="$(compgen -f -- "$cur" | grep -E '\.(parquet|csv|tsv|json|jsonl|ndjson|goose)(\.(gz|zst))?$' || true)"
    COMPREPLY=( $dirs $files )
    if [ "${#COMPREPLY[@]}" -eq 0 ]; then
        COMPREPLY=( $(compgen -f -- "$cur") )
    fi
}

_goose_completions() {
    local i cur prev cmd
    COMPREPLY=()
    cur="${COMP_WORDS[COMP_CWORD]}"
    prev=""
    if [ "$COMP_CWORD" -gt 0 ]; then
        prev="${COMP_WORDS[COMP_CWORD-1]}"
    fi

    cmd="goose"
    for ((i = 1; i < COMP_CWORD; i++)); do
        local word="${COMP_WORDS[i]}"
        case "$word" in
            -*) continue ;;
        esac
        case "${cmd}__${word}" in
"#,
    );
    let mut sub_keys: Vec<String> = nodes
        .iter()
        .filter(|n| n.path.len() > 1)
        .map(|n| node_key(&n.path))
        .collect();
    sub_keys.sort();
    sub_keys.dedup();
    if !sub_keys.is_empty() {
        let joined = sub_keys.join("|");
        let _ = writeln!(
            out,
            "            {joined})\n                cmd=\"${{cmd}}__${{word}}\"\n                ;;"
        );
    }
    out.push_str(
        r#"        esac
    done

    case "$cmd" in
"#,
    );
    for node in nodes {
        let key = node_key(&node.path);
        let _ = writeln!(out, "        {key})");
        let value_flags: Vec<&FlagSpec> = node
            .flags
            .iter()
            .filter(|f| !f.values.is_empty() || f.is_path)
            .collect();
        if !value_flags.is_empty() {
            out.push_str("            case \"$prev\" in\n");
            for flag in value_flags {
                let mut pats = Vec::new();
                if let Some(long) = &flag.long {
                    pats.push(format!("--{long}"));
                }
                if let Some(short) = flag.short {
                    pats.push(format!("-{short}"));
                }
                let pat = pats.join("|");
                if !flag.values.is_empty() {
                    let vals = flag.values.join(" ");
                    let _ = writeln!(
                        out,
                        "                {pat})\n                    COMPREPLY=( $(compgen -W \"{vals}\" -- \"$cur\") )\n                    return 0\n                    ;;"
                    );
                } else {
                    let _ = writeln!(
                        out,
                        "                {pat})\n                    COMPREPLY=( $(compgen -f -- \"$cur\") )\n                    return 0\n                    ;;"
                    );
                }
            }
            out.push_str("            esac\n");
        }
        let mut flag_words = Vec::new();
        for flag in &node.flags {
            if let Some(long) = &flag.long {
                flag_words.push(format!("--{long}"));
            }
            if let Some(short) = flag.short {
                flag_words.push(format!("-{short}"));
            }
        }
        let mut pos_words: Vec<&str> = node.subcommands.iter().map(|(n, _)| n.as_str()).collect();
        pos_words.extend(node.positional_values.iter().map(String::as_str));
        let flags_str = flag_words.join(" ");
        let subs_str = pos_words.join(" ");
        out.push_str("            if [[ \"$cur\" == -* ]]; then\n");
        let _ = writeln!(
            out,
            "                COMPREPLY=( $(compgen -W \"{flags_str}\" -- \"$cur\") )"
        );
        out.push_str("                return 0\n            fi\n");
        if !subs_str.is_empty() && node.accepts_files {
            let _ = writeln!(
                out,
                "            local sub_matches=( $(compgen -W \"{subs_str}\" -- \"$cur\") )"
            );
            out.push_str("            _goose_complete_data_files \"$cur\"\n");
            out.push_str("            COMPREPLY=( \"${sub_matches[@]}\" \"${COMPREPLY[@]}\" )\n");
        } else if !subs_str.is_empty() {
            let _ = writeln!(
                out,
                "            COMPREPLY=( $(compgen -W \"{subs_str}\" -- \"$cur\") )"
            );
        } else if node.accepts_files {
            out.push_str("            _goose_complete_data_files \"$cur\"\n");
        }
        out.push_str("            return 0\n            ;;\n");
    }
    out.push_str(
        r#"    esac
}

complete -F _goose_completions -o bashdefault -o default goose
"#,
    );
    out
}

fn zsh_escape(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('\'', "'\\''")
        .replace('[', "\\[")
        .replace(']', "\\]")
        .replace(':', "\\:")
        .replace('`', "\\`")
        .replace('$', "\\$")
}

fn zsh_fn_name(path: &[String]) -> String {
    format!("_{}", path.join("_").replace('-', "_"))
}

fn render_zsh(nodes: &[CmdNode]) -> String {
    let mut out = String::from(
        "#compdef goose\n# Zsh completion for goose (generated by `goose completions zsh`)\n\n",
    );
    let ext_glob = DATA_FILE_EXTENSIONS.join("|");
    for node in nodes {
        let fn_name = zsh_fn_name(&node.path);
        let _ = writeln!(out, "{fn_name}() {{");
        if !node.subcommands.is_empty() {
            out.push_str("    local -a commands\n    commands=(\n");
            for (name, about) in &node.subcommands {
                let desc = zsh_escape(about);
                let _ = writeln!(out, "        '{name}:{desc}'");
            }
            out.push_str("    )\n");
        }
        out.push_str("    _arguments -s -S \\\n");
        for flag in &node.flags {
            let desc = zsh_escape(&flag.about);
            let spec = match (&flag.short, &flag.long) {
                (Some(s), Some(l)) => format!("'(-{s} --{l})'{{-{s},--{l}}}'[{desc}]"),
                (None, Some(l)) => format!("'--{l}[{desc}]"),
                (Some(s), None) => format!("'-{s}[{desc}]"),
                (None, None) => continue,
            };
            let suffix = if !flag.values.is_empty() {
                format!(":value:({})'", flag.values.join(" "))
            } else if flag.is_path {
                ":path:_files'".to_owned()
            } else if flag.takes_value {
                ":value:'".to_owned()
            } else {
                "'".to_owned()
            };
            let _ = writeln!(out, "        {spec}{suffix} \\");
        }
        if !node.subcommands.is_empty() {
            out.push_str("        '1:command:->cmd' \\\n");
            out.push_str("        '*::arg:->args'\n");
            out.push_str("    case \"$state\" in\n");
            out.push_str("        cmd)\n");
            out.push_str("            _describe -t commands 'goose command' commands\n");
            if node.accepts_files {
                let _ = writeln!(out, "            _files -g '*.({ext_glob})(-.)'");
            }
            out.push_str("            ;;\n");
            out.push_str("        args)\n");
            out.push_str("            case \"$line[1]\" in\n");
            for (name, _) in &node.subcommands {
                let mut child_path = node.path.clone();
                child_path.push(name.clone());
                let child_fn = zsh_fn_name(&child_path);
                let _ = writeln!(out, "                {name}) {child_fn} ;;");
            }
            out.push_str("            esac\n");
            out.push_str("            ;;\n");
            out.push_str("    esac\n");
        } else if !node.positional_values.is_empty() {
            let vals = node.positional_values.join(" ");
            let _ = writeln!(out, "        '1:value:({vals})'");
        } else if node.accepts_files {
            let _ = writeln!(
                out,
                "        '*:data file:_files -g \"*.({ext_glob})(-.)\"'"
            );
        } else {
            out.push_str("        '*:file:_files'\n");
        }
        out.push_str("}\n\n");
    }
    out.push_str(
        r#"if [ "$funcstack[1]" = "_goose" ]; then
    _goose "$@"
else
    compdef _goose goose
fi
"#,
    );
    out
}

fn fish_escape(text: &str) -> String {
    text.replace('\\', "\\\\").replace('\'', "\\'")
}

fn render_fish(nodes: &[CmdNode]) -> String {
    let mut out = String::from(
        "# Fish completion for goose (generated by `goose completions fish`)\ncomplete -c goose -f\n",
    );
    for node in nodes {
        let cond = fish_condition(&node.path, &node.subcommands);
        for (sub, about) in &node.subcommands {
            let desc = fish_escape(about);
            let _ = writeln!(out, "complete -c goose -n '{cond}' -a '{sub}' -d '{desc}'");
        }
        let flag_cond = fish_flag_condition(&node.path, &node.subcommands);
        for flag in &node.flags {
            let mut line = format!("complete -c goose -n '{flag_cond}'");
            if let Some(short) = flag.short {
                let _ = write!(line, " -s {short}");
            }
            if let Some(long) = &flag.long {
                let _ = write!(line, " -l {long}");
            }
            if !flag.values.is_empty() {
                let vals = flag.values.join(" ");
                let _ = write!(line, " -r -f -a '{vals}'");
            } else if flag.is_path {
                line.push_str(" -r -F");
            } else if flag.takes_value {
                line.push_str(" -r");
            }
            if !flag.about.is_empty() {
                let desc = fish_escape(&flag.about);
                let _ = write!(line, " -d '{desc}'");
            }
            out.push_str(&line);
            out.push('\n');
        }
        if !node.positional_values.is_empty() {
            let vals = node.positional_values.join(" ");
            let _ = writeln!(out, "complete -c goose -n '{flag_cond}' -a '{vals}'");
        }
        if node.accepts_files && node.path.len() > 1 {
            let _ = writeln!(out, "complete -c goose -n '{flag_cond}' -F");
        }
    }
    out
}

fn fish_condition(path: &[String], children: &[(String, String)]) -> String {
    if path.len() == 1 {
        return "__fish_use_subcommand".to_owned();
    }
    let parent = &path[1..];
    let mut parts: Vec<String> = parent
        .iter()
        .map(|seg| format!("__fish_seen_subcommand_from {seg}"))
        .collect();
    if !children.is_empty() {
        let names: Vec<&str> = children.iter().map(|(n, _)| n.as_str()).collect();
        parts.push(format!(
            "not __fish_seen_subcommand_from {}",
            names.join(" ")
        ));
    }
    parts.join("; and ")
}

fn fish_flag_condition(path: &[String], children: &[(String, String)]) -> String {
    if path.len() == 1 {
        return "__fish_use_subcommand".to_owned();
    }
    fish_condition(path, children)
}

fn ps_escape(text: &str) -> String {
    text.replace('\'', "''")
}

fn render_powershell(nodes: &[CmdNode]) -> String {
    let mut out = String::from(
        r#"# PowerShell completion for goose (generated by `goose completions powershell`)
Register-ArgumentCompleter -Native -CommandName 'goose' -ScriptBlock {
    param($wordToComplete, $commandAst, $cursorPosition)

    $tokens = @()
    foreach ($elem in $commandAst.CommandElements) {
        $text = $elem.Extent.Text
        if ($elem.Extent.EndOffset -le $cursorPosition -and $text -ne $wordToComplete) {
            $tokens += $text
        }
    }

    $cmd = 'goose'
    $prev = ''
    for ($i = 1; $i -lt $tokens.Count; $i++) {
        $tok = $tokens[$i]
        $prev = $tok
        if ($tok.StartsWith('-')) { continue }
        $candidate = "${cmd}__${tok}"
        if ($candidate -in @(
"#,
    );
    let mut sub_keys: Vec<String> = nodes
        .iter()
        .filter(|n| n.path.len() > 1)
        .map(|n| format!("            '{}'", node_key(&n.path)))
        .collect();
    sub_keys.sort();
    sub_keys.dedup();
    out.push_str(&sub_keys.join(",\n"));
    out.push_str(
        r#"
        )) {
            $cmd = $candidate
        }
    }

    $completions = @()
    switch ($cmd) {
"#,
    );
    for node in nodes {
        let key = node_key(&node.path);
        let _ = writeln!(out, "        '{key}' {{");
        let enum_flags: Vec<&FlagSpec> =
            node.flags.iter().filter(|f| !f.values.is_empty()).collect();
        if !enum_flags.is_empty() {
            out.push_str("            switch ($prev) {\n");
            for flag in enum_flags {
                let mut names = Vec::new();
                if let Some(long) = &flag.long {
                    names.push(format!("'--{long}'"));
                }
                if let Some(short) = flag.short {
                    names.push(format!("'-{short}'"));
                }
                let cond = names.join(", ");
                let _ = writeln!(out, "                {{ $_ -in @({cond}) }} {{");
                for val in &flag.values {
                    let v = ps_escape(val);
                    let _ = writeln!(
                        out,
                        "                    $completions += [System.Management.Automation.CompletionResult]::new('{v}', '{v}', 'ParameterValue', '{v}')"
                    );
                }
                out.push_str("                    return $completions | Where-Object { $_.CompletionText -like \"$wordToComplete*\" }\n                }\n");
            }
            out.push_str("            }\n");
        }
        for (sub, about) in &node.subcommands {
            let s = ps_escape(sub);
            let d = ps_escape(if about.is_empty() { sub } else { about });
            let _ = writeln!(
                out,
                "            $completions += [System.Management.Automation.CompletionResult]::new('{s}', '{s}', 'ParameterValue', '{d}')"
            );
        }
        for val in &node.positional_values {
            let v = ps_escape(val);
            let _ = writeln!(
                out,
                "            $completions += [System.Management.Automation.CompletionResult]::new('{v}', '{v}', 'ParameterValue', '{v}')"
            );
        }
        for flag in &node.flags {
            let desc = ps_escape(if flag.about.is_empty() {
                flag.long.as_deref().unwrap_or("")
            } else {
                &flag.about
            });
            if let Some(long) = &flag.long {
                let _ = writeln!(
                    out,
                    "            $completions += [System.Management.Automation.CompletionResult]::new('--{long}', '--{long}', 'ParameterName', '{desc}')"
                );
            }
            if let Some(short) = flag.short {
                let _ = writeln!(
                    out,
                    "            $completions += [System.Management.Automation.CompletionResult]::new('-{short}', '-{short}', 'ParameterName', '{desc}')"
                );
            }
        }
        if node.accepts_files {
            out.push_str(
                r#"            Get-ChildItem -Path "$wordToComplete*" -ErrorAction SilentlyContinue | Where-Object {
                $_.PSIsContainer -or $_.Extension -match '^\.(parquet|csv|tsv|json|jsonl|ndjson|goose)$'
            } | ForEach-Object {
                $completions += [System.Management.Automation.CompletionResult]::new($_.Name, $_.Name, 'ProviderItem', $_.FullName)
            }
"#,
            );
        }
        out.push_str("        }\n");
    }
    out.push_str(
        r#"    }

    $completions | Where-Object { $_.CompletionText -like "$wordToComplete*" }
}
"#,
    );
    out
}
