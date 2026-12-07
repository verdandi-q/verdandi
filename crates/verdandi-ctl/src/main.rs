mod args;
mod client;
mod output;

use std::io::Write;
use std::process::ExitCode;

use args::{Action, Command, Globals};
use client::{Client, Failure, Reply};

#[tokio::main]
async fn main() -> ExitCode {
    match args::parse(std::env::args().skip(1)) {
        Ok(Action::Help) => {
            print!("{}", args::HELP);
            ExitCode::SUCCESS
        }
        Ok(Action::Version) => {
            println!("verdandictl {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Ok(Action::Run(globals, command)) => run(globals, *command).await,
        Err(usage) => {
            eprintln!("{usage}");
            ExitCode::from(2)
        }
    }
}

async fn run(globals: Globals, command: Command) -> ExitCode {
    if let Command::AdminToken { key, key_file } = &command {
        return admin_token(key.as_deref(), key_file.as_deref());
    }
    let client = match Client::new(&globals) {
        Ok(client) => client,
        Err(failure) => return fail(failure),
    };
    let reply = match client.execute(&command).await {
        Ok(reply) => reply,
        Err(failure) => return fail(failure),
    };
    if reply.status.is_redirection() {
        eprintln!(
            "the server answered {}; a redirect is not followed",
            reply.status
        );
        return ExitCode::from(3);
    }
    if !reply.status.is_success() {
        eprintln!("{}", output::server_error(&reply.bytes));
        return ExitCode::from(1);
    }
    let bytes = match render(&globals, &command, &reply) {
        Ok(bytes) => bytes,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(1);
        }
    };
    if let Err(e) = std::io::stdout().write_all(&bytes) {
        eprintln!("{e}");
        return ExitCode::from(2);
    }
    ExitCode::SUCCESS
}

fn fail(failure: Failure) -> ExitCode {
    match failure {
        Failure::Usage(message) => {
            eprintln!("{message}");
            ExitCode::from(2)
        }
        Failure::Connect(message) => {
            eprintln!("{message}");
            ExitCode::from(3)
        }
    }
}

fn admin_token(key: Option<&str>, key_file: Option<&std::path::Path>) -> ExitCode {
    let key = match key {
        Some(key) => key.to_owned(),
        None => match key_file {
            Some(path) => match std::fs::read_to_string(path) {
                Ok(text) => first_line(&text),
                Err(e) => {
                    eprintln!("{}: {e}", path.display());
                    return ExitCode::from(2);
                }
            },
            None => match std::env::var("VERDANDI_CLUSTER_KEY") {
                Ok(key) => key,
                Err(_) => {
                    eprintln!("admin-token needs --key, --key-file or VERDANDI_CLUSTER_KEY");
                    return ExitCode::from(2);
                }
            },
        },
    };
    if key.trim().is_empty() {
        eprintln!("the key is empty");
        return ExitCode::from(2);
    }
    println!("{}", verdandi_core::auth::admin_token(key.as_bytes()));
    ExitCode::SUCCESS
}

fn first_line(text: &str) -> String {
    let line = text.lines().next().unwrap_or("").trim();
    let key = line.strip_prefix("VERDANDI_CLUSTER_KEY=").unwrap_or(line);
    key.trim().to_owned()
}

fn render(globals: &Globals, command: &Command, reply: &Reply) -> Result<Vec<u8>, String> {
    if globals.json || matches!(command, Command::Query { .. }) {
        return Ok(reply.bytes.clone());
    }
    output::human(command, &reply.bytes).map(String::into_bytes)
}
