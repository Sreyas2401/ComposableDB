mod flight;
mod output;

use std::io::{self, IsTerminal};
use std::num::NonZeroUsize;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use reedline::{
    DefaultPrompt, DefaultPromptSegment, EditCommand, Emacs, KeyCode, KeyModifiers, Reedline,
    ReedlineEvent, Signal, default_emacs_keybindings,
};

use crate::flight::SqlClient;

#[derive(Parser)]
#[command(version, about = "Interactive SQL client for Composable DB")]
struct Args {
    // Flight SQL coordinator URL (http:// or https://).
    #[arg(long, default_value = "http://127.0.0.1:50051")]
    endpoint: String,

    // Execute one SQL statement and exit.
    #[arg(short = 'c', long, value_name = "SQL")]
    command: Option<String>,

    // Submit --command as a statement that returns an affected row count.
    #[arg(long, requires = "command")]
    update: bool,

    // Maximum number of rows to display per query.
    #[arg(long, default_value = "100")]
    max_rows: NonZeroUsize,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    match &args.command {
        Some(sql) => ensure!(!sql.trim().is_empty(), "--command requires a SQL statement"),
        None => ensure!(
            io::stdin().is_terminal() && io::stdout().is_terminal(),
            "the interactive shell requires a terminal; use --command"
        ),
    }

    let mut client = SqlClient::connect(&args.endpoint).await?;
    let max_rows = args.max_rows.get();
    match args.command {
        Some(sql) => execute(&mut client, sql, args.update, max_rows).await,
        None => shell(&mut client, max_rows).await,
    }
}

async fn shell(client: &mut SqlClient, max_rows: usize) -> Result<()> {
    let mut bindings = default_emacs_keybindings();
    bindings.add_binding(
        KeyModifiers::CONTROL,
        KeyCode::Char('o'),
        ReedlineEvent::Edit(vec![EditCommand::InsertNewline]),
    );
    let mut editor = Reedline::create().with_edit_mode(Box::new(Emacs::new(bindings)));
    let prompt = DefaultPrompt::new(
        DefaultPromptSegment::Basic("sql".into()),
        DefaultPromptSegment::Empty,
    );
    println!(r"Enter runs SQL. Ctrl+O inserts a newline. Type \help for shell commands.");

    loop {
        match editor.read_line(&prompt).context("reading SQL input")? {
            Signal::Success(input) => {
                let sql = input.trim();
                match sql {
                    "" => continue,
                    r"\q" | r"\quit" => return Ok(()),
                    r"\help" => {
                        println!(
                            r"\update SQL  Execute a statement that returns an affected row count"
                        );
                        println!(r"\q           Exit the shell");
                        continue;
                    }
                    _ => {}
                }
                let (update, sql) = match sql.split_once(char::is_whitespace) {
                    Some((r"\update", sql)) => (true, sql.trim_start()),
                    _ => (false, sql),
                };
                if sql.starts_with('\\') {
                    eprintln!(r"Unknown or incomplete shell command. Type \help.");
                    continue;
                }
                if let Err(error) = execute(client, sql.to_owned(), update, max_rows).await {
                    eprintln!("Error: {error:#}");
                }
            }
            Signal::CtrlC(_) => continue,
            Signal::CtrlD => return Ok(()),
            _ => continue,
        }
    }
}

async fn execute(client: &mut SqlClient, sql: String, update: bool, max_rows: usize) -> Result<()> {
    if update {
        let affected = client.update(sql).await?;
        if affected < 0 {
            println!("Statement completed. The server did not report an affected row count.");
        } else {
            println!("Rows affected: {affected}");
        }
    } else {
        client.query(sql, max_rows).await?.print();
    }
    Ok(())
}
