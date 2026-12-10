//! logs: the systemd journal as a Yoke Plugin unit, or, on a host with no journal, the kernel's ring and the
//! files under `/var/log`.
//!
//! The unit's arguments: `--source journal|files` names the source, which is otherwise the journal where
//! journalctl is found and the files where it is not; `--file <path>`, as often as needed, names the files
//! that source reads, and changes nothing where the journal is read.

use std::path::PathBuf;
use std::sync::Arc;

use logs::backend::{Follow, Journal, JournalError, Journalctl, Start};
use logs::files::{Files, Options};
use logs::plugin::{declaration, handle, Logs, CRITICAL, CRITICAL_PRIORITY};
use yoke_sdk::plugin::{start, Event};

#[tokio::main]
async fn main() {
    // `logs --manifest` prints the Manifest the declaration generates, which the bundle carries.
    if std::env::args().nth(1).as_deref() == Some("--manifest") {
        print!("{}", declaration().manifest());
        return;
    }
    let unit = match start(&declaration()).await {
        Ok(unit) => Arc::new(unit),
        Err(err) => {
            eprintln!("logs: {err}");
            std::process::exit(1);
        }
    };
    let backend = choose(std::env::args().skip(1).collect()).await;
    let (grade, line) = match &backend {
        Ok(j) => match j.status().await {
            Ok(s) if s.source == "files" => (0, format!("{}: {}", s.version, s.sources.join(", "))),
            Ok(s) if s.newest.is_some() => (0, format!("the journal is readable ({})", s.version)),
            Ok(s) => (50, format!("{} reads no entry: the account may read none", s.journalctl)),
            Err(e) => (50, format!("the journal cannot be read: {e}")),
        },
        Err(e) => (50, e.to_string()),
    };
    if let Err(err) = unit.health(grade, &line).await {
        eprintln!("logs: {err}");
    }
    let logs = Logs::new(backend);
    // The most urgent entries are followed only where their occurrence is granted: nothing is read for
    // nobody.
    let granted = unit.admission().granted.occurrences.iter().any(|o| o == CRITICAL);
    let mut critical = match (&logs.backend, granted) {
        (Ok(j), true) => j.follow(Follow { start: Start::Now, max_priority: Some(CRITICAL_PRIORITY) }).await.ok(),
        _ => None,
    };
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("logs listens for SIGTERM");
    loop {
        tokio::select! {
            event = unit.next() => match event {
                None | Some(Event::Ended(_)) => return,
                Some(Event::Activated(a)) => {
                    if let Err(err) = logs.activated(unit.clone(), &a.stream).await {
                        eprintln!("logs: {}: {}", a.stream, logs::plugin::message(&err));
                    }
                }
                Some(Event::Stopped { stream }) => logs.stopped(&stream),
                // Each question on its own task: a page that takes journalctl a while holds no other.
                Some(event) => {
                    let (unit, logs) = (unit.clone(), logs.clone());
                    tokio::spawn(async move {
                        if let Err(err) = handle(unit.as_ref(), &event, &logs).await {
                            eprintln!("logs: {err}");
                        }
                    });
                }
            },
            e = async { match critical.as_mut() { Some(rx) => rx.recv().await, None => std::future::pending().await } } => match e {
                Some(e) => {
                    if let Err(err) = logs.critical(unit.as_ref(), &e).await {
                        eprintln!("logs: {err}");
                    }
                }
                None => {
                    critical = None;
                    let _ = unit.health(50, "the journal can no longer be followed").await;
                }
            },
            _ = term.recv() => {
                logs.stopped(logs::plugin::FOLLOW);
                let _ = unit.close().await;
                while let Some(event) = unit.next().await {
                    if matches!(event, Event::Ended(_)) {
                        break;
                    }
                }
                return;
            }
        }
    }
}

/// The source the arguments name, or the journal where journalctl is found and the files where it is not.
async fn choose(args: Vec<String>) -> Result<Arc<dyn Journal>, JournalError> {
    let (mut source, mut files) = (None, vec![]);
    let mut it = args.into_iter();
    while let Some(a) = it.next() {
        match (a.as_str(), it.next()) {
            ("--source", Some(s)) if s == "journal" || s == "files" => source = Some(s),
            ("--file", Some(f)) if f.starts_with('/') => files.push(PathBuf::from(f)),
            (a, v) => {
                return Err(JournalError::Unavailable(format!(
                    "the unit's arguments are refused at {a} {}: --source journal|files, --file <absolute path>",
                    v.unwrap_or_default()
                )))
            }
        }
    }
    let files_backend = || async { Files::start(Options::host(files.clone())).await.map(|f| f as Arc<dyn Journal>) };
    match source.as_deref() {
        Some("journal") => Journalctl::find().map(|j| Arc::new(j) as Arc<dyn Journal>),
        Some(_) => files_backend().await,
        None => match Journalctl::find() {
            Ok(j) => Ok(Arc::new(j) as Arc<dyn Journal>),
            Err(_) => files_backend().await,
        },
    }
}
