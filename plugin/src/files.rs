//! A host with no journal: the kernel's ring and the files under `/var/log`.
//!
//! - **One log, held by the Plugin.** At its start the Plugin reads the kernel's ring (`/dev/kmsg`), each
//!   file and its rotated `.1`, and puts them in the order of their times. From then on it adds each
//!   entry as it is written. Each entry is given its `__SEQNUM` once, counted from the Plugin's start
//!   across every source, so a page and the stream agree on it as they do on the journal's. What is held
//!   is bounded ([`HELD_BYTES`]): past it the oldest entries leave, as a journal's do past its limit.
//! - **Followed, never polled.** `/dev/kmsg` is read blocking, on a thread of its own, the kernel waking
//!   it. The files are followed through inotify on their directories, which also sees a file renamed and
//!   created again, or truncated.
//! - **An entry keeps the journal's form.** From the kernel: `_TRANSPORT=kernel`, `MESSAGE`,
//!   `PRIORITY`, `SYSLOG_FACILITY`, `SYSLOG_IDENTIFIER=kernel`, the times. From a file:
//!   `_TRANSPORT=syslog`, and `SYSLOG_IDENTIFIER` and `_PID` from the tag. A priority is kept where the
//!   line carries one and never guessed. `__CURSOR` is `kmsg:<seq>` or `file:<path>:<inode>:<offset>`,
//!   and opaque to a client.
//! - **What the files cannot apply is said.** A unit, a boot other than `all`, the `user` scope, and a
//!   priority on a file whose lines carry none answer `unsupported`, as do `logs.units` and `logs.boots`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::backend::{
    cursor, priority, text, Boot, Entry, Follow, Journal, JournalError, Page, Permission, Position, Query, Scope, Start,
    Status,
};

/// The files read where none is named, in order, where they are there.
pub const DEFAULT_FILES: [&str; 3] = ["/var/log/messages", "/var/log/syslog", "/var/log/kern.log"];
pub const KMSG: &str = "/dev/kmsg";
/// The most the Plugin holds, as the entries' JSON counts it.
pub const HELD_BYTES: usize = 16 << 20;
/// Where BusyBox's `logread` is, whose circular buffer this version does not read.
pub const LOGREAD: [&str; 3] = ["/sbin/logread", "/bin/logread", "/usr/bin/logread"];
/// The filters of `logs.entries` this source applies.
pub const FILTERS: [&str; 7] = ["scope system", "identifier", "priority", "kernel", "since", "until", "grep"];

const FACILITIES: [&str; 24] = [
    "kern", "user", "mail", "daemon", "auth", "syslog", "lpr", "news", "uucp", "cron", "authpriv", "ftp", "", "", "", "",
    "local0", "local1", "local2", "local3", "local4", "local5", "local6", "local7",
];

fn level(name: &str) -> Option<u8> {
    Some(match name {
        "emerg" | "panic" => 0,
        "alert" => 1,
        "crit" => 2,
        "err" | "error" => 3,
        "warning" | "warn" => 4,
        "notice" => 5,
        "info" => 6,
        "debug" => 7,
        _ => return None,
    })
}

/// `facility.level`, as BusyBox's syslogd writes it after the host's name.
fn facility_level(token: &str) -> Option<(u8, u8)> {
    let (f, l) = token.split_once('.')?;
    let f = FACILITIES.iter().position(|x| !x.is_empty() && *x == f)? as u8;
    Some((f, level(l)?))
}

fn now_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_micros() as u64
}

/// The time the host booted, in microseconds since the epoch: now, less the time since the boot.
fn boot_us() -> u64 {
    // SAFETY: clock_gettime into a zeroed timespec.
    let mut ts: libc::timespec = unsafe { std::mem::zeroed() };
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    now_us().saturating_sub(ts.tv_sec as u64 * 1_000_000 + ts.tv_nsec as u64 / 1000)
}

fn s(v: impl Into<String>) -> Value {
    Value::String(v.into())
}

/// The kernel's escapes, `\xNN`, undone.
fn unescape(m: &str) -> String {
    let b = m.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\\' && i + 3 < b.len() && b[i + 1] == b'x' {
            if let Ok(n) = u8::from_str_radix(std::str::from_utf8(&b[i + 2..i + 4]).unwrap_or("zz"), 16) {
                out.push(n);
                i += 4;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// One record of `/dev/kmsg`: `<prefix>,<seq>,<µs>,<flags>;<message>`, then ` KEY=value` lines.
pub fn parse_kmsg(record: &[u8], boot: u64) -> Option<Entry> {
    let text = String::from_utf8_lossy(record);
    let mut lines = text.split('\n');
    let (prefix, message) = lines.next()?.split_once(';')?;
    let mut f = prefix.split(',');
    let pri: u32 = f.next()?.parse().ok()?;
    let seq: u64 = f.next()?.parse().ok()?;
    let mono: u64 = f.next()?.parse().ok()?;
    let mut e = Map::new();
    e.insert("__CURSOR".into(), s(format!("kmsg:{seq}")));
    e.insert("__SEQNUM".into(), Value::Null);
    e.insert("__REALTIME_TIMESTAMP".into(), s((boot + mono).to_string()));
    e.insert("__MONOTONIC_TIMESTAMP".into(), s(mono.to_string()));
    e.insert("_TRANSPORT".into(), s("kernel"));
    e.insert("PRIORITY".into(), s((pri & 7).to_string()));
    e.insert("SYSLOG_FACILITY".into(), s((pri >> 3).to_string()));
    e.insert("SYSLOG_IDENTIFIER".into(), s("kernel"));
    e.insert("MESSAGE".into(), s(unescape(message)));
    for l in lines {
        let Some((k, v)) = l.strip_prefix(' ').and_then(|kv| kv.split_once('=')) else { continue };
        match k {
            "SUBSYSTEM" => e.insert("_KERNEL_SUBSYSTEM".into(), s(unescape(v))),
            "DEVICE" => e.insert("_KERNEL_DEVICE".into(), s(unescape(v))),
            _ => None,
        };
    }
    Some(e)
}

/// Days from 1970-01-01 to a date of the proleptic Gregorian calendar.
fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn num(s: &str) -> Option<i64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// `2026-12-10T12:34:56.123456+01:00`, or with `Z`.
fn rfc3339(t: &str) -> Option<u64> {
    if t.len() < 20 || t.as_bytes()[10] != b'T' {
        return None;
    }
    let (y, mo, d) = (num(&t[0..4])?, num(&t[5..7])?, num(&t[8..10])?);
    let (h, mi, se) = (num(&t[11..13])?, num(&t[14..16])?, num(&t[17..19])?);
    let mut rest = &t[19..];
    let mut micros = 0i64;
    if let Some(r) = rest.strip_prefix('.') {
        let digits: String = r.chars().take_while(char::is_ascii_digit).collect();
        rest = &r[digits.len()..];
        let six: String = digits.chars().chain(std::iter::repeat('0')).take(6).collect();
        micros = num(&six)?;
    }
    let offset = match rest {
        "Z" | "z" => 0,
        r if r.len() == 6 && (r.starts_with('+') || r.starts_with('-')) => {
            let o = num(&r[1..3])? * 3600 + num(&r[4..6])? * 60;
            if r.starts_with('-') {
                -o
            } else {
                o
            }
        }
        _ => return None,
    };
    let secs = days(y, mo, d) * 86_400 + h * 3600 + mi * 60 + se - offset;
    u64::try_from(secs * 1_000_000 + micros).ok()
}

const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

/// `Dec 10 12:34:56`, in the host's time zone, of the year that puts it no later than a day from now.
fn traditional(t: &str, now: u64) -> Option<u64> {
    let b = t.as_bytes();
    if t.len() != 15 || b[3] != b' ' || b[6] != b' ' || b[9] != b':' || b[12] != b':' {
        return None;
    }
    let month = MONTHS.iter().position(|m| *m == &t[0..3])? as i32;
    let day = num(t[4..6].trim_start())? as i32;
    let (h, mi, se) = (num(&t[7..9])? as i32, num(&t[10..12])? as i32, num(&t[13..15])? as i32);
    // SAFETY: localtime_r and mktime on structures of our own.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let now_t = (now / 1_000_000) as libc::time_t;
    unsafe { libc::localtime_r(&now_t, &mut tm) };
    let year = tm.tm_year;
    let at = |year: i32| -> Option<u64> {
        let mut tm: libc::tm = unsafe { std::mem::zeroed() };
        (tm.tm_year, tm.tm_mon, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, tm.tm_isdst) = (year, month, day, h, mi, se, -1);
        let t = unsafe { libc::mktime(&mut tm) };
        u64::try_from(t).ok().map(|t| t * 1_000_000)
    };
    let this = at(year)?;
    if this > now + 86_400_000_000 {
        return at(year - 1);
    }
    Some(this)
}

/// A line of a syslog file, read.
#[derive(Debug, Default, PartialEq)]
pub struct Line {
    pub time: Option<u64>,
    pub host: Option<String>,
    pub identifier: Option<String>,
    pub pid: Option<String>,
    /// Facility and level, where the line carries them.
    pub priority: Option<(u8, u8)>,
    pub message: String,
}

/// `tag[pid]: message` or `tag: message`; otherwise the whole is the message.
fn tag(rest: &str, line: &mut Line) {
    let rest = rest.trim_start();
    if let Some((token, msg)) = rest.split_once(": ").or_else(|| rest.strip_suffix(':').map(|t| (t, ""))) {
        if !token.is_empty() && !token.contains(char::is_whitespace) {
            match token.split_once('[') {
                Some((id, pid)) if pid.ends_with(']') => {
                    line.identifier = Some(id.into());
                    line.pid = Some(pid.trim_end_matches(']').into());
                }
                _ => line.identifier = Some(token.into()),
            }
            line.message = msg.into();
            return;
        }
    }
    line.message = rest.into();
}

/// The host, `facility.level` where BusyBox writes one, and the tag, after the time.
fn after_time(rest: &str, line: &mut Line) {
    let mut words = rest.splitn(3, ' ');
    let (a, b) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
    let tail = words.next().unwrap_or("");
    if let Some(p) = facility_level(a) {
        line.priority = Some(p);
        return tag(&rest[a.len()..], line);
    }
    if a.ends_with(':') || a.contains('[') {
        return tag(rest, line);
    }
    line.host = Some(a.into());
    if let Some(p) = facility_level(b) {
        line.priority = Some(p);
        return tag(tail, line);
    }
    tag(&rest[a.len()..], line)
}

/// A line as syslog daemons write it: RFC 5424; RFC 3164 with or without `<PRI>`; the traditional
/// format of rsyslog and sysklogd, or with RFC 3339 times; BusyBox's, with `facility.level`. A line none
/// of them reads is kept whole as the message.
pub fn parse_syslog(raw: &str, now: u64) -> Line {
    let mut line = Line::default();
    let mut rest = raw;
    if let Some(r) = raw.strip_prefix('<') {
        if let Some((pri, r)) = r.split_once('>') {
            if let Some(p) = num(pri).filter(|p| *p < 192) {
                line.priority = Some(((p >> 3) as u8, (p & 7) as u8));
                rest = r;
                // RFC 5424: version, time, host, app, procid, msgid, structured data, message.
                if let Some(r) = rest.strip_prefix("1 ") {
                    let mut w = r.splitn(6, ' ');
                    let nil = |x: &str| (x != "-").then(|| x.to_string());
                    line.time = w.next().and_then(rfc3339);
                    line.host = w.next().and_then(nil);
                    line.identifier = w.next().and_then(nil);
                    line.pid = w.next().and_then(nil);
                    let _msgid = w.next();
                    let sd = w.next().unwrap_or("");
                    line.message = if let Some(m) = sd.strip_prefix("- ") {
                        m.into()
                    } else if sd == "-" {
                        String::new()
                    } else {
                        sd.rfind("] ").map(|i| sd[i + 2..].to_string()).unwrap_or_default()
                    };
                    return line;
                }
            }
        }
    }
    if rest.len() > 15 {
        if let Some(t) = traditional(&rest[..15], now) {
            line.time = Some(t);
            after_time(&rest[16..], &mut line);
            return line;
        }
    }
    if let Some((t, r)) = rest.split_once(' ') {
        if let Some(t) = rfc3339(t) {
            line.time = Some(t);
            after_time(r, &mut line);
            return line;
        }
    }
    line.message = raw.into();
    line
}

/// A line of a file as an entry, its cursor naming where it is.
pub fn file_entry(raw: &str, path: &Path, inode: u64, offset: u64, now: u64) -> (Entry, bool) {
    let l = parse_syslog(raw, now);
    let mut e = Map::new();
    e.insert("__CURSOR".into(), s(format!("file:{}:{inode}:{offset}", path.display())));
    e.insert("__SEQNUM".into(), Value::Null);
    if let Some(t) = l.time {
        e.insert("__REALTIME_TIMESTAMP".into(), s(t.to_string()));
    }
    e.insert("_TRANSPORT".into(), s("syslog"));
    if let Some((f, p)) = l.priority {
        e.insert("PRIORITY".into(), s(p.to_string()));
        e.insert("SYSLOG_FACILITY".into(), s(f.to_string()));
    }
    if let Some(h) = l.host {
        e.insert("_HOSTNAME".into(), s(h));
    }
    if let Some(i) = l.identifier {
        e.insert("SYSLOG_IDENTIFIER".into(), s(i));
    }
    if let Some(p) = l.pid {
        e.insert("_PID".into(), s(p));
    }
    e.insert("MESSAGE".into(), s(l.message));
    (e, l.priority.is_some())
}

fn size(e: &Entry) -> usize {
    serde_json::to_string(e).map(|s| s.len() + 1).unwrap_or(0)
}

fn time(e: &Entry) -> Option<u64> {
    text(e, "__REALTIME_TIMESTAMP")?.parse().ok()
}

/// What the Plugin holds: the entries in the order they were written, and who follows them.
struct Store {
    entries: VecDeque<Entry>,
    bytes: usize,
    held: usize,
    /// The `__SEQNUM` the next entry is given.
    next: u64,
    cursors: HashMap<String, u64>,
    followers: Vec<mpsc::UnboundedSender<Entry>>,
    /// The files a line was read from that carries no priority.
    unprioritized: Vec<String>,
}

impl Store {
    fn new(held: usize) -> Store {
        Store { entries: VecDeque::new(), bytes: 0, held, next: 1, cursors: HashMap::new(), followers: vec![], unprioritized: vec![] }
    }

    fn push(&mut self, mut e: Entry) {
        let seq = self.next;
        self.next += 1;
        e.insert("__SEQNUM".into(), s(seq.to_string()));
        if let Some(c) = cursor(&e) {
            self.cursors.insert(c.to_string(), seq);
        }
        self.bytes += size(&e);
        self.followers.retain(|f| f.send(e.clone()).is_ok());
        self.entries.push_back(e);
        while self.bytes > self.held && self.entries.len() > 1 {
            if let Some(old) = self.entries.pop_front() {
                self.bytes -= size(&old);
                if let Some(c) = cursor(&old) {
                    self.cursors.remove(c);
                }
            }
        }
    }

    fn index_of(&self, c: &str) -> Result<usize, JournalError> {
        let first = self.next - self.entries.len() as u64;
        self.cursors.get(c).map(|s| (s - first) as usize).ok_or_else(|| {
            JournalError::NotFound(format!("no entry held has the cursor {c}: it is no cursor of these files, or older than what is held"))
        })
    }
}

fn matches(q: &Query, e: &Entry) -> bool {
    if q.kernel && text(e, "_TRANSPORT").as_deref() != Some("kernel") {
        return false;
    }
    if !q.identifiers.is_empty() && !text(e, "SYSLOG_IDENTIFIER").is_some_and(|i| q.identifiers.contains(&i)) {
        return false;
    }
    if let Some(max) = q.max_priority {
        if priority(e).is_none_or(|p| p > max) {
            return false;
        }
    }
    if q.since.is_some() || q.until.is_some() {
        let Some(t) = time(e) else { return false };
        if q.since.is_some_and(|s| t < s) || q.until.is_some_and(|u| t > u) {
            return false;
        }
    }
    if let Some(g) = &q.grep {
        if !text(e, "MESSAGE").is_some_and(|m| m.to_lowercase().contains(&g.to_lowercase())) {
            return false;
        }
    }
    true
}

/// A file followed: where it is read up to, and the part of a line not yet ended.
struct Tail {
    path: PathBuf,
    file: Option<File>,
    inode: u64,
    offset: u64,
    partial: Vec<u8>,
}

impl Tail {
    fn open(path: &Path) -> Tail {
        let file = File::open(path).ok();
        let inode = file.as_ref().and_then(|f| f.metadata().ok()).map(|m| m.ino()).unwrap_or(0);
        Tail { path: path.into(), file, inode, offset: 0, partial: vec![] }
    }

    /// The lines ended since the last read, each with where it starts.
    fn read_new(&mut self, end: bool) -> Vec<(String, u64)> {
        let Some(f) = self.file.as_mut() else { return vec![] };
        let mut buf = Vec::new();
        if f.seek(SeekFrom::Start(self.offset)).is_err() || f.read_to_end(&mut buf).is_err() {
            return vec![];
        }
        let base = self.offset - self.partial.len() as u64;
        self.offset += buf.len() as u64;
        let mut data = std::mem::take(&mut self.partial);
        data.extend_from_slice(&buf);
        let mut out = vec![];
        let mut start = 0;
        for (i, b) in data.iter().enumerate() {
            if *b == b'\n' {
                let l = String::from_utf8_lossy(&data[start..i]).trim_end_matches('\r').to_string();
                if !l.is_empty() {
                    out.push((l, base + start as u64));
                }
                start = i + 1;
            }
        }
        if end && start < data.len() {
            out.push((String::from_utf8_lossy(&data[start..]).into_owned(), base + start as u64));
        } else {
            self.partial = data[start..].to_vec();
        }
        out
    }

    /// What was written since the last look, across a rotation or a truncation.
    fn check(&mut self) -> Vec<(String, u64, PathBuf, u64)> {
        let mut out: Vec<(String, u64, PathBuf, u64)> = vec![];
        let (path, inode) = (self.path.clone(), self.inode);
        out.extend(self.read_new(false).into_iter().map(|(l, o)| (l, o, path.clone(), inode)));
        match std::fs::metadata(&self.path) {
            Ok(m) if self.file.is_none() || m.ino() != self.inode => {
                // Renamed and created again: what the old file still held is read to its end first.
                out.extend(self.read_new(true).into_iter().map(|(l, o)| (l, o, path.clone(), inode)));
                *self = Tail::open(&self.path);
                let inode = self.inode;
                out.extend(self.read_new(false).into_iter().map(|(l, o)| (l, o, path.clone(), inode)));
            }
            Ok(m) if m.len() < self.offset => {
                self.offset = 0;
                self.partial.clear();
                out.extend(self.read_new(false).into_iter().map(|(l, o)| (l, o, path.clone(), inode)));
            }
            _ => {}
        }
        out
    }
}

/// Where the Plugin reads, and how much it holds.
#[derive(Debug, Clone)]
pub struct Options {
    /// `None`: the kernel's ring is not read.
    pub kmsg: Option<PathBuf>,
    pub files: Vec<PathBuf>,
    pub held: usize,
}

impl Options {
    /// The host's: `/dev/kmsg`, and the files named or, where none is, the default ones present; `kern.log`
    /// holds what `/dev/kmsg` does, so it is left unless named or the ring cannot be read.
    pub fn host(named: Vec<PathBuf>) -> Options {
        let files = if named.is_empty() {
            let ring = File::open(KMSG).is_ok();
            DEFAULT_FILES
                .iter()
                .filter(|f| !(ring && f.ends_with("kern.log")))
                .map(PathBuf::from)
                .filter(|p| p.is_file())
                .collect()
        } else {
            named
        };
        Options { kmsg: Some(KMSG.into()), files, held: HELD_BYTES }
    }
}

pub struct Files {
    store: Arc<Mutex<Store>>,
    opts: Options,
    /// Whether the kernel's ring is read, or why not.
    ring: Result<(), String>,
    notes: Vec<String>,
}

fn open_kmsg(path: &Path) -> std::io::Result<File> {
    std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK).open(path)
}

/// Reads records until the ring has none left; with `blocking`, until it fails.
fn read_kmsg(f: &mut File, boot: u64, mut each: impl FnMut(Entry) -> bool) {
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        match f.read(&mut buf) {
            Ok(0) => return,
            Ok(n) => {
                if let Some(e) = parse_kmsg(&buf[..n], boot) {
                    if !each(e) {
                        return;
                    }
                }
            }
            // Records overwritten before they were read: the next one is read.
            Err(e) if e.raw_os_error() == Some(libc::EPIPE) => continue,
            Err(e) if e.raw_os_error() == Some(libc::EINTR) => continue,
            Err(_) => return,
        }
    }
}

impl Files {
    /// Reads what is there and starts following it.
    pub async fn start(opts: Options) -> Result<Arc<Files>, JournalError> {
        let mut notes = vec![];
        let mut kmsg = None;
        let ring = match &opts.kmsg {
            None => Err("not asked for".to_string()),
            Some(p) => match open_kmsg(p) {
                Ok(f) => {
                    kmsg = Some(f);
                    Ok(())
                }
                Err(e) if matches!(e.raw_os_error(), Some(libc::EPERM) | Some(libc::EACCES)) => Err(format!(
                    "{} cannot be read: {e}; kernel.dmesg_restrict keeps it to an account with CAP_SYSLOG",
                    p.display()
                )),
                Err(e) => Err(format!("{} cannot be read: {e}", p.display())),
            },
        };
        let files: Vec<PathBuf> = opts.files.clone();
        let present: Vec<&PathBuf> = files.iter().filter(|f| f.is_file()).collect();
        if kmsg.is_none() && present.is_empty() {
            return Err(JournalError::Unavailable(format!(
                "no journalctl, {}, and no file to read among {}",
                ring.as_ref().err().cloned().unwrap_or_default(),
                files.iter().map(|f| f.display().to_string()).collect::<Vec<_>>().join(", ")
            )));
        }
        if present.is_empty() && LOGREAD.iter().any(|p| Path::new(p).is_file()) {
            notes.push("BusyBox's circular buffer, read by logread, is not read by this version: only the kernel's ring is".into());
        }
        let store = Arc::new(Mutex::new(Store::new(opts.held)));
        let now = now_us();
        let boot = boot_us();

        // The directories are watched before anything is read, so that nothing written meanwhile is missed.
        let inotify = inotify::Inotify::init().map_err(|e| JournalError::Failed(format!("inotify: {e}")))?;
        let mut dirs = HashSet::new();
        for f in &files {
            if let Some(d) = f.parent() {
                if dirs.insert(d.to_path_buf()) {
                    use inotify::WatchMask as W;
                    if let Err(e) = inotify.watches().add(d, W::MODIFY | W::CREATE | W::MOVED_TO | W::MOVED_FROM | W::DELETE | W::CLOSE_WRITE) {
                        notes.push(format!("{} cannot be watched: {e}", d.display()));
                    }
                }
            }
        }

        // What is there now: the ring, and each file after its rotated `.1`, in the order of their times.
        let mut first: Vec<(Option<u64>, Entry)> = vec![];
        if let Some(f) = kmsg.as_mut() {
            read_kmsg(f, boot, |e| {
                first.push((time(&e), e));
                true
            });
        }
        let mut tails = vec![];
        let mut unprioritized = vec![];
        for path in &files {
            let rotated = PathBuf::from(format!("{}.1", path.display()));
            for (p, keep) in [(rotated, false), (path.clone(), true)] {
                let mut t = Tail::open(&p);
                let mut last = None;
                let mut plain = false;
                for (l, o) in t.read_new(!keep) {
                    let (e, has) = file_entry(&l, &p, t.inode, o, now);
                    plain |= !has;
                    last = time(&e).or(last);
                    first.push((last, e));
                }
                if plain && !unprioritized.contains(&path.display().to_string()) {
                    unprioritized.push(path.display().to_string());
                }
                if keep {
                    tails.push(t);
                }
            }
        }
        first.sort_by_key(|(t, _)| t.unwrap_or(0));
        {
            let mut s = store.lock().unwrap();
            s.unprioritized = unprioritized;
            for (_, e) in first {
                s.push(e);
            }
        }

        // The ring from now on: a blocking read, on a thread of its own.
        if let Some(mut f) = kmsg {
            // SAFETY: fcntl on a descriptor we own, taking O_NONBLOCK away.
            unsafe {
                let fl = libc::fcntl(f.as_raw_fd(), libc::F_GETFL);
                libc::fcntl(f.as_raw_fd(), libc::F_SETFL, fl & !libc::O_NONBLOCK);
            }
            let store = store.clone();
            std::thread::spawn(move || {
                read_kmsg(&mut f, boot, |e| {
                    store.lock().unwrap().push(e);
                    true
                });
                eprintln!("logs: the kernel's ring can no longer be read");
            });
        }

        // The files from now on, as inotify says they changed.
        {
            let store = store.clone();
            let names: HashSet<std::ffi::OsString> = files.iter().filter_map(|f| f.file_name().map(|n| n.to_os_string())).collect();
            let mut events = inotify.into_event_stream([0u8; 4096]).map_err(|e| JournalError::Failed(format!("inotify: {e}")))?;
            let mut tails = tails;
            let catch_up = move |tails: &mut Vec<Tail>, store: &Mutex<Store>| {
                let now = now_us();
                for t in tails.iter_mut() {
                    for (l, o, p, ino) in t.check() {
                        let (e, has) = file_entry(&l, &p, ino, o, now);
                        let mut s = store.lock().unwrap();
                        let shown = t.path.display().to_string();
                        if !has && !s.unprioritized.contains(&shown) {
                            s.unprioritized.push(shown);
                        }
                        s.push(e);
                    }
                }
            };
            catch_up(&mut tails, &store);
            tokio::spawn(async move {
                use futures_util::StreamExt;
                while let Some(ev) = events.next().await {
                    let Ok(ev) = ev else { continue };
                    if ev.name.as_ref().is_some_and(|n| names.contains(n)) {
                        catch_up(&mut tails, &store);
                    }
                }
                eprintln!("logs: the files can no longer be followed");
            });
        }
        Ok(Arc::new(Files { store, opts, ring, notes }))
    }

    pub fn describe(&self) -> String {
        let mut what = vec![];
        if self.ring.is_ok() {
            what.push("the kernel's ring".to_string());
        }
        what.extend(self.opts.files.iter().filter(|f| f.is_file()).map(|f| f.display().to_string()));
        format!("no journal: reads {}", what.join(", "))
    }
}

#[async_trait]
impl Journal for Files {
    async fn page(&self, q: &Query) -> Result<Page, JournalError> {
        if q.scope == Scope::User {
            return Err(JournalError::Unsupported("the user scope cannot be applied: the files keep no account's own journal".into()));
        }
        if !q.units.is_empty() {
            return Err(JournalError::Unsupported("a unit cannot be applied: units are systemd's, and the files name none".into()));
        }
        if q.boot != Boot::All {
            return Err(JournalError::Unsupported("a boot other than all cannot be applied: the files do not say which boot wrote a line".into()));
        }
        let s = self.store.lock().unwrap();
        if q.max_priority.is_some() && !q.kernel && !s.unprioritized.is_empty() {
            return Err(JournalError::Unsupported(format!(
                "a priority cannot be applied: the lines of {} carry none, and keeping or dropping them would be a guess",
                s.unprioritized.join(", ")
            )));
        }
        let n = s.entries.len();
        let take = q.limit + 1;
        let (mut out, newer): (Vec<Entry>, bool) = match &q.position {
            Position::Newest => ((0..n).rev().map(|i| &s.entries[i]).filter(|e| matches(q, e)).take(take).cloned().collect(), false),
            Position::Before(c) => {
                let i = s.index_of(c)?;
                ((0..i).rev().map(|i| &s.entries[i]).filter(|e| matches(q, e)).take(take).cloned().collect(), false)
            }
            Position::After(c) => {
                let i = s.index_of(c)?;
                ((i + 1..n).map(|i| &s.entries[i]).filter(|e| matches(q, e)).take(take).cloned().collect(), true)
            }
        };
        let more = out.len() > q.limit;
        out.truncate(q.limit);
        if !newer {
            out.reverse();
        }
        Ok(Page { entries: out, more })
    }

    async fn units(&self, _scope: Scope) -> Result<Vec<String>, JournalError> {
        Err(JournalError::Unsupported("units are systemd's: the files name none".into()))
    }

    async fn boots(&self) -> Result<Vec<Value>, JournalError> {
        Err(JournalError::Unsupported("the files do not say which boot wrote a line".into()))
    }

    async fn status(&self) -> Result<Status, JournalError> {
        let s = self.store.lock().unwrap();
        let mut sources = vec![];
        if self.ring.is_ok() {
            sources.push(self.opts.kmsg.as_ref().map(|p| p.display().to_string()).unwrap_or_default());
        }
        sources.extend(self.opts.files.iter().filter(|f| f.is_file()).map(|f| f.display().to_string()));
        let mut notes = self.notes.clone();
        if let Err(why) = &self.ring {
            notes.push(format!("the kernel's ring is not read: {why}"));
        }
        for f in self.opts.files.iter().filter(|f| !f.is_file()) {
            notes.push(format!("{} is not there", f.display()));
        }
        if !s.unprioritized.is_empty() {
            notes.push(format!("the lines of {} carry no priority: a priority filter is unsupported", s.unprioritized.join(", ")));
        }
        notes.push(format!(
            "{} entries held, from __SEQNUM {}, {} KiB of {} KiB at most",
            s.entries.len(),
            s.next - s.entries.len() as u64,
            s.bytes / 1024,
            s.held / 1024
        ));
        Ok(Status {
            journalctl: String::new(),
            version: format!("logs {} (files)", env!("CARGO_PKG_VERSION")),
            newest: s.entries.back().cloned(),
            source: "files".into(),
            sources,
            filters: FILTERS.iter().map(|f| f.to_string()).collect(),
            notes,
        })
    }

    async fn permissions(&self) -> Vec<Permission> {
        let mut out = vec![];
        if let Some(k) = &self.opts.kmsg {
            out.push(match &self.ring {
                Ok(()) => Permission { action: "read the kernel's ring".into(), result: "yes".into(), how: format!("opened {}", k.display()) },
                Err(why) => Permission { action: "read the kernel's ring".into(), result: "no".into(), how: why.clone() },
            });
        }
        for f in &self.opts.files {
            let (result, how) = match File::open(f) {
                Ok(_) => ("yes", format!("opened {}", f.display())),
                Err(e) => ("no", format!("{} cannot be opened: {e}", f.display())),
            };
            out.push(Permission { action: format!("read {}", f.display()), result: result.into(), how });
        }
        out
    }

    async fn follow(&self, f: Follow) -> Result<mpsc::Receiver<Entry>, JournalError> {
        let (utx, mut urx) = mpsc::unbounded_channel();
        let backlog: Vec<Entry> = {
            let mut s = self.store.lock().unwrap();
            let b = match f.start {
                Start::Now => vec![],
                Start::Since(us) => s.entries.iter().filter(|e| time(e).is_some_and(|t| t >= us)).cloned().collect(),
            };
            s.followers.push(utx);
            b
        };
        let keep = move |e: &Entry| f.max_priority.is_none_or(|max| priority(e).is_some_and(|p| p <= max));
        let (tx, rx) = mpsc::channel(1024);
        tokio::spawn(async move {
            for e in backlog.into_iter().filter(|e| keep(e)) {
                if tx.send(e).await.is_err() {
                    return;
                }
            }
            while let Some(e) = urx.recv().await {
                if keep(&e) && tx.send(e).await.is_err() {
                    return;
                }
            }
        });
        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::seqnum;
    use std::io::Write;
    use std::time::Duration;

    #[test]
    fn a_kernel_record_keeps_the_journals_fields() {
        let e = parse_kmsg(b"30,1234,5000000,-;usb 1-1: new device\\x0a\n SUBSYSTEM=usb\n DEVICE=c189:1\n", 1_000_000_000_000_000).unwrap();
        assert_eq!(e["__CURSOR"], "kmsg:1234");
        assert_eq!(e["__REALTIME_TIMESTAMP"], "1000000005000000");
        assert_eq!((e["PRIORITY"].as_str(), e["SYSLOG_FACILITY"].as_str()), (Some("6"), Some("3")));
        assert_eq!(e["_TRANSPORT"], "kernel");
        assert_eq!(e["MESSAGE"], "usb 1-1: new device\n");
        assert_eq!((e["_KERNEL_SUBSYSTEM"].as_str(), e["_KERNEL_DEVICE"].as_str()), (Some("usb"), Some("c189:1")));
        assert!(parse_kmsg(b"garbage", 0).is_none());
    }

    #[test]
    fn the_lines_of_each_daemon_are_read() {
        let now = rfc3339("2026-12-10T12:00:00Z").unwrap();
        // BusyBox: facility.level after the host.
        let l = parse_syslog("Dec 10 11:59:58 board daemon.err dropbear[812]: Exit before auth", now);
        assert_eq!((l.host.as_deref(), l.identifier.as_deref(), l.pid.as_deref()), (Some("board"), Some("dropbear"), Some("812")));
        assert_eq!((l.priority, l.message.as_str()), (Some((3, 3)), "Exit before auth"));
        assert!(l.time.is_some());
        // rsyslog, traditional: no priority.
        let l = parse_syslog("Dec  9 08:00:01 host CRON[42]: (root) CMD (true)", now);
        assert_eq!((l.identifier.as_deref(), l.priority, l.message.as_str()), (Some("CRON"), None, "(root) CMD (true)"));
        // rsyslog with RFC 3339 times.
        let l = parse_syslog("2026-12-10T11:00:00.250000+01:00 host kernel: [ 1.0] hello", now);
        assert_eq!(l.time, Some(rfc3339("2026-12-10T10:00:00.25Z").unwrap()));
        assert_eq!((l.identifier.as_deref(), l.message.as_str()), (Some("kernel"), "[ 1.0] hello"));
        // RFC 5424.
        let l = parse_syslog("<34>1 2026-12-10T10:00:00Z host su 77 ID47 - 'su root' failed", now);
        assert_eq!((l.priority, l.identifier.as_deref(), l.pid.as_deref()), (Some((4, 2)), Some("su"), Some("77")));
        assert_eq!(l.message, "'su root' failed");
        // A line none of them reads is kept whole.
        let l = parse_syslog("[2026-12-10T10:00:00+0100] [ALPM] upgraded", now);
        assert_eq!((l.time, l.message.as_str()), (None, "[2026-12-10T10:00:00+0100] [ALPM] upgraded"));
        assert_eq!(rfc3339("1970-01-01T00:00:01Z"), Some(1_000_000));
    }

    #[test]
    fn a_time_without_a_year_is_not_in_the_future() {
        let now = rfc3339("2026-01-02T12:00:00Z").unwrap();
        let t = traditional("Dec 31 12:00:00", now).unwrap();
        assert!(t < now && now - t < 3 * 86_400_000_000, "last year's December");
    }

    fn opts(dir: &Path, files: &[&str]) -> Options {
        Options { kmsg: None, files: files.iter().map(|f| dir.join(f)).collect(), held: HELD_BYTES }
    }

    fn append(p: &Path, s: &str) {
        std::fs::OpenOptions::new().create(true).append(true).open(p).unwrap().write_all(s.as_bytes()).unwrap();
    }

    async fn next(rx: &mut mpsc::Receiver<Entry>) -> Entry {
        tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect("an entry within 5 s").unwrap()
    }

    #[tokio::test]
    async fn the_files_are_one_log_numbered_once_and_followed_across_a_rotation() {
        let d = tempfile::tempdir().unwrap();
        let m = d.path().join("messages");
        std::fs::write(d.path().join("messages.1"), "Dec 10 10:00:00 b user.info a: one\n").unwrap();
        std::fs::write(&m, "Dec 10 10:00:01 b user.info a: two\nDec 10 10:00:02 b user.err a: three\n").unwrap();
        let f = Files::start(opts(d.path(), &["messages"])).await.unwrap();
        let page = f.page(&Query { limit: 10, ..Default::default() }).await.unwrap();
        let said: Vec<_> = page.entries.iter().map(|e| (seqnum(e).unwrap(), text(e, "MESSAGE").unwrap())).collect();
        assert_eq!(said, [(1, "one".into()), (2, "two".into()), (3, "three".into())]);
        assert!(!page.more);

        let mut rx = f.follow(Follow { start: Start::Now, max_priority: None }).await.unwrap();
        append(&m, "Dec 10 10:00:03 b user.info a: four\n");
        let e = next(&mut rx).await;
        assert_eq!((seqnum(&e), text(&e, "MESSAGE").as_deref()), (Some(4), Some("four")));
        // Rotated: renamed, the old file written once more, and a new one created.
        std::fs::rename(&m, d.path().join("messages.1")).unwrap();
        append(&d.path().join("messages.1"), "Dec 10 10:00:04 b user.info a: five\n");
        append(&m, "Dec 10 10:00:05 b user.info a: six\n");
        let got: Vec<_> = [next(&mut rx).await, next(&mut rx).await].iter().map(|e| text(e, "MESSAGE").unwrap()).collect();
        assert_eq!(got, ["five", "six"]);
        // The page agrees with the stream on each __SEQNUM.
        let page = f.page(&Query { limit: 2, ..Default::default() }).await.unwrap();
        assert_eq!(page.entries.iter().filter_map(seqnum).collect::<Vec<_>>(), [5, 6]);
        assert!(page.more);
        let older = f.page(&Query { limit: 10, position: Position::Before(cursor(&page.entries[0]).unwrap().into()), ..Default::default() }).await.unwrap();
        assert_eq!(older.entries.iter().filter_map(seqnum).collect::<Vec<_>>(), [1, 2, 3, 4]);
        let newer = f.page(&Query { limit: 1, position: Position::After(cursor(&older.entries[0]).unwrap().into()), ..Default::default() }).await.unwrap();
        assert_eq!((newer.entries.iter().filter_map(seqnum).collect::<Vec<_>>(), newer.more), (vec![2], true));
    }

    #[tokio::test]
    async fn a_truncated_file_is_read_again_from_its_start_and_a_line_is_read_once_ended() {
        let d = tempfile::tempdir().unwrap();
        let m = d.path().join("syslog");
        std::fs::write(&m, "Dec 10 10:00:00 b user.info a: one\nDec 10 10:00:01 b user.info a: tw").unwrap();
        let f = Files::start(opts(d.path(), &["syslog"])).await.unwrap();
        let mut rx = f.follow(Follow { start: Start::Now, max_priority: None }).await.unwrap();
        append(&m, "o\n");
        assert_eq!(text(&next(&mut rx).await, "MESSAGE").unwrap(), "two");
        std::fs::write(&m, "").unwrap();
        append(&m, "Dec 10 10:00:02 b user.info a: three\n");
        assert_eq!(text(&next(&mut rx).await, "MESSAGE").unwrap(), "three");
    }

    #[tokio::test]
    async fn what_the_files_cannot_apply_is_unsupported_and_the_rest_applies() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("bb"), "Dec 10 10:00:00 b daemon.err sshd[1]: bad\nDec 10 10:00:01 b daemon.info cron: ok\n").unwrap();
        std::fs::write(d.path().join("rs"), "Dec 10 10:00:02 host sshd[2]: Accepted\n").unwrap();
        let f = Files::start(opts(d.path(), &["bb"])).await.unwrap();
        let q = |q: Query| Query { limit: 10, ..q };
        let msgs = |p: Page| p.entries.iter().map(|e| text(e, "MESSAGE").unwrap()).collect::<Vec<_>>();
        assert_eq!(msgs(f.page(&q(Query { max_priority: Some(3), ..Default::default() })).await.unwrap()), ["bad"]);
        assert_eq!(msgs(f.page(&q(Query { identifiers: vec!["cron".into()], ..Default::default() })).await.unwrap()), ["ok"]);
        assert_eq!(msgs(f.page(&q(Query { grep: Some("BA".into()), ..Default::default() })).await.unwrap()), ["bad"]);
        for bad in [
            Query { units: vec!["x.service".into()], ..Default::default() },
            Query { boot: Boot::Current, ..Default::default() },
            Query { scope: Scope::User, ..Default::default() },
        ] {
            assert!(matches!(f.page(&q(bad)).await, Err(JournalError::Unsupported(_))));
        }
        assert!(matches!(f.units(Scope::All).await, Err(JournalError::Unsupported(_))));
        assert!(matches!(f.boots().await, Err(JournalError::Unsupported(_))));
        assert!(matches!(
            f.page(&q(Query { position: Position::Before("file:/nowhere:1:0".into()), ..Default::default() })).await,
            Err(JournalError::NotFound(_))
        ));

        // A file whose lines carry no priority: a priority filter is never a guess.
        let f = Files::start(opts(d.path(), &["bb", "rs"])).await.unwrap();
        match f.page(&q(Query { max_priority: Some(3), ..Default::default() })).await {
            Err(JournalError::Unsupported(m)) => assert!(m.contains("/rs"), "{m}"),
            other => panic!("{other:?}"),
        }
        let st = f.status().await.unwrap();
        assert_eq!(st.source, "files");
        assert!(st.notes.iter().any(|n| n.contains("carry no priority")), "{:?}", st.notes);
        // Critical entries are those of a known priority only.
        let mut rx = f.follow(Follow { start: Start::Since(0), max_priority: Some(3) }).await.unwrap();
        assert_eq!(text(&next(&mut rx).await, "MESSAGE").unwrap(), "bad");
        assert!(tokio::time::timeout(Duration::from_millis(200), rx.recv()).await.is_err());
    }

    #[tokio::test]
    async fn what_is_held_is_bounded_and_nothing_is_unavailable_until_nothing_is_there() {
        let d = tempfile::tempdir().unwrap();
        let m = d.path().join("messages");
        let lines: String = (0..200).map(|i| format!("Dec 10 10:00:00 b user.info a: line {i}\n")).collect();
        std::fs::write(&m, lines).unwrap();
        let f = Files::start(Options { held: 4096, ..opts(d.path(), &["messages"]) }).await.unwrap();
        let p = f.page(&Query { limit: 1000, ..Default::default() }).await.unwrap();
        assert!(p.entries.len() < 200 && !p.entries.is_empty());
        assert_eq!(text(p.entries.last().unwrap(), "MESSAGE").unwrap(), "line 199");
        assert_eq!(seqnum(p.entries.last().unwrap()), Some(200));
        assert!(matches!(Files::start(opts(d.path(), &["absent"])).await, Err(JournalError::Unavailable(_))));
    }
}
