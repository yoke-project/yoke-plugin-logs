//! The systemd journal as a Yoke Plugin: pages of entries, the journal followed as it is written, and the
//! most urgent entries reported.
//!
//! `backend` reads the journal through journalctl and knows nothing of Yoke; `files` reads the kernel's ring
//! and the files under `/var/log` on a host with no journal, behind the same trait; `plugin` is the Plugin
//! around them.

pub mod backend;
pub mod files;
pub mod plugin;
