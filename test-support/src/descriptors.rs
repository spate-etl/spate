//! The process's descriptor limit, for a test that needs more descriptors
//! than a shell starts with, or fewer so that it runs out. The limit belongs
//! to the process, so a test that changes it runs in a binary of its own.

use std::io;

/// The soft and hard descriptor limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limit {
    /// What the process may open now.
    pub soft: libc::rlim_t,
    /// The most the soft limit may be raised to.
    pub hard: libc::rlim_t,
}

/// Reads the process's descriptor limits.
///
/// # Errors
///
/// The `getrlimit` error.
pub fn limit() -> io::Result<Limit> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid, writable `rlimit`.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Limit {
        soft: limit.rlim_cur,
        hard: limit.rlim_max,
    })
}

/// Sets both descriptor limits. A process may lower its hard limit, and only
/// a privileged one may raise it again.
///
/// # Errors
///
/// The `setrlimit` error, as when `soft` is above `hard`.
pub fn set_limit(limit: Limit) -> io::Result<()> {
    let limit = libc::rlimit {
        rlim_cur: limit.soft,
        rlim_max: limit.hard,
    };
    // SAFETY: `limit` is a valid `rlimit`; the kernel refuses values it does
    // not allow.
    let rc = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Sets the soft descriptor limit, and keeps the hard one.
///
/// # Errors
///
/// The `getrlimit` or `setrlimit` error, as when `soft` is above the hard
/// limit.
pub fn set_soft_limit(soft: libc::rlim_t) -> io::Result<()> {
    let hard = limit()?.hard;
    set_limit(Limit { soft, hard })
}

/// Raises the soft descriptor limit to `wanted` when it is lower. A higher
/// soft limit stays as it is.
///
/// # Errors
///
/// When the hard limit is below `wanted`, with both figures, and the
/// `getrlimit` or `setrlimit` error.
pub fn raise_to(wanted: usize) -> io::Result<()> {
    let wanted = libc::rlim_t::try_from(wanted).map_err(io::Error::other)?;
    let now = limit()?;
    if now.hard < wanted {
        return Err(io::Error::other(format!(
            "{wanted} descriptors wanted, and the hard limit is {}",
            now.hard
        )));
    }
    if now.soft < wanted {
        set_limit(Limit {
            soft: wanted,
            hard: now.hard,
        })?;
    }
    Ok(())
}
