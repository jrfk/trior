use std::{collections::HashSet, io, os::fd::{AsRawFd, FromRawFd, OwnedFd}, time::Duration};

const MAX_DORMANT: usize = 1024;

struct Rearm {
    dormant: HashSet<i32>,
    // A raw fd can be replaced while an alias keeps its old watch alive.
    // Reserve capacity for those unreachable watches until the epoll fd resets.
    lost: usize,
}

pub(super) struct Kernel {
    fd: OwnedFd,
    rearm: Option<Rearm>,
}

impl Kernel {
    pub fn new() -> io::Result<Self> {
        let rearm = (std::env::var("TRIOR_REACTOR").as_deref() == Ok("epoll-oneshot"))
            .then(|| Rearm { dormant: HashSet::new(), lost: 0 });
        Ok(Self { fd: Self::open()?, rearm })
    }

    fn open() -> io::Result<OwnedFd> {
        let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if fd < 0 { return Err(io::Error::last_os_error()); }
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    pub fn retain_delivered(&mut self, fd: i32) -> bool {
        let Some(cache) = self.rearm.as_mut() else { return false };
        if cache.dormant.len() + cache.lost >= MAX_DORMANT { return false; }
        cache.dormant.insert(fd);
        true
    }

    pub fn reset_if_idle(&mut self) -> io::Result<()> {
        if let Some(cache) = &mut self.rearm {
            if cache.lost > 0 {
                self.fd = Self::open()?;
                cache.dormant.clear();
                cache.lost = 0;
            }
        }
        Ok(())
    }

    pub fn forget(&mut self, fd: i32) -> io::Result<()> {
        let Some(cache) = self.rearm.as_mut() else { return Ok(()) };
        if cache.dormant.remove(&fd) {
            if let Err(error) = Self::ctl(&self.fd, libc::EPOLL_CTL_DEL, fd, 0, 0) {
                cache.lost += 1;
                if !matches!(error.raw_os_error(), Some(libc::ENOENT | libc::EBADF)) {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn ctl(epoll: &OwnedFd, op: i32, fd: i32, events: u32, token: usize) -> io::Result<()> {
        let mut event = libc::epoll_event { events, u64: token as u64 };
        let rc = unsafe { libc::epoll_ctl(epoll.as_raw_fd(), op, fd, &mut event) };
        if rc < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
    }

    pub fn update(&mut self, fd: i32, old: u8, new: u8, token: usize) -> io::Result<()> {
        let mut flags = (if new & 1 != 0 { libc::EPOLLIN } else { 0 })
            | (if new & 2 != 0 { libc::EPOLLOUT } else { 0 });
        if self.rearm.is_some() { flags |= libc::EPOLLONESHOT; }
        let op = if new == 0 { libc::EPOLL_CTL_DEL }
            else if old == 0 { libc::EPOLL_CTL_ADD }
            else { libc::EPOLL_CTL_MOD };
        if old == 0 {
            if let Some(cache) = &mut self.rearm {
                if cache.dormant.remove(&fd) {
                    match Self::ctl(&self.fd, libc::EPOLL_CTL_MOD, fd, flags as u32, token) {
                        Ok(()) => return Ok(()),
                        Err(error) => {
                            cache.lost += 1;
                            if error.raw_os_error() != Some(libc::ENOENT) { return Err(error); }
                        }
                    }
                }
            }
        }
        match Self::ctl(&self.fd, op, fd, flags as u32, token) {
            Err(error) if new == 0 && matches!(error.raw_os_error(), Some(libc::ENOENT | libc::EBADF)) => Ok(()),
            // An alias may restore an old file description at its original fd.
            Err(error) if op == libc::EPOLL_CTL_ADD && self.rearm.is_some()
                && error.raw_os_error() == Some(libc::EEXIST) =>
                    Self::ctl(&self.fd, libc::EPOLL_CTL_MOD, fd, flags as u32, token),
            result => result,
        }
    }

    pub fn wait(&mut self, timeout: Option<Duration>) -> io::Result<Vec<(usize, u8)>> {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 256];
        let millis = timeout.map_or(-1, |d| d.as_nanos().div_ceil(1_000_000).min(i32::MAX as u128) as i32);
        let count = unsafe { libc::epoll_wait(self.fd.as_raw_fd(), events.as_mut_ptr(), events.len() as i32, millis) };
        if count < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted { return Ok(Vec::new()); }
            return Err(error);
        }
        Ok(events[..count as usize].iter().map(|event| {
            let flags = event.events as i32;
            let mask = if flags & (libc::EPOLLERR | libc::EPOLLHUP) != 0 { 3 }
                else { u8::from(flags & libc::EPOLLIN != 0) | (u8::from(flags & libc::EPOLLOUT != 0) << 1) };
            (event.u64 as usize, mask)
        }).collect())
    }
}
