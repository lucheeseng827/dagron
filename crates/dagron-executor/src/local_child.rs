//! A local task's process, stopped as a container is stopped: its process
//! group is asked first (SIGTERM), killed once the task's grace is out
//! (SIGKILL), and seen gone, the whole group, before anyone says the work is
//! gone.
//!
//! **Why reaped, and not only killed.** A child the engine has killed is
//! still in the process table, a zombie with the engine for its parent, until
//! the engine waits for it. Dropping a `tokio::process::Child` with
//! `kill_on_drop` sends the kill and hands the reaping to tokio's orphan
//! queue, which does it at some later SIGCHLD. A cancelled run read
//! `cancelled` while its process was still listed. Here the stop waits for
//! the child itself ([`tokio::process::Child::wait`], which SIGCHLD wakes),
//! and only a child that has been reaped is called stopped.
//!
//! **Why a process group, and why the whole group is waited for.** A task is
//! a command, and most often a shell that starts others. Told to stop, the
//! shell alone would leave what it started running. Each task's process
//! leads a group of its own, and every signal of a stop goes to the group.
//! The leader is unreaped while the group is signalled, so the group's id is
//! still its own, and the signal reaches the task's processes and nobody
//! else's. The SIGKILL sent once the leader is reaped, which takes what it
//! left behind, is sent at once: Linux does not give a pid out again while it
//! is still a live group's id, and gives out a free one again only once the
//! pid counter has gone round. A SIGKILL is delivered, not seen through, so
//! the stop then sees the group empty ([`group_gone`]) before it says the
//! work is gone: no member left (`kill(-pgid, 0)` answers ESRCH), or, on
//! Linux, none left that is not a zombie. Those members are not the engine's
//! children, so no SIGCHLD tells of them, and nothing else the kernel offers
//! tells of a group's end without making the engine a subreaper of every
//! process its tasks ever leave; the look is a short, bounded one, taken
//! only once SIGKILL is sent, which ends the members in milliseconds.
//!
//! **On Windows**, a task has no process group and no polite signal: each
//! task's process is put in a Job Object, which takes every process it
//! starts. A stop terminates the job, reaps the process, and sees the job's
//! count of live processes at zero. The job is closed with the task, and
//! kills what is left in it then (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`).
//!
//! **Bounded.** A process that will not die (one in uninterruptible sleep on
//! a dead mount) is waited for [`KILL_WAIT`] past its SIGKILL. Then the stop
//! says it could not see the process go, and the caller reports that, not a
//! stop; the child is waited for in the background from there, and reaped
//! whenever it does go.

use std::process::ExitStatus;
use std::time::Duration;

use tokio::process::{Child, Command};

/// How long a child that was sent SIGKILL, and then its group, is waited for
/// before the stop says it did not see it go. A process the kernel can kill
/// is gone in milliseconds; one it cannot is not gone in any time worth
/// waiting for.
pub(crate) const KILL_WAIT: Duration = Duration::from_secs(crate::executor::STOP_CONFIRM_SECS);

/// A task's process, leading its own process group (or, on Windows, in a Job
/// Object of its own), and whether it has been reaped. Dropped unreaped (its
/// execution dropped: the worker stopped waiting, or the engine's runtime is
/// going), the whole group is killed; `kill_on_drop` kills the leader too,
/// and tokio reaps it.
pub(crate) struct TaskChild {
    child: Child,
    /// The group's id, which is the leader's pid. `None` where the pid could
    /// not be had.
    group: Option<i32>,
    reaped: bool,
    #[cfg(windows)]
    job: Option<job::Job>,
    /// What a test asked of this child ([`Testing`]).
    #[cfg(test)]
    testing: Testing,
}

/// Start `cmd` as a task's process: as the leader of a new process group,
/// reading nothing (a process outside the terminal's foreground group that
/// read the terminal would be stopped by SIGTTIN), and killed should its
/// handle be dropped.
pub(crate) fn spawn(mut cmd: Command) -> std::io::Result<TaskChild> {
    cmd.stdin(std::process::Stdio::null()).kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(test)]
    let testing = Testing::of(&cmd);
    let child = cmd.spawn()?;
    let group = child.id().and_then(|pid| i32::try_from(pid).ok());
    // Put in its job before it has done much: what it starts from here is
    // the job's too. What it started in the moment before is not, and is
    // said of nowhere; a task's first instruction is not a spawn.
    #[cfg(windows)]
    let job = job::Job::holding(&child);
    Ok(TaskChild {
        child,
        group,
        reaped: false,
        #[cfg(windows)]
        job,
        #[cfg(test)]
        testing,
    })
}

impl TaskChild {
    pub(crate) fn child_mut(&mut self) -> &mut Child {
        &mut self.child
    }

    /// The leader's pid, for what is said of it.
    pub(crate) fn pid(&self) -> Option<i32> {
        self.group
    }

    /// Wait for the task's process to end by itself, and reap it.
    pub(crate) async fn wait(&mut self) -> std::io::Result<ExitStatus> {
        let status = self.child.wait().await?;
        self.reaped = true;
        Ok(status)
    }

    /// How long past SIGKILL a stop waits ([`KILL_WAIT`], or a test's).
    fn kill_wait(&self) -> Duration {
        #[cfg(test)]
        if let Some(wait) = self.testing.kill_wait {
            return wait;
        }
        KILL_WAIT
    }

    /// [`Self::stop_or_cut`] with nothing to cut its grace.
    #[cfg(test)]
    pub(crate) async fn stop(&mut self, grace: Duration) -> Result<(), String> {
        self.stop_or_cut(grace, std::future::pending()).await
    }

    /// Stop the task's processes, and see them gone: SIGTERM to the group,
    /// `grace` for the leader to end, then SIGKILL to the group, the leader
    /// reaped and the group seen empty, within [`KILL_WAIT`]. `Ok` once all
    /// of that is so. `Err` says what was not seen to go. The grace ends
    /// early, with the SIGKILL, where `cut` resolves first: a stop asked
    /// within a budget after this one began
    /// ([`crate::executor::Stop::cut_short`]).
    pub(crate) async fn stop_or_cut(
        &mut self,
        grace: Duration,
        cut: impl std::future::Future<Output = ()>,
    ) -> Result<(), String> {
        if self.reaped {
            return Ok(());
        }
        let pid = self.group.map_or_else(|| "?".to_string(), |p| p.to_string());
        self.signal(Signal::Term);
        // Where there is no group to signal: the process itself, at once.
        #[cfg(not(unix))]
        let _ = self.child.start_kill();
        // `None`: the grace ran out, or was cut.
        let waited = tokio::select! {
            waited = tokio::time::timeout(grace, self.child.wait()) => waited.ok(),
            _ = cut => {
                tracing::info!(
                    pid = %pid,
                    "the task's grace was cut short by a stop asked within a budget"
                );
                None
            }
        };
        let ended = match waited {
            Some(Ok(_)) => {
                self.reaped = true;
                true
            }
            Some(Err(e)) => {
                // Nothing more can be known of the leader here; what it
                // started is killed all the same, and the stop is said not to
                // be seen through.
                self.signal(Signal::Kill);
                return Err(format!("its process {pid} could not be waited for: {e}"));
            }
            None => false,
        };
        if !ended {
            tracing::info!(
                pid = %pid, grace_secs = grace.as_secs(),
                "the task's process did not end within its grace: killing its process group"
            );
        }
        // What is left in the group, the leader among them where it did not
        // end in its grace: killed.
        self.signal(Signal::Kill);
        let kill_wait = self.kill_wait();
        let deadline = tokio::time::Instant::now() + kill_wait;
        if !self.reaped {
            match tokio::time::timeout_at(deadline, self.child.wait()).await {
                Ok(Ok(_)) => self.reaped = true,
                Ok(Err(e)) => return Err(format!("its process {pid} could not be waited for: {e}")),
                Err(_) => {
                    return Err(format!(
                        "its process {pid} was sent SIGKILL and had not exited {} s later",
                        kill_wait.as_secs()
                    ))
                }
            }
        }
        self.group_gone(deadline).await
    }

    /// Whether every process of the task's group (its job, on Windows) has
    /// gone by `deadline`: `Err` names how many have not.
    async fn group_gone(&self, deadline: tokio::time::Instant) -> Result<(), String> {
        let mut pause = Duration::from_millis(2);
        loop {
            let left = self.left_in_group();
            if left == 0 {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "{left} process(es) of its process group {} were sent SIGKILL and were still \
                     running past the stop's bound",
                    self.group.map_or_else(|| "?".to_string(), |g| g.to_string())
                ));
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(100));
        }
    }

    /// How many processes of the task's group are left running. Zombies are
    /// not counted: they have ended, and are their parent's to reap.
    #[cfg(unix)]
    fn left_in_group(&self) -> usize {
        let Some(group) = self.group else { return 0 };
        #[cfg(test)]
        if self.testing.unkillable {
            // A group no signal reaches: what runs of it is what is left.
            return group_members_running(group);
        }
        // SAFETY: kill with signal 0 sends nothing, and checks the group.
        let there = unsafe { libc::kill(-group, 0) } == 0
            || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH);
        if !there {
            return 0;
        }
        group_members_running(group)
    }

    #[cfg(windows)]
    fn left_in_group(&self) -> usize {
        self.job.as_ref().map_or(0, |job| job.active())
    }

    #[cfg(not(any(unix, windows)))]
    fn left_in_group(&self) -> usize {
        0
    }

    /// Hand a child that [`Self::stop_or_cut`] could not see go to a task that goes
    /// on waiting for it, and says when it is reaped.
    pub(crate) fn reap_in_background(mut self) {
        if self.reaped {
            return;
        }
        tokio::spawn(async move {
            let pid = self.group;
            match self.wait().await {
                Ok(status) => tracing::warn!(
                    pid, %status,
                    "a task's process that was not seen to stop in time has now been reaped"
                ),
                Err(e) => tracing::warn!(pid, error = %e, "a task's process could not be waited for"),
            }
        });
    }

    /// Whether the leader, which a stop could not see go, has been reaped
    /// within `within`: the caller holds back what it says until then.
    pub(crate) async fn reaped_within(&mut self, within: Duration) -> bool {
        if self.reaped {
            return true;
        }
        let deadline = tokio::time::Instant::now() + within;
        match tokio::time::timeout_at(deadline, self.child.wait()).await {
            Ok(Ok(_)) => self.reaped = true,
            _ => return false,
        }
        self.signal(Signal::Kill);
        self.group_gone(deadline).await.is_ok()
    }

    /// How long a timeout whose stop could not be seen through is held back
    /// waiting for the process to go ([`crate::executor`]'s hold), or a
    /// test's.
    pub(crate) fn hold(&self, hold: Duration) -> Duration {
        #[cfg(test)]
        if let Some(test) = self.testing.hold {
            return test;
        }
        hold
    }

    #[cfg(unix)]
    fn signal(&self, signal: Signal) {
        #[cfg(test)]
        if self.testing.unkillable {
            return;
        }
        if let Some(group) = self.group {
            let signal = match signal {
                Signal::Term => libc::SIGTERM,
                Signal::Kill => libc::SIGKILL,
            };
            // SAFETY: kill takes plain integers. A group that is gone already
            // (ESRCH) is nothing to stop. See the module's note on why the id
            // is still the group's.
            unsafe {
                libc::kill(-group, signal);
            }
        }
    }

    #[cfg(not(unix))]
    fn signal(&self, _signal: Signal) {
        // No groups and no polite signal: the job, and all of it, ended at
        // once, a SIGTERM as a SIGKILL. Where there is no job, the process
        // alone, which `stop` kills itself (`start_kill` needs the handle
        // mutably), as does the kill on drop.
        #[cfg(windows)]
        if let Some(job) = &self.job {
            job.terminate();
        }
    }
}

/// How many processes of group `group` are running, by `/proc`: those whose
/// process group is `group` and whose state is not a zombie's (`Z`) or a
/// dead one's (`X`). Where `/proc` cannot be read, one, so that nothing is
/// called gone that was not seen gone.
#[cfg(unix)]
fn group_members_running(group: i32) -> usize {
    #[cfg(target_os = "linux")]
    {
        let Ok(entries) = std::fs::read_dir("/proc") else { return 1 };
        let mut running = 0;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(pid) = name.to_str().and_then(|n| n.parse::<u32>().ok()) else { continue };
            let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else { continue };
            // After the command's closing parenthesis: state, ppid, pgrp.
            let Some((_, rest)) = stat.rsplit_once(')') else { continue };
            let mut fields = rest.split_whitespace();
            let state = fields.next().unwrap_or("");
            let pgrp = fields.nth(1).and_then(|p| p.parse::<i32>().ok());
            if pgrp == Some(group) && !matches!(state, "Z" | "X") {
                running += 1;
            }
        }
        running
    }
    #[cfg(not(target_os = "linux"))]
    {
        // `kill(-pgid, 0)` found a member; without `/proc`, a zombie cannot
        // be told from a process that runs.
        let _ = group;
        1
    }
}

impl Drop for TaskChild {
    fn drop(&mut self) {
        if !self.reaped {
            self.signal(Signal::Kill);
        }
    }
}

#[derive(Clone, Copy)]
enum Signal {
    Term,
    Kill,
}

/// What a test may ask of a child, by its environment, so that no test's
/// asking reaches another's child: `DAGRON_TEST_UNKILLABLE` (no signal is
/// sent to it, and its group is said to run while it does),
/// `DAGRON_TEST_KILL_WAIT_MS` and `DAGRON_TEST_HOLD_MS` (shorter bounds).
#[cfg(test)]
#[derive(Default, Clone, Copy)]
struct Testing {
    unkillable: bool,
    kill_wait: Option<Duration>,
    hold: Option<Duration>,
}

#[cfg(test)]
impl Testing {
    fn of(cmd: &Command) -> Self {
        let mut testing = Testing::default();
        for (name, value) in cmd.as_std().get_envs() {
            let value = value.and_then(|v| v.to_str()).unwrap_or("");
            let ms = || value.parse::<u64>().ok().map(Duration::from_millis);
            match name.to_str() {
                Some("DAGRON_TEST_UNKILLABLE") => testing.unkillable = true,
                Some("DAGRON_TEST_KILL_WAIT_MS") => testing.kill_wait = ms(),
                Some("DAGRON_TEST_HOLD_MS") => testing.hold = ms(),
                _ => {}
            }
        }
        testing
    }
}

#[cfg(windows)]
mod job {
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
        JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
        TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };

    /// A Job Object holding one task's process and all it starts. Closed on
    /// drop, which kills what is left in it.
    pub(super) struct Job(HANDLE);

    // SAFETY: a job handle is a kernel object's, usable from any thread.
    unsafe impl Send for Job {}
    unsafe impl Sync for Job {}

    impl Job {
        /// A new job, killing what it holds when it is closed, with `child`
        /// in it. `None` where the system would not make one or put the
        /// process in it: the task then runs as it did before there was one,
        /// and a stop sees only its own process go, which is said.
        pub(super) fn holding(child: &tokio::process::Child) -> Option<Job> {
            let process = child.raw_handle()?;
            // SAFETY: plain Win32 calls on handles this function owns, or
            // the child's, which lives as long as the call.
            unsafe {
                let handle = CreateJobObjectW(std::ptr::null(), std::ptr::null());
                if handle.is_null() {
                    tracing::warn!("a Job Object could not be made for a task's process");
                    return None;
                }
                let job = Job(handle);
                let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
                limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                let set = SetInformationJobObject(
                    job.0,
                    JobObjectExtendedLimitInformation,
                    std::ptr::addr_of!(limits).cast(),
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                );
                if set == 0 || AssignProcessToJobObject(job.0, process as HANDLE) == 0 {
                    tracing::warn!(
                        "a task's process could not be put in a Job Object: what it starts is \
                         not stopped with it"
                    );
                    return None;
                }
                Some(job)
            }
        }

        /// End every process in the job.
        pub(super) fn terminate(&self) {
            // SAFETY: a handle this value owns.
            unsafe {
                TerminateJobObject(self.0, 1);
            }
        }

        /// How many processes in the job are running. One where the system
        /// would not say, so that nothing is called gone that was not seen.
        pub(super) fn active(&self) -> usize {
            // SAFETY: a handle this value owns, into a struct of the size
            // given.
            unsafe {
                let mut info: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = std::mem::zeroed();
                let ok = QueryInformationJobObject(
                    self.0,
                    JobObjectBasicAccountingInformation,
                    std::ptr::addr_of_mut!(info).cast(),
                    std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    std::ptr::null_mut(),
                );
                if ok == 0 {
                    1
                } else {
                    info.ActiveProcesses as usize
                }
            }
        }
    }

    impl Drop for Job {
        fn drop(&mut self) {
            // SAFETY: a handle this value owns, closed once.
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::time::Instant;

    fn listed(pid: i32) -> bool {
        std::path::Path::new(&format!("/proc/{pid}")).exists()
    }

    /// Whether `pid` runs: listed, and not a zombie.
    fn running(pid: i32) -> bool {
        std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| {
            !s.rsplit_once(')').is_some_and(|(_, r)| r.trim_start().starts_with('Z'))
        })
    }

    /// The first line `child` writes, as a pid.
    async fn first_pid(child: &mut TaskChild) -> i32 {
        let mut out = tokio::io::BufReader::new(child.child_mut().stdout.take().unwrap());
        let mut line = String::new();
        tokio::io::AsyncBufReadExt::read_line(&mut out, &mut line).await.unwrap();
        line.trim().parse().unwrap()
    }

    /// A child that ignores SIGTERM, as do the processes it started, is
    /// killed with its group once its grace is out, and is reaped before the
    /// stop returns: no entry is left for it, not even a zombie. And what it
    /// left in its group no longer runs by then either.
    #[tokio::test]
    async fn a_child_that_ignores_sigterm_is_killed_after_its_grace_and_reaped() {
        let mut cmd = Command::new("sh");
        // The shell ignores TERM, and so does the sleep it starts in the
        // background, which it leaves in its group.
        cmd.args(["-c", "trap '' TERM; sleep 300 & echo $!; wait"])
            .stdout(std::process::Stdio::piped());
        let mut child = spawn(cmd).unwrap();
        let leader = child.pid().unwrap();
        let left = first_pid(&mut child).await;
        assert!(listed(leader) && listed(left), "both run");

        let asked = Instant::now();
        child.stop(Duration::from_secs(2)).await.expect("seen to stop");
        let took = asked.elapsed();
        assert!(took >= Duration::from_secs(2), "it was given its grace: {took:?}");
        assert!(took < Duration::from_secs(2) + KILL_WAIT, "and then killed: {took:?}");
        assert!(
            !listed(leader),
            "reaped by the time the stop returns: {:?}",
            std::fs::read_to_string(format!("/proc/{leader}/stat"))
        );
        // The one it left is not this process's child, and is reaped by
        // whoever adopted it: but it runs no more when the stop returns.
        assert!(!running(left), "what it left is gone when the stop returns");
    }

    /// A grandchild that ignores SIGTERM, left running by a leader that
    /// heeds it and ends at once, is still the stop's: killed with the
    /// group, and not running when the stop returns.
    #[tokio::test]
    async fn a_grandchild_that_ignores_sigterm_is_gone_when_the_stop_confirms() {
        let mut cmd = Command::new("sh");
        // The leader ends on TERM; the grandchild, a shell of its own that
        // starts a sleep, ignores it.
        cmd.args([
            "-c",
            "sh -c \"trap '' TERM; sleep 300 & wait\" & echo $!; trap 'exit 0' TERM; wait",
        ])
        .stdout(std::process::Stdio::piped());
        let mut child = spawn(cmd).unwrap();
        let grandchild = first_pid(&mut child).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(running(grandchild), "the grandchild runs");

        let asked = Instant::now();
        child.stop(Duration::from_secs(30)).await.expect("seen to stop");
        assert!(asked.elapsed() < Duration::from_secs(10), "the leader heeded TERM");
        assert!(!running(grandchild), "the grandchild is gone when the stop confirms");
        assert_eq!(child.left_in_group(), 0, "and so is all of its group");
    }

    /// A group the stop cannot see empty is said not to have gone, within
    /// the bound, and not called stopped.
    #[tokio::test]
    async fn a_group_that_does_not_go_is_said_not_to_have() {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "trap '' TERM; while :; do sleep 1; done"])
            .env("DAGRON_TEST_UNKILLABLE", "1")
            .env("DAGRON_TEST_KILL_WAIT_MS", "300");
        let mut child = spawn(cmd).unwrap();
        let pid = child.pid().unwrap();
        let asked = Instant::now();
        let said = child.stop(Duration::from_millis(200)).await.expect_err("not seen to go");
        assert!(asked.elapsed() < Duration::from_secs(5), "bounded: {:?}", asked.elapsed());
        assert!(said.contains("SIGKILL"), "{said}");
        // SAFETY: the test's own child's group.
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
        }
        let _ = child.child_mut().wait().await;
    }

    /// A child that heeds SIGTERM ends at once, well inside its grace, and
    /// is reaped.
    #[tokio::test]
    async fn a_child_that_heeds_sigterm_is_reaped_without_waiting_out_its_grace() {
        let mut child = spawn({
            let mut cmd = Command::new("sleep");
            cmd.arg("300");
            cmd
        })
        .unwrap();
        let pid = child.pid().unwrap();
        let asked = Instant::now();
        child.stop(Duration::from_secs(30)).await.expect("seen to stop");
        assert!(asked.elapsed() < Duration::from_secs(10), "{:?}", asked.elapsed());
        assert!(!listed(pid), "reaped");
    }

    /// A child dropped unreaped takes its group with it.
    #[tokio::test]
    async fn a_child_dropped_unreaped_kills_its_group() {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "sleep 300 & echo $!; wait"]).stdout(std::process::Stdio::piped());
        let mut child = spawn(cmd).unwrap();
        let left = first_pid(&mut child).await;
        drop(child);
        let gone = async {
            while running(left) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), gone).await.expect("killed with its group");
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    /// A task's process and what it starts are in its job, and a stop ends
    /// them all: the job's count of live processes is zero when it returns.
    #[tokio::test]
    async fn a_stop_ends_the_whole_job() {
        let mut cmd = Command::new("cmd");
        // A child of the task's own process, which runs on by itself.
        cmd.args(["/c", "start /b ping -n 300 127.0.0.1 >nul & ping -n 300 127.0.0.1 >nul"]);
        let mut child = spawn(cmd).unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(child.left_in_group() >= 2, "the process and its child are in its job");
        child.stop(Duration::from_secs(5)).await.expect("seen to stop");
        assert_eq!(child.left_in_group(), 0, "nothing of the job is left");
    }
}
