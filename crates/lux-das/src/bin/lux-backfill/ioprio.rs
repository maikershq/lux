//! Set process I/O priority to VeryLow on Windows without trimming working set.
//! Uses `NtSetInformationProcess(ProcessIoPriority = 33, IoPriorityVeryLow = 0)`
//! so foreground/normal-priority services always win disk queue scheduling.

#[cfg(windows)]
#[link(name = "ntdll")]
unsafe extern "system" {
    fn NtSetInformationProcess(
        process: isize,
        info_class: u32,
        info: *const u32,
        info_len: u32,
    ) -> i32;
}

/// Request very-low OS disk I/O priority for this worker process.
/// Returns `true` when applied by the OS, `false` when unsupported or no-op.
pub fn set_very_low_io_priority() -> bool {
    #[cfg(windows)]
    {
        const CURRENT_PROCESS: isize = -1;
        const PROCESS_IO_PRIORITY: u32 = 33;
        const IO_PRIORITY_VERY_LOW: u32 = 0;
        let level = IO_PRIORITY_VERY_LOW;
        // SAFETY: Passing pseudo-handle -1 with a valid stack u32 and size 4.
        let status = unsafe {
            NtSetInformationProcess(
                CURRENT_PROCESS,
                PROCESS_IO_PRIORITY,
                &level as *const u32,
                std::mem::size_of::<u32>() as u32,
            )
        };
        status == 0
    }
    #[cfg(not(windows))]
    {
        false
    }
}
