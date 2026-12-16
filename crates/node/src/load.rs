//! Host-wide CPU and physical memory load sampling. No third-party crates:
//! Windows uses Kernel32 FFI, Linux reads /proc. Other platforms report
//! nothing so the node silently skips load.update.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadReading {
    pub cpu_percent: u64,
    pub memory_percent: u64,
    pub memory_used_bytes: u64,
    pub memory_total_bytes: u64,
    pub sampled_at_ms: i64,
}

/// Busy percentage from two cumulative (idle, total) snapshots. Returns None
/// when time did not advance (no usable CPU sample).
pub fn cpu_percent_from_delta(
    prev_idle: u64,
    prev_total: u64,
    idle: u64,
    total: u64,
) -> Option<u64> {
    let total_delta = total.checked_sub(prev_total)?;
    if total_delta == 0 {
        return None;
    }
    let idle_delta = idle.saturating_sub(prev_idle).min(total_delta);
    let busy_delta = total_delta - idle_delta;
    Some(((busy_delta as u128 * 100) / total_delta as u128).min(100) as u64)
}

pub fn memory_percent(used: u64, total: u64) -> Option<u64> {
    if total == 0 {
        return None;
    }
    let used = used.min(total) as u128;
    Some(((used * 100) / total as u128).min(100) as u64)
}

pub struct LoadSampler {
    prev_cpu: Option<(u64, u64)>,
}

impl LoadSampler {
    pub fn new() -> Self {
        let mut sampler = Self { prev_cpu: None };
        sampler.prev_cpu = platform::read_cpu_times();
        sampler
    }

    pub fn sample(&mut self, now_ms: i64) -> Option<LoadReading> {
        let (idle, total) = platform::read_cpu_times()?;
        let prev = self.prev_cpu.replace((idle, total));
        let (used, total_mem) = platform::read_memory()?;
        let Some(prev) = prev else {
            return None;
        };
        let cpu_percent = cpu_percent_from_delta(prev.0, prev.1, idle, total)?;
        let pct = memory_percent(used, total_mem)?;
        Some(LoadReading {
            cpu_percent,
            memory_percent: pct,
            memory_used_bytes: used.min(total_mem),
            memory_total_bytes: total_mem,
            sampled_at_ms: now_ms,
        })
    }
}

impl Default for LoadSampler {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(windows)]
mod platform {
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }

    impl FileTime {
        fn to_u64(self) -> u64 {
            ((self.high as u64) << 32) | self.low as u64
        }
    }

    #[repr(C)]
    struct MemoryStatusEx {
        dw_length: u32,
        dw_memory_load: u32,
        ull_total_phys: u64,
        ull_avail_phys: u64,
        ull_total_page_file: u64,
        ull_avail_page_file: u64,
        ull_total_virtual: u64,
        ull_avail_virtual: u64,
        ull_avail_extended_virtual: u64,
    }

    unsafe extern "system" {
        fn GetSystemTimes(
            idle_time: *mut FileTime,
            kernel_time: *mut FileTime,
            user_time: *mut FileTime,
        ) -> i32;
        fn GlobalMemoryStatusEx(buffer: *mut MemoryStatusEx) -> i32;
    }

    pub fn read_cpu_times() -> Option<(u64, u64)> {
        let mut idle = FileTime::default();
        let mut kernel = FileTime::default();
        let mut user = FileTime::default();
        // SAFETY: all three pointers reference live, properly sized FILETIME values.
        let ok = unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) };
        if ok == 0 {
            return None;
        }
        // Kernel time includes idle time on Windows.
        let total = kernel.to_u64().checked_add(user.to_u64())?;
        Some((idle.to_u64(), total))
    }

    pub fn read_memory() -> Option<(u64, u64)> {
        let mut status = MemoryStatusEx {
            dw_length: std::mem::size_of::<MemoryStatusEx>() as u32,
            dw_memory_load: 0,
            ull_total_phys: 0,
            ull_avail_phys: 0,
            ull_total_page_file: 0,
            ull_avail_page_file: 0,
            ull_total_virtual: 0,
            ull_avail_virtual: 0,
            ull_avail_extended_virtual: 0,
        };
        // SAFETY: dw_length is initialized to the struct size as required.
        let ok = unsafe { GlobalMemoryStatusEx(&mut status) };
        if ok == 0 || status.ull_total_phys == 0 {
            return None;
        }
        let used = status.ull_total_phys.saturating_sub(status.ull_avail_phys);
        Some((used, status.ull_total_phys))
    }
}

#[cfg(target_os = "linux")]
mod platform {
    pub fn read_cpu_times() -> Option<(u64, u64)> {
        let text = std::fs::read_to_string("/proc/stat").ok()?;
        let line = text.lines().find(|line| line.starts_with("cpu "))?;
        let fields: Vec<u64> = line
            .split_whitespace()
            .skip(1)
            .map(|field| field.parse::<u64>().ok())
            .collect::<Option<Vec<_>>>()?;
        if fields.len() < 4 {
            return None;
        }
        // user nice system idle iowait irq softirq steal (guest is included in user)
        let total: u64 = fields.iter().take(8).sum();
        let idle = fields[3].saturating_add(fields.get(4).copied().unwrap_or(0));
        Some((idle, total))
    }

    pub fn read_memory() -> Option<(u64, u64)> {
        let text = std::fs::read_to_string("/proc/meminfo").ok()?;
        let mut total_kb = None;
        let mut available_kb = None;
        let mut fallback_kb = 0u64;
        for line in text.lines() {
            let mut parts = line.split_whitespace();
            let Some(key) = parts.next() else {
                continue;
            };
            let Some(value) = parts.next().and_then(|value| value.parse::<u64>().ok()) else {
                continue;
            };
            match key {
                "MemTotal:" => total_kb = Some(value),
                "MemAvailable:" => available_kb = Some(value),
                "MemFree:" | "Buffers:" | "Cached:" => {
                    fallback_kb = fallback_kb.saturating_add(value);
                }
                _ => {}
            }
        }
        let total_kb = total_kb?;
        let available_kb = available_kb.unwrap_or(fallback_kb).min(total_kb);
        let total = total_kb.checked_mul(1024)?;
        let available = available_kb.checked_mul(1024)?;
        Some((total.saturating_sub(available), total))
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
mod platform {
    pub fn read_cpu_times() -> Option<(u64, u64)> {
        None
    }

    pub fn read_memory() -> Option<(u64, u64)> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_delta_clamps_and_rejects_zero_interval() {
        assert_eq!(cpu_percent_from_delta(10, 100, 10, 100), None);
        assert_eq!(cpu_percent_from_delta(10, 100, 60, 200), Some(50));
        assert_eq!(cpu_percent_from_delta(10, 100, 200, 200), Some(0));
        assert_eq!(cpu_percent_from_delta(10, 100, 5, 200), Some(100));
        assert_eq!(cpu_percent_from_delta(10, 100, 10, 90), None);
    }

    #[test]
    fn memory_percent_handles_zero_total_and_clamps() {
        assert_eq!(memory_percent(0, 0), None);
        assert_eq!(memory_percent(0, 100), Some(0));
        assert_eq!(memory_percent(62, 100), Some(62));
        assert_eq!(memory_percent(250, 100), Some(100));
        assert_eq!(memory_percent(1, 3), Some(33));
    }

    #[test]
    fn sampler_starts_without_baseline_and_never_panics() {
        let mut sampler = LoadSampler { prev_cpu: None };
        let first = sampler.sample(1_000);
        if cfg!(any(windows, target_os = "linux")) {
            // First call only establishes the CPU baseline.
            assert!(first.is_none());
            let second = sampler.sample(2_000);
            if let Some(reading) = second {
                assert!(reading.cpu_percent <= 100);
                assert!(reading.memory_percent <= 100);
                assert!(reading.memory_total_bytes > 0);
                assert!(reading.memory_used_bytes <= reading.memory_total_bytes);
            }
        } else {
            assert!(first.is_none());
        }
    }
}
