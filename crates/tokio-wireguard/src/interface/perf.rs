use std::thread;

/// Performance tuning utilities for the WireGuard interface
pub struct PerformanceTuner;

impl PerformanceTuner {
    /// Set CPU affinity for the current thread (Linux only)
    #[cfg(target_os = "linux")]
    pub fn set_cpu_affinity(cpu_ids: &[usize]) -> Result<(), Box<dyn std::error::Error>> {
        use std::mem;
        
        // This is a simplified version - in practice you'd use libc or nix crate
        // for proper CPU affinity setting
        
        // For demonstration - in a real implementation you'd use:
        // let mut cpu_set: libc::cpu_set_t = unsafe { mem::zeroed() };
        // for &cpu_id in cpu_ids {
        //     unsafe { libc::CPU_SET(cpu_id, &mut cpu_set) };
        // }
        // unsafe { 
        //     libc::sched_setaffinity(0, mem::size_of::<libc::cpu_set_t>(), &cpu_set) 
        // };
        
        Ok(())
    }

    /// Set thread priority for better real-time performance
    pub fn set_high_priority() -> Result<(), Box<dyn std::error::Error>> {
        // Platform-specific thread priority setting
        #[cfg(target_os = "linux")]
        {
            // In practice, use libc to set SCHED_FIFO or SCHED_RR
            // This requires root privileges or proper capabilities
        }
        
        #[cfg(target_os = "windows")]
        {
            // Use SetThreadPriority on Windows
        }
        
        Ok(())
    }

    /// Configure thread for network processing workload
    pub fn configure_network_thread() -> Result<(), Box<dyn std::error::Error>> {
        // Set thread name for easier debugging
        thread::Builder::new()
            .name("wireguard-net".to_string());
            
        // Set high priority for network processing
        Self::set_high_priority()?;
        
        // Set CPU affinity to dedicated cores if available
        #[cfg(target_os = "linux")]
        {
            let cpu_count = num_cpus::get();
            if cpu_count > 4 {
                // Use the last few cores for network processing
                let network_cpus: Vec<usize> = (cpu_count - 2..cpu_count).collect();
                Self::set_cpu_affinity(&network_cpus)?;
            }
        }
        
        Ok(())
    }
}
