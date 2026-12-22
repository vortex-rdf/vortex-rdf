use super::FileBackedDict;

impl FileBackedDict {
    /// Whether a window read has had to wait
    /// ([`Windows::reads_wait`](super::Windows::reads_wait)): from then on a
    /// chunk decode reads no window in place.
    pub(crate) fn debug_reads_wait(&self) -> bool {
        self.0.reads_wait.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Windows rebuilt from their segments since the handle opened.
    pub(crate) fn debug_windows_rebuilt(&self) -> usize {
        self.0.rebuilt.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The number of windows (leaves) of the term column.
    pub(crate) fn debug_window_count(&self) -> usize {
        self.0.windows.len()
    }

    /// The rank of each window's first term, ascending.
    pub(crate) fn debug_window_starts(&self) -> Vec<usize> {
        self.0.windows.iter().map(|window| window.start).collect()
    }

    /// Windows asked for since the handle opened, from the cache or not.
    pub(crate) fn debug_windows_requested(&self) -> usize {
        self.0.requested.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whole-dictionary lifts ([`lift_resident`](Self::lift_resident)) since
    /// the handle opened.
    pub(crate) fn debug_lifts(&self) -> usize {
        self.0.lifted.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// What the window cache's windows are charged.
    pub(crate) fn debug_cached_bytes(&self) -> usize {
        self.0.cache().bytes
    }

    /// The indices of the cached windows, ascending.
    pub(crate) fn debug_cached_windows(&self) -> Vec<usize> {
        let mut cached: Vec<usize> = self.0.cache().windows.keys().copied().collect();
        cached.sort_unstable();
        cached
    }

    /// Drop window `w` from the cache, if it is there.
    pub(crate) fn debug_evict(&self, w: usize) {
        self.0.cache().remove(w);
    }

    /// Drop every cached window.
    pub(crate) fn debug_clear_cache(&self) {
        let mut cache = self.0.cache();
        cache.windows.clear();
        cache.bytes = 0;
    }
}
