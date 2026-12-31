//! Native pipeline & consensus optimization flags.
//!
//! - **Stable production flags** (enabled by default in `Optimizations::recommended()` when
//!   `SIMPLEDB_NATIVE_OPTIMIZATIONS` is unset): `conditional`, `guarded`, `prepare`, `double`,
//!   `point`, `ready`, `lazy_refresh`, `seal_notify`, `read_reply`, `point_queue`.
//! - **Diagnostic flag** (off by default): `trace`.
//! - **Experimental flags** (off by default; require explicit opt-in via
//!   `SIMPLEDB_NATIVE_OPTIMIZATIONS` and emit a startup warning): `preupload`, `shadow_cut`,
//!   `ready_read_overlap`, `overlap_commit_hint`.
use simpledb_common::DbResult;

#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Optimizations {
    pub conditional: bool,
    pub guarded: bool,
    pub prepare: bool,
    pub double: bool,
    pub point: bool,
    pub ready: bool,
    pub lazy_refresh: bool,
    pub seal_notify: bool,
    pub preupload: bool,
    pub shadow_cut: bool,
    pub trace: bool,
    #[serde(default)]
    pub read_reply: bool,
    #[serde(default)]
    pub point_queue: bool,
    // RPC status carries these in a versioned tail. Adding fields here
    // would shift every positional field following Optimizations in Info.
    #[serde(skip)]
    pub ready_read_overlap: bool,
    #[serde(skip)]
    pub overlap_commit_hint: bool,
}

impl Optimizations {
    /// Stable production optimization flags enabled by `Optimizations::recommended()`.
    pub const STABLE_FLAGS: &'static [&'static str] = &[
        "conditional",
        "guarded",
        "prepare",
        "double",
        "point",
        "ready",
        "lazy_refresh",
        "seal_notify",
        "read_reply",
        "point_queue",
    ];

    /// Experimental optimization flags that are off by default and require explicit opt-in.
    pub const EXPERIMENTAL_FLAGS: &'static [&'static str] = &[
        "preupload",
        "shadow_cut",
        "ready_read_overlap",
        "overlap_commit_hint",
    ];

    /// Default production-ready foreground optimizations when
    /// `SIMPLEDB_NATIVE_OPTIMIZATIONS` is not explicitly overridden.
    pub fn recommended() -> Self {
        Self {
            conditional: true,
            guarded: true,
            prepare: true,
            double: true,
            point: true,
            ready: true,
            lazy_refresh: true,
            seal_notify: true,
            preupload: false,
            shadow_cut: false,
            trace: false,
            read_reply: true,
            point_queue: true,
            ready_read_overlap: false,
            overlap_commit_hint: false,
        }
    }

    /// Enabled stable production optimization flags in canonical order.
    pub fn stable_flags(self) -> Vec<&'static str> {
        let mut flags = Vec::with_capacity(Self::STABLE_FLAGS.len());
        if self.conditional {
            flags.push("conditional");
        }
        if self.guarded {
            flags.push("guarded");
        }
        if self.prepare {
            flags.push("prepare");
        }
        if self.double {
            flags.push("double");
        }
        if self.point {
            flags.push("point");
        }
        if self.ready {
            flags.push("ready");
        }
        if self.lazy_refresh {
            flags.push("lazy_refresh");
        }
        if self.seal_notify {
            flags.push("seal_notify");
        }
        if self.read_reply {
            flags.push("read_reply");
        }
        if self.point_queue {
            flags.push("point_queue");
        }
        flags
    }

    /// Enabled experimental optimization flags in canonical order.
    pub fn experimental_flags(self) -> Vec<&'static str> {
        let mut flags = Vec::new();
        if self.preupload {
            flags.push("preupload");
        }
        if self.shadow_cut {
            flags.push("shadow_cut");
        }
        if self.ready_read_overlap {
            flags.push("ready_read_overlap");
        }
        if self.overlap_commit_hint {
            flags.push("overlap_commit_hint");
        }
        flags
    }

    /// Returns `true` when any experimental optimization flag is enabled.
    pub fn is_experimental_enabled(self) -> bool {
        self.preupload
            || self.shadow_cut
            || self.ready_read_overlap
            || self.overlap_commit_hint
    }

    /// Emit a startup warning whenever experimental optimization flags are enabled.
    pub(super) fn warn_if_experimental(self) {
        let experimental = self.experimental_flags();
        if experimental.is_empty() {
            return;
        }
        let joined = experimental.join(",");
        if self.ready_read_overlap {
            tracing::warn!(
                flags = %joined,
                "experimental native optimizations enabled; `ready_read_overlap` disables `lease_read` and `skip_commit_sync` on balanced data groups"
            );
        } else {
            tracing::warn!(
                flags = %joined,
                "experimental native optimizations enabled via SIMPLEDB_NATIVE_OPTIMIZATIONS"
            );
        }
    }
    pub(super) fn parse(value: &str) -> DbResult<Self> {
        let mut options = Self::default();
        for name in value.split(',').map(str::trim) {
            match name {
                "" => continue,
                "conditional" => options.conditional = true,
                "guarded" => options.guarded = true,
                "prepare" => options.prepare = true,
                "double" => options.double = true,
                "point" => options.point = true,
                "ready" => options.ready = true,
                "lazy_refresh" => options.lazy_refresh = true,
                "seal_notify" => options.seal_notify = true,
                "preupload" => options.preupload = true,
                "shadow_cut" => options.shadow_cut = true,
                "trace" => options.trace = true,
                "read_reply" => options.read_reply = true,
                "point_queue" => options.point_queue = true,
                "ready_read_overlap" => options.ready_read_overlap = true,
                "overlap_commit_hint" => options.overlap_commit_hint = true,
                _ => {
                    return Err(crate::sem_err(format!(
                        "unknown native optimization {name}"
                    )));
                }
            }
        }
        if options.guarded && !options.conditional {
            return Err(crate::sem_err("guarded needs conditional"));
        }
        if options.double && !options.prepare {
            return Err(crate::sem_err("double requires prepare"));
        }
        if options.point_queue && !options.point {
            return Err(crate::sem_err("point_queue requires point"));
        }
        if options.ready_read_overlap && !(options.ready && options.point) {
            return Err(crate::sem_err(
                "ready_read_overlap requires ready and point",
            ));
        }
        if options.overlap_commit_hint && !options.ready_read_overlap {
            return Err(crate::sem_err(
                "overlap_commit_hint requires ready_read_overlap",
            ));
        }
        Ok(options)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_incompatible_dispatch_policies() {
        assert_eq!(Optimizations::parse("").unwrap(), Optimizations::default());
        for s in [
            "guarded",
            "double",
            "point_queue",
            "ready,ready_read_overlap",
            "point,ready_read_overlap",
            "ready,point,overlap_commit_hint",
            "conditional,guarded,double",
            "typo",
        ] {
            assert!(Optimizations::parse(s).is_err(), "{s}");
        }
        assert!(
            Optimizations::parse("conditional,guarded,prepare,double,point")
                .unwrap()
                .guarded
        );
        let full = Optimizations::parse("point,ready,ready_read_overlap").unwrap();
        assert!(full.ready_read_overlap && !full.overlap_commit_hint);
        let limited =
            Optimizations::parse("point,ready,ready_read_overlap,overlap_commit_hint").unwrap();
        assert!(limited.ready_read_overlap && limited.overlap_commit_hint);
    }

    #[test]
    fn classify_stable_vs_experimental_flags() {
        let rec = Optimizations::recommended();
        assert!(!rec.is_experimental_enabled());
        assert!(rec.experimental_flags().is_empty());
        assert_eq!(rec.stable_flags(), Optimizations::STABLE_FLAGS);

        let empty = Optimizations::default();
        assert!(!empty.is_experimental_enabled());
        assert!(empty.experimental_flags().is_empty());
        assert!(empty.stable_flags().is_empty());

        // `trace` is diagnostic, not experimental.
        let trace_only = Optimizations::parse("trace").unwrap();
        assert!(!trace_only.is_experimental_enabled());
        assert!(trace_only.experimental_flags().is_empty());
        assert!(trace_only.stable_flags().is_empty());

        // CI / archive drills rely on `preupload,shadow_cut` remaining accepted and classified.
        let archive_exp = Optimizations::parse("preupload,shadow_cut").unwrap();
        assert!(archive_exp.is_experimental_enabled());
        assert_eq!(
            archive_exp.experimental_flags(),
            vec!["preupload", "shadow_cut"]
        );
        assert!(archive_exp.stable_flags().is_empty());

        let overlap =
            Optimizations::parse("point,ready,ready_read_overlap,overlap_commit_hint").unwrap();
        assert!(overlap.is_experimental_enabled());
        assert_eq!(
            overlap.experimental_flags(),
            vec!["ready_read_overlap", "overlap_commit_hint"]
        );
        assert_eq!(overlap.stable_flags(), vec!["point", "ready"]);
    }
}
