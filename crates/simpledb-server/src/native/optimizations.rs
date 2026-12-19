//! Experimental native paths. All optimizations are off unless explicitly selected.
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
}
