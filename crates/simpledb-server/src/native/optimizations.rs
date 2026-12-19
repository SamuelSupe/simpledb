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
}

impl Optimizations {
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
                _ => {
                    return Err(crate::sem_err(format!(
                        "unknown native optimization {name}"
                    )));
                }
            }
        }
        if options.guarded && (!options.conditional || options.double) {
            return Err(crate::sem_err(
                "guarded needs conditional and excludes double",
            ));
        }
        if options.double && !options.prepare {
            return Err(crate::sem_err("double requires prepare"));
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
            "conditional,guarded,prepare,double",
            "typo",
        ] {
            assert!(Optimizations::parse(s).is_err(), "{s}");
        }
        assert!(
            Optimizations::parse("conditional,guarded,prepare,point")
                .unwrap()
                .guarded
        );
    }
}
