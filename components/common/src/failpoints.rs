//! Compile out hook bodies and arguments in ordinary builds, including --all-features.
//! Only dedicated test executables supply a dispatcher; production bins never link it.

#[cfg(not(lake_test_hooks))]
#[macro_export]
macro_rules! fault_point {
    (observe $name:literal, $value:expr) => {};
    (observe_some $name:literal, $value:expr) => {};
    (asynchronous $($tokens:tt)*) => {};
    ($name:literal, $normal:expr, $fault:expr $(,)?) => {
        $normal
    };
}

#[cfg(lake_test_hooks)]
#[macro_export]
macro_rules! fault_point {
    (observe $name:literal, $value:expr) => {
        $crate::failpoints::observe($name, $value);
    };
    (observe_some $name:literal, $value:expr) => {
        if let Some(value) = $value {
            $crate::failpoints::observe($name, value);
        }
    };
    (asynchronous $name:literal, $fault:expr $(, if $condition:expr)? $(,)?) => {{
        if true $(&& $condition)? {
            let (delay, fail) = $crate::failpoints::action($name);
            if !delay.is_zero() { tokio::time::sleep(delay).await; }
            if fail { $fault; }
        }
    }};
    ($name:literal, $normal:expr, $fault:expr $(,)?) => {{
        let (delay, fail) = $crate::failpoints::action($name);
        if !delay.is_zero() { std::thread::sleep(delay); }
        if fail { $fault } else { $normal }
    }};
}

// Make a non-instrumented example refuse to masquerade as a fault-enabled daemon.
#[cfg(not(lake_test_hooks))]
pub fn install(_: fn(&str, u64), _: fn(&str) -> (std::time::Duration, bool)) {
    panic!("fault-injection examples require LAKE_BUILD_TEST_HOOKS=1 at build time");
}

#[cfg(lake_test_hooks)]
mod dispatch {
    use std::sync::OnceLock;
    use std::time::Duration;

    struct Hooks {
        observe: fn(&str, u64),
        action: fn(&str) -> (Duration, bool),
    }
    static HOOKS: OnceLock<Hooks> = OnceLock::new();

    pub fn install(observe: fn(&str, u64), action: fn(&str) -> (Duration, bool)) {
        assert!(HOOKS.set(Hooks { observe, action }).is_ok());
    }

    pub fn observe(name: &str, value: u64) {
        if let Some(hooks) = HOOKS.get() {
            (hooks.observe)(name, value);
        }
    }

    pub fn action(name: &str) -> (Duration, bool) {
        HOOKS
            .get()
            .map_or((Duration::ZERO, false), |hooks| (hooks.action)(name))
    }
}

#[cfg(lake_test_hooks)]
pub use dispatch::*;

#[cfg(all(test, not(lake_test_hooks)))]
mod tests {
    #[test]
    fn disabled_hooks_do_not_evaluate_test_arguments() {
        crate::fault_point!(observe "ignored", panic!("observation was evaluated"));
        crate::fault_point!(observe_some "ignored", Some(panic!("observation was evaluated")));
        crate::fault_point!(asynchronous "ignored", panic!("action ran"), if panic!("condition ran"));
        let normal = crate::fault_point!("ignored", 42, panic!("fault ran"));
        assert_eq!(normal, 42);
    }
}
