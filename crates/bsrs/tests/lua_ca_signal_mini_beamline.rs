//! The Lua `ca_signal` on the epics-rs `mini-beamline` example's on/off
//! record `mini:KohzuModeBO`.
#![cfg(all(feature = "ca", feature = "host"))]

mod example_ioc;

use std::sync::Arc;

use bsrs::host::lua_env::build_lua;
use bsrs::prelude::*;

#[test]
#[ignore = "needs BSRS_EPICS_RS; see tests/example_ioc"]
fn set_and_read_an_enum_record() {
    example_ioc::boot("mini-ioc", "mini-beamline");
    let lua = build_lua(Arc::new(RunEngine::new(vec![]))).expect("build_lua");
    lua.load(
        r#"
local mode = ca_signal("kohzu_mode", "mini:KohzuModeBO")
for _, label in ipairs({"Auto", "Manual"}) do
    mode:set(label):wait()
    assert(mode:read().kohzu_mode.value == label, mode:read().kohzu_mode.value)
end
assert(not pcall(function() mode:set("Nope"):wait() end), "Nope is no choice")
assert(mode:read().kohzu_mode.value == "Manual")
"#,
    )
    .exec()
    .expect("lua exec");
}
