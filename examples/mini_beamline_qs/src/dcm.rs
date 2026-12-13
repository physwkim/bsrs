//! `Dcm` — composite device for the mini-beamline Kohzu DCM.
//!
//! Children:
//! - `energy` — Bragg-energy positioner (`mini:BraggEAO` /
//!   `mini:BraggERdbkAO`, done signal `mini:KohzuMoving`), driven
//!   through the Kohzu controller's energy-↔-angle state machine.
//!   A done-signal positioner is required here: the `BraggEAO` put
//!   completes at record processing while the kohzuCtl sequencer
//!   moves theta/y/z afterwards, so a plain `CaMotor` would report
//!   every scan step done before the crystals move. Note the
//!   sequencer only executes moves in Auto mode
//!   (`mini:KohzuModeBO` = "Auto").
//! - `theta_rbv` — read-only Bragg-angle readback
//!   (`mini:BraggThetaRdbkAO`).
//!
//! Surface:
//! - `NamedObj` — `dcm` global in the daemon Lua state.
//! - `ReadableObj` — `dcm:read()` returns both `dcm_energy` (keV) and
//!   `dcm_theta_rbv` (deg) in one Reading.
//! - `MovableObj` / `LocatableObj` — `dcm:set(e)` / `dcm:locate()`
//!   drive the energy axis (theta follows via the Kohzu controller).
//!   Lets `scan({det}, dcm, 6, 12, 7)` work in plain bluesky style.
//! - `#[lua_methods]` extras:
//!   - `dcm:move_energy_keV(e)` — explicit alias for `set` + wait.
//!   - `dcm:theta_now()` — read theta readback only.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bsrs::core::error::Result;
use bsrs::core::msg::{DynLocation, LocatableObj, MovableObj, NamedObj, ReadableObj, StoppableObj};
use bsrs::core::reading::ReadingValue;
use bsrs::core::status::{Status, StatusSetter, Watcher, WatcherUpdate};
use bsrs::event_model::DataKey;
use bsrs::host::ca_devices::{CaDetector, CaPositioner};

/// A `CaPositioner` waits without limit, and in Manual mode neither the put
/// nor `KohzuMoving` ever finishes.
const MOVE_TIMEOUT: Duration = Duration::from_secs(30);

struct Forward<'a>(&'a StatusSetter);

impl Watcher for Forward<'_> {
    fn watch(&mut self, update: &WatcherUpdate) {
        self.0.update_watcher(update.clone());
    }
}

/// Composite DCM: energy axis + theta readback.
pub struct Dcm {
    name: String,
    energy: Arc<CaPositioner>,
    theta_rbv: Arc<CaDetector>,
}

impl Dcm {
    /// Connect both children. CA bootstrap must have run already.
    /// `moving_pv` is the Kohzu busy flag (`mini:KohzuMoving`);
    /// done_value 0.0 = "Done".
    pub async fn connect(
        name: &str,
        energy_val_pv: &str,
        energy_rbv_pv: &str,
        moving_pv: &str,
        theta_rbv_pv: &str,
    ) -> Result<Arc<Self>> {
        let energy =
            CaPositioner::connect_async("dcm_energy", energy_val_pv, energy_rbv_pv, moving_pv, 0.0)
                .await?;
        let theta_rbv = CaDetector::connect_async("dcm_theta_rbv", theta_rbv_pv).await?;
        Ok(Arc::new(Self {
            name: name.to_string(),
            energy,
            theta_rbv,
        }))
    }
}

impl NamedObj for Dcm {
    fn name(&self) -> &str {
        &self.name
    }
    fn inspect_dyn(&self) -> serde_json::Value {
        serde_json::json!({
            "name": self.name,
            "type": "Dcm",
            "children": ["dcm_energy", "dcm_theta_rbv"],
        })
    }
}

#[async_trait]
impl ReadableObj for Dcm {
    async fn read_dyn(&self) -> Result<HashMap<String, ReadingValue>> {
        let (e, t) = tokio::join!(self.energy.read_dyn(), self.theta_rbv.read_dyn());
        let mut out = e?;
        out.extend(t?);
        Ok(out)
    }

    async fn describe_dyn(&self) -> Result<HashMap<String, DataKey>> {
        let (e, t) = tokio::join!(self.energy.describe_dyn(), self.theta_rbv.describe_dyn());
        let mut out = e?;
        out.extend(t?);
        Ok(out)
    }

    /// ophyd `Device.hints`: the energy readback. `theta_rbv` is a
    /// normal-kind component and hints nothing.
    fn hint_fields(&self) -> Option<Vec<String>> {
        self.energy.hint_fields()
    }
}

#[async_trait]
impl MovableObj for Dcm {
    async fn set_dyn(&self, value: f64) -> Status {
        let inner = self.energy.set_dyn(value).await;
        let (status, setter) = Status::with_timeout(Some(MOVE_TIMEOUT), Duration::ZERO);
        let (mut outer, energy) = (status.clone(), self.energy.clone());
        tokio::spawn(async move {
            let mut forward = Forward(&setter);
            let abandoned = tokio::select! {
                biased;
                _ = inner.observe_watcher(&mut forward) => false,
                _ = &mut outer => true,
            };
            if abandoned {
                // Timed out or cancelled: ends the done-PV poll.
                let _ = energy.stop_dyn(false).await;
            } else {
                match inner.await {
                    Ok(()) => setter.success(),
                    Err(e) => setter.fail(e),
                }
            }
        });
        status
    }
    async fn stop_on_pause(&self, success: bool) -> Result<()> {
        self.energy.stop_dyn(success).await
    }
}

#[async_trait]
impl StoppableObj for Dcm {
    async fn stop_dyn(&self, success: bool) -> Result<()> {
        self.energy.stop_dyn(success).await
    }
}

#[async_trait]
impl LocatableObj for Dcm {
    async fn locate_dyn(&self) -> Result<DynLocation> {
        self.energy.locate_dyn().await
    }
}

#[bsrs::lua_methods]
impl Dcm {
    /// Move energy to `keV` and wait for completion. Equivalent to
    /// `dcm:set(keV):wait()` but spelled out.
    #[lua_method]
    #[allow(non_snake_case)]
    pub async fn move_energy_keV(&self, kev: f64) -> Result<(), String> {
        let status = self.set_dyn(kev).await;
        status.await.map_err(|e| format!("{e:?}"))
    }

    /// Read only the theta readback. Returns the angle in degrees.
    #[lua_method]
    pub async fn theta_now(&self) -> Result<f64, String> {
        let r = self.theta_rbv.read_dyn().await.map_err(|e| e.to_string())?;
        let (_, v) = r
            .into_iter()
            .next()
            .ok_or_else(|| "theta_rbv: no reading".to_string())?;
        v.value
            .as_f64()
            .ok_or_else(|| format!("theta_rbv: expected number, got {:?}", v.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bsrs::backends::epics_ca::CaEnumBackend;
    use bsrs::core::status::StatusError;
    use bsrs::protocols_async::SignalBackend;

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs BSRS_EPICS_RS; see crates/bsrs/tests/example_ioc"]
    async fn hints_the_energy_readback() {
        crate::example_ioc::boot("mini-ioc", "mini-beamline");
        let dcm = Dcm::connect(
            "dcm",
            "mini:BraggEAO",
            "mini:BraggERdbkAO",
            "mini:KohzuMoving",
            "mini:BraggThetaRdbkAO",
        )
        .await
        .unwrap();
        assert_eq!(dcm.hint_fields(), Some(vec!["dcm_energy".to_string()]));
        assert!(dcm.describe_dyn().await.unwrap().contains_key("dcm_energy"));
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs BSRS_EPICS_RS; see crates/bsrs/tests/example_ioc"]
    async fn a_move_in_manual_mode_times_out() {
        crate::example_ioc::boot("mini-ioc", "mini-beamline");
        // Autosave may restore Auto.
        let mode = CaEnumBackend::new("mini:KohzuModeBO");
        mode.connect(Duration::from_secs(5)).await.unwrap();
        mode.put(Some("Manual".to_string())).await.unwrap();
        let dcm = Dcm::connect(
            "dcm",
            "mini:BraggEAO",
            "mini:BraggERdbkAO",
            "mini:KohzuMoving",
            "mini:BraggThetaRdbkAO",
        )
        .await
        .unwrap();
        let status = dcm.set_dyn(8.0).await;
        let end = tokio::time::timeout(MOVE_TIMEOUT * 2, status)
            .await
            .expect("the move has a deadline");
        assert!(matches!(end, Err(StatusError::Timeout(_))), "{end:?}");
    }
}
