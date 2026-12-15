//! The mini-beamline IOC's devices and the plans the queue runs over them.

use std::sync::Arc;
use std::time::Duration;

use bsrs::backends::epics_ca::EpicsCaBackend;
use bsrs::core::msg::{LocatableObj, MovableObj, ReadableObj};
use bsrs::core::Kind;
use bsrs::devices::{BackendFromPv, DataLogic, SignalConfig, SignalR, StandardDetector};
use bsrs::host::areadetector::{AreaDetectorCam, NdStats, PluginSignalDataLogic};
use bsrs::host::ca_devices::{CaDetector, CaMotor};
use bsrs::qs::Registry;

use crate::{dcm, table};

const TIMEOUT: Duration = Duration::from_secs(5);

/// Each motor's engine name and record.
pub const MOTORS: [(&str, &str); 5] = [
    ("ph_mtr", "mini:ph:mtr"),
    ("edge_mtr", "mini:edge:mtr"),
    ("slit_mtr", "mini:slit:mtr"),
    ("dot_mtrx", "mini:dot:mtrx"),
    ("dot_mtry", "mini:dot:mtry"),
];

/// Each scalar readable's engine name and PV.
pub const READABLES: [(&str, &str); 4] = [
    ("ph_det", "mini:ph:DetValue_RBV"),
    ("edge_det", "mini:edge:DetValue_RBV"),
    ("slit_det", "mini:slit:DetValue_RBV"),
    ("ring_current", "mini:current"),
];

/// How a plan is registered under a name.
type RegisterPlan = fn(&mut Registry, &str);

/// Every plan the queue runs, by name and how it is registered.
pub const PLANS: [(&str, RegisterPlan); 10] = [
    ("count", |r, n| r.register_plan_count(n)),
    ("mv", |r, n| r.register_plan_mv(n)),
    ("scan", |r, n| r.register_plan_scan(n)),
    ("rel_scan", |r, n| r.register_plan_rel_scan(n)),
    ("list_scan", |r, n| r.register_plan_list_scan(n)),
    ("rel_list_scan", |r, n| r.register_plan_rel_list_scan(n)),
    ("grid_scan", |r, n| r.register_plan_grid_scan(n)),
    ("rel_grid_scan", |r, n| r.register_plan_rel_grid_scan(n)),
    ("inner_product_scan", |r, n| {
        r.register_plan_inner_product_scan(n)
    }),
    ("log_scan", |r, n| r.register_plan_log_scan(n)),
];

pub fn register_plans(reg: &mut Registry) {
    for (name, register) in PLANS {
        register(reg, name);
    }
}

fn failed(name: &str) -> impl Fn(bsrs::core::error::BsrsError) -> String + '_ {
    move |e| format!("{name}: {e}")
}

/// Connect every device of the IOC and register it, or say which one
/// failed.
pub async fn register_devices(reg: &mut Registry) -> Result<(), String> {
    for (name, record) in MOTORS {
        let motor =
            CaMotor::connect_async(name, &format!("{record}.VAL"), &format!("{record}.RBV"))
                .await
                .map_err(failed(name))?;
        reg.register_positioner(name, motor);
    }
    for (name, pv) in READABLES {
        let det = CaDetector::connect_async(name, pv)
            .await
            .map_err(failed(name))?;
        reg.register_readable(name, det.clone() as Arc<dyn ReadableObj>);
        reg.register_monitorable(name, det);
    }
    let dot = dot_detector("dot_det").await.map_err(failed("dot_det"))?;
    reg.register_detector("dot_det", dot);

    let dcm = dcm::Dcm::connect(
        "dcm",
        "mini:BraggEAO",
        "mini:BraggERdbkAO",
        "mini:KohzuMoving",
        "mini:BraggThetaRdbkAO",
    )
    .await
    .map_err(failed("dcm"))?;
    reg.register_readable("dcm", dcm.clone() as Arc<dyn ReadableObj>);
    reg.register_movable("dcm", dcm.clone() as Arc<dyn MovableObj>);
    reg.register_locatable("dcm", dcm.clone() as Arc<dyn LocatableObj>);
    reg.register_lua_methods("dcm", dcm);

    let table = table::Table::connect(
        "table",
        "mini:dot:mtrx.VAL",
        "mini:dot:mtrx.RBV",
        "mini:dot:mtry.VAL",
        "mini:dot:mtry.RBV",
    )
    .await
    .map_err(failed("table"))?;
    reg.register_readable("table", table.clone() as Arc<dyn ReadableObj>);
    reg.register_lua_methods("table", table);
    Ok(())
}

/// The MovingDot camera, one frame per point, read as the total of the
/// frame that its Stats1 plugin sums.
async fn dot_detector(
    name: &str,
) -> bsrs::core::error::Result<Arc<StandardDetector<AreaDetectorCam>>> {
    const TOTAL: &str = "mini:dot:Stats1:Total_RBV";
    let stats = NdStats::new("mini:dot:Stats1:");
    stats.connect(TIMEOUT).await?;
    stats.force_enable_stats().await?;
    let total: Arc<SignalR<f64, EpicsCaBackend<f64>>> = Arc::new(SignalR::new(
        Arc::new(EpicsCaBackend::from_pv(TOTAL)),
        SignalConfig {
            source: TOTAL.into(),
            kind: Kind::Hinted,
            name: name.into(),
        },
    ));
    total.connect(TIMEOUT).await?;
    let cam = AreaDetectorCam::new("mini:dot:cam1:");
    let logic = PluginSignalDataLogic::new(&cam, total);
    let det =
        StandardDetector::with_data_logics(name, cam, vec![DataLogic::Single(Arc::new(logic))]);
    det.connect(TIMEOUT).await?;
    Ok(Arc::new(det))
}
