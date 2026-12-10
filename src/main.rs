use std::sync::Arc;

use docklet_driver_api::protocol;
use docklet_ext_sqlite::SqliteDriver;

fn main() {
    let driver = Arc::new(SqliteDriver::new());
    if let Err(err) = protocol::serve(driver, env!("CARGO_PKG_VERSION")) {
        eprintln!("docklet-driver-sqlite: {err}");
        std::process::exit(1);
    }
}
