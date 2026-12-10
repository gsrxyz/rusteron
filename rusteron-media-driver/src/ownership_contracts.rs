//! Compile-time ownership and FFI safety contracts.
//! Run with `cargo test --doc ownership_contracts --features static`.

/// Aeron C does not check that the conductor was left to the calling thread by `start(true)`,
/// so calling the main loop wrongly is misuse the safe signature cannot catch (safe by design,
/// with the contract in the docs).
///
/// ```no_run
/// # use rusteron_media_driver::*;
/// fn check(driver: &AeronDriver) -> Result<(), AeronCError> {
///     driver.start(true)?;
///     let work = driver.main_do_work()?;
///     driver.main_idle_strategy(work);
///     Ok(())
/// }
/// ```
fn driver_main_loop_calls_are_safe() {}

/// The driver's agents run on their own threads once it starts, so copying one of them, or
/// the whole driver, races those threads.
///
/// ```compile_fail,E0133
/// # use rusteron_media_driver::*;
/// fn check(driver: &AeronDriver) { driver.conductor(); }
/// ```
fn driver_agent_copy_requires_unsafe() {}

/// ```compile_fail,E0133
/// # use rusteron_media_driver::*;
/// fn check(driver: &AeronDriver) { driver.runners(); }
/// ```
fn driver_runner_copy_requires_unsafe() {}

/// The command queues live in the context, and the driver's threads use them.
///
/// ```compile_fail,E0133
/// # use rusteron_media_driver::*;
/// fn check(context: &AeronDriverContext) { context.conductor_command_queue(); }
/// ```
fn driver_context_queue_copy_requires_unsafe() {}

/// ```compile_fail,E0277
/// # use rusteron_media_driver::*;
/// fn check(driver: AeronDriver) -> bindings::aeron_driver_t { driver.into() }
/// ```
fn driver_cannot_be_copied_out() {}

/// ```no_run
/// # use rusteron_media_driver::*;
/// fn check(driver: &AeronDriver) -> String {
///     let _ = driver.context();
///     format!("{driver:?}")
/// }
/// ```
fn driver_debug_and_context_stay_safe() {}

/// C points these context fields into the driver, which frees them on close while the context
/// lives on, and the driver's threads use them while it runs.
///
/// ```compile_fail,E0133
/// # use rusteron_media_driver::*;
/// fn check(context: &AeronDriverContext) { context.counters_manager(); }
/// ```
fn driver_context_counters_manager_requires_unsafe() {}

/// ```compile_fail,E0133
/// # use rusteron_media_driver::*;
/// fn check(context: &AeronDriverContext) { context.error_log(); }
/// ```
fn driver_context_error_log_requires_unsafe() {}

/// ```compile_fail,E0133
/// # use rusteron_media_driver::*;
/// fn check(driver: &AeronDriver) { driver.context().sender_proxy(); }
/// ```
fn driver_context_proxy_requires_unsafe() {}

/// ```compile_fail,E0133
/// # use rusteron_media_driver::*;
/// fn check(driver: &AeronDriver) { driver.context().cached_clock(); }
/// ```
fn driver_context_clock_requires_unsafe() {}

/// The conductor increments it for each new receive endpoint.
///
/// ```compile_fail,E0133
/// # use rusteron_media_driver::*;
/// fn check(driver: &AeronDriver) -> i64 { driver.context().next_receiver_id() }
/// ```
fn driver_context_receiver_id_requires_unsafe() {}

/// ```no_run
/// # use rusteron_media_driver::*;
/// fn check(driver: &AeronDriver) -> String {
///     let context = driver.context();
///     let _ = context.get_threading_mode();
///     format!("{:?}", *context)
/// }
/// ```
fn driver_context_config_and_debug_stay_safe() {}
