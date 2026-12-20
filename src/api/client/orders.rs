//! Order placement, cancellation, execution replay, and algo parsing.

use crate::api::types::ExecutionFilter;
use crate::api::wrapper::Wrapper;
use crate::client_core::{ClientCore, ModifyPlan};
use crate::types::*;

use super::{Contract, Order, TagValue, EClient};

impl EClient {
    // ── Orders ──

    /// The current auth-link identity, for qualification followed by a guarded
    /// order. This does not establish reconciliation or trading readiness.
    pub fn order_connection_identity(&self) -> Option<String> {
        self.shared.orders.execution_history_request()
    }

    /// Queue a native order command with owned, single-use authorization at
    /// its actual first socket write. Unlike `place_order`, this low-level
    /// API does not optimistically add an order to the local API cache.
    ///
    /// The caller supplies a qualified native request and the identity used
    /// for that qualification. Metadata parking preserves the guard; a changed
    /// connection refuses it. Dropping the receipt cancels a still-unsent
    /// command. `Written` means transport write completion, not acceptance.
    /// The callback must not call back into this receipt or block on the engine.
    pub fn send_order_guarded(
        &self,
        request: OrderRequest,
        expected_connection: String,
        authorize: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> Result<crate::protocol::order_write::OrderWriteReceipt, String> {
        self.queue_guarded_order(request, None, expected_connection, authorize)
    }

    /// Queue a new single-contract stock or option order with its exact
    /// qualified identity, not a previously registered market-data slot.
    ///
    /// The request's instrument is replaced during engine preparation. The
    /// contract survives quote cancellation, slot reuse and metadata parking;
    /// option terms come from the existing resolved native definition cache.
    /// Invalid or unavailable terms refuse the receipt before any order write.
    /// Protected single-contract brackets use the same path. Modifications,
    /// cancellations, previews and BAG orders use their existing APIs.
    pub fn send_order_for_contract_guarded(
        &self,
        mut request: OrderRequest,
        contract: &Contract,
        expected_connection: String,
        authorize: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> Result<crate::protocol::order_write::OrderWriteReceipt, String> {
        if matches!(request, OrderRequest::Guarded { .. } | OrderRequest::SubmitWhatIf { .. })
            || request.combo().is_some()
            || request.new_order_instrument_mut().is_none()
        {
            return Err("exact-contract guarded send requires a new single-contract order".into());
        }
        self.queue_guarded_order(
            request,
            Some(contract.clone()),
            expected_connection,
            authorize,
        )
    }

    fn queue_guarded_order(
        &self,
        request: OrderRequest,
        contract: Option<Contract>,
        expected_connection: String,
        authorize: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> Result<crate::protocol::order_write::OrderWriteReceipt, String> {
        let shared = self.shared.clone();
        let (guard, receipt) = crate::protocol::order_write::OrderWriteGuard::new(move || {
            if !shared
                .orders
                .execution_history_request_matches(Some(&expected_connection))
            {
                return Err("order connection changed before first write".into());
            }
            authorize()?;
            if !shared
                .orders
                .execution_history_request_matches(Some(&expected_connection))
            {
                return Err("order connection changed during authorization".into());
            }
            Ok(())
        });
        let guard = match contract {
            Some(contract) => guard.with_contract(contract),
            None => guard,
        };
        self.send(ControlCommand::Order(OrderRequest::Guarded {
            request: Box::new(request),
            guard,
        }))?;
        Ok(receipt)
    }

    /// Validate and queue one new native combo order under owned first-write
    /// authorization. Contract discovery and combo setup may use the wire
    /// first; `authorize` runs only at the actual first 35=D socket write.
    ///
    /// This is deliberately narrower than [`Self::place_order`]: the contract
    /// must be a BAG, the order must be a new non-WhatIf order, and no local
    /// API order is optimistically cached before authorization. The engine's
    /// ordinary reports establish the broker-visible order after a write.
    pub fn place_combo_order_guarded(
        &self,
        order_id: i64,
        contract: &Contract,
        order: &Order,
        expected_connection: String,
        authorize: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> Result<crate::protocol::order_write::OrderWriteReceipt, String> {
        if !ClientCore::ids_fit("place_combo_order_guarded", &[order_id, contract.con_id]) {
            return Err("combo order id and conId must fit the native 32-bit fields".into());
        }
        if !contract.sec_type.eq_ignore_ascii_case("BAG") {
            return Err("place_combo_order_guarded requires a BAG contract".into());
        }
        if order.what_if {
            return Err("place_combo_order_guarded does not accept WhatIf orders".into());
        }
        if self.core.is_order_tracked(order_id)
            || self.shared.orders.get_order_info(order_id).is_some()
        {
            return Err("place_combo_order_guarded requires a new order id".into());
        }

        let order = &*ClientCore::with_canonical_order_type(order, self.shared.reference.form_10_40());
        ClientCore::validate_order(order)?;
        let contract_zone = self.shared.reference.time_zone_id(contract.con_id);
        let account_pending =
            ClientCore::order_account_pending(order, &self.shared.reference, &self.account_id);
        let mut algo_warnings = Vec::new();
        let refusal =
            ClientCore::refusal_before_sending_for(order, &contract.exchange,
                &contract.last_trade_date_or_contract_month, account_pending, self.shared.reference.form_10_40())
                .or_else(|| {
                    ClientCore::algo_definition_refusal(
                        order,
                        &contract.exchange,
                        &self.shared.reference,
                        &mut algo_warnings,
                    )
                })
                .or_else(|| {
                    ClientCore::account_config_refusal(
                        order,
                        self.shared.reference.account_features().as_deref(),
                        &self.account_id,
                    )
                })
                .or_else(|| ClientCore::good_till_date_refusal(order, contract_zone.as_deref()))
                .or_else(|| {
                    ClientCore::condition_time_zone_refusal(order, contract_zone.as_deref())
                })
                .or_else(|| ClientCore::price_refusal(order))
                .or_else(|| ClientCore::order_id_refusal(order_id))
                .or_else(|| {
                    self.core
                        .refusal_for_order_id(order_id, order, &self.shared)
                });
        if let Some((code, message)) = refusal {
            return Err(format!("{code}: {message}"));
        }

        let combo =
            ClientCore::combo_order(contract, order, &self.shared.reference, &self.account_id)
                .map_err(|(code, message)| format!("{code}: {message}"))?
                .ok_or_else(|| "place_combo_order_guarded requires a BAG contract".to_string())?;
        let sent = ClientCore::with_condition_times(order);
        let con_id = if combo.smart_con_id > 0 {
            combo.smart_con_id
        } else {
            contract.con_id
        };
        let instrument = self.core.order_instrument(
            &self.control_tx,
            order_id,
            false,
            con_id,
            &contract.symbol,
            &contract.exchange,
            &contract.sec_type,
            &contract.currency,
            crate::types::SecDefFilters {
                primary_exchange: contract.primary_exchange.clone(), local_symbol: contract.local_symbol.clone(),
                last_trade_date_or_contract_month: contract.last_trade_date_or_contract_month.clone(),
                strike: contract.strike, right: contract.right.clone(), multiplier: contract.multiplier.clone(),
                trading_class: contract.trading_class.clone(), ..Default::default()
            },
        )?;
        self.core
            .note_currency(&self.control_tx, con_id, &contract.currency);
        let request =
            match ClientCore::build_combo_order_request(&sent, order_id, instrument, combo)? {
                ControlCommand::Order(request) => request,
                _ => return Err("combo order did not produce a native order command".into()),
            };
        self.send_order_guarded(request, expected_connection, authorize)
    }

    /// Place an order. Matches `placeOrder` in C++.
    pub fn place_order(&self, order_id: i64, contract: &Contract, order: &Order) -> Result<(), String> {
        // One API request for the pacing, whatever it sends (ibx#565).
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return Ok(()); }
        if !ClientCore::ids_fit("place_order", &[order_id, contract.con_id]) { return Ok(()); }
        // The reference's other names for an order type, under ibx's name
        // for every check and for the tracked order (ibx#469).
        let order = &*ClientCore::with_canonical_order_type(order, self.shared.reference.form_10_40());
        // Validate order params and contract before registering instrument (fail fast).
        ClientCore::validate_order(order)?;
        // The refusals of the contract's security type (ibx#666).
        if let Some((code, message)) = ClientCore::order_contract_refusal(contract) {
            self.shared.orders.push_order_error(order_id, code, message);
            return Ok(());
        }
        // Transmit off: the order is held (ibx#509). A what-if with
        // transmit off is refused with 321 below.
        if !order.transmit && !order.what_if {
            return self.hold_order(order_id, contract, order);
        }
        let mut built = Vec::new();
        if order.what_if {
            self.send_order(order_id, contract, order, false, &mut built)?;
            let result = self.send_built(built);
            if result.is_err() { self.core.untrack_latest_what_if(order_id); }
            return result;
        }
        // Transmit on: the order goes out with the held orders of its tree,
        // together (ibx#547). An order that fails ends the list; the ones
        // before it go.
        let mut result = Ok(());
        for (id, contract, order, was_held) in self.core.orders_to_transmit_checked(order_id, contract, order, &self.shared, &self.account_id) {
            result = self.send_order(id, &contract, &order, was_held, &mut built);
            if result.is_err() { break; }
        }
        self.send_built(built)?;
        result
    }

    /// Send the commands of one placeOrder: one as it is, several new
    /// orders as a group the engine sends together (ibx#547).
    fn send_built(&self, mut built: Vec<ControlCommand>) -> Result<(), String> {
        if built.len() < 2 {
            return built.pop().map_or(Ok(()), |cmd| self.send(cmd));
        }
        self.send(ClientCore::order_group(built))
    }

    /// An order placed with transmit off (ibx#509): nothing is sent but the
    /// lookup of a contract given without a conId, and nothing is answered.
    /// A working order placed again with transmit off stays as it is
    /// (paper 09/10/2026).
    fn hold_order(&self, oid: i64, contract: &Contract, order: &Order) -> Result<(), String> {
        if self.core.working_order(&self.shared, oid).is_some() {
            return Ok(());
        }
        // The order is read and checked now, as the reference does; one
        // that is refused is not held (ibx#547).
        let (notices, refusal, _) = self.core.order_read_checks(
            oid, contract.con_id, &contract.sec_type, &contract.exchange, &contract.last_trade_date_or_contract_month, order,
            &self.shared, &self.account_id, false);
        let combo = ClientCore::combo_order(contract, order, &self.shared.reference, &self.account_id);
        for (code, message) in notices {
            self.shared.orders.push_order_error(oid, code, message);
        }
        if let Some((code, message)) = refusal.or(combo.err()) {
            self.shared.orders.push_order_error(oid, code, message);
            return Ok(());
        }
        let instrument = if contract.sec_type.eq_ignore_ascii_case("BAG") { 0 } else {
            self.core.order_instrument(
                &self.control_tx, oid, false,
                contract.con_id, &contract.symbol, &contract.exchange, &contract.sec_type, &contract.currency,
                crate::types::SecDefFilters {
                    // The primary exchange goes into the order's lookup (ibx#710).
                    primary_exchange: contract.primary_exchange.clone(), local_symbol: contract.local_symbol.clone(),
                    last_trade_date_or_contract_month: contract.last_trade_date_or_contract_month.clone(),
                    strike: contract.strike, right: contract.right.clone(), multiplier: contract.multiplier.clone(),
                    trading_class: contract.trading_class.clone(), ..Default::default()
                },
            )?
        };
        // Not known as a parent until the engine has its lookups' answers
        // (ibx#718): noted before the engine can answer.
        self.core.note_held_placed(&self.shared, oid);
        self.send(ControlCommand::HoldOrder {
            order_id: oid, instrument,
            qty: (order.total_quantity * crate::types::QTY_SCALE as f64).round() as crate::types::Qty,
            parent_id: order.parent_id, oca_group: order.oca_group.clone(),
        })?;
        self.core.hold_order(oid, contract.clone(), order.clone(), instrument);
        Ok(())
    }

    /// Send one order: a new order, or the change of a working one.
    fn send_order(&self, order_id: i64, contract: &Contract, order: &Order, was_held: bool, built: &mut Vec<ControlCommand>) -> Result<(), String> {
        let option_terms = ClientCore::option_preview_terms(contract, order.what_if, &self.shared.reference)?;
        // The id as given: the reference refuses 0 with 10149 below.
        let oid = order_id;

        // The warnings and the refusal of the order as it is read; the
        // warnings of an order that was held were given when it was placed
        // with transmit off (ibx#547).
        // A contract without a conId is looked up first; what the reference
        // checks once it is known comes after (ibx#665).
        let looked_up = contract.con_id == 0 && !contract.sec_type.eq_ignore_ascii_case("BAG");
        let (notices, refusal, deferred) = self.core.order_read_checks(
            oid, contract.con_id, &contract.sec_type, &contract.exchange, &contract.last_trade_date_or_contract_month, order,
            &self.shared, &self.account_id, looked_up);
        if !was_held {
            for (code, message) in notices {
                self.shared.orders.push_order_error(oid, code, message);
            }
        }
        if let Some((code, message)) = refusal {
            self.shared.orders.push_order_error(oid, code, message);
            return Ok(());
        }
        // A combo (BAG) order, read and checked as the reference reads it
        // (ibx#470).
        let combo = match ClientCore::combo_order(contract, order, &self.shared.reference, &self.account_id) {
            Ok(combo) => combo,
            Err((code, message)) => {
                self.shared.orders.push_order_error(oid, code, message);
                return Ok(());
            }
        };
        // The condition times as the reference sends them (ibx#416); the
        // order is tracked as the caller placed it.
        let sent = self.core.hedge_sent(ClientCore::with_condition_times(order));

        // A smart combo goes out on its currency's smart combo conId.
        let con_id = combo.as_ref().map(|c| c.smart_con_id).filter(|&c| c > 0).unwrap_or(contract.con_id);
        let instrument = self.core.order_instrument(
            &self.control_tx, oid, order.what_if,
            con_id, &contract.symbol, &contract.exchange, &contract.sec_type, &contract.currency,
            crate::types::SecDefFilters {
                    primary_exchange: String::new(), local_symbol: contract.local_symbol.clone(),
                    last_trade_date_or_contract_month: contract.last_trade_date_or_contract_month.clone(),
                    strike: contract.strike, right: contract.right.clone(), multiplier: contract.multiplier.clone(),
                    trading_class: contract.trading_class.clone(), ..Default::default()
                },
        )?;
        self.core.note_currency(&self.control_tx, con_id, &contract.currency);

        // If orderId is already tracked, this is a modification: replace it
        // with the full wanted state (ibx#247). A what-if never modifies:
        // it previews a new order (ibx#462).
        let working = if order.what_if { None } else { self.core.working_order(&self.shared, oid) };
        if working.is_some() {
            let refusal = self.core.tracked_contract(oid)
                .and_then(|placed| ClientCore::combo_modify_refusal(contract, &placed)
                    .or_else(|| ClientCore::algo_destination_modify_refusal(contract, &placed,
                        |e| self.shared.reference.is_algo_provider(e))))
                // A beta hedge's max size below what it filled (ibx#602).
                .or_else(|| self.core.hedge_filled_refusal(oid, order));
            if let Some((code, message)) = refusal {
                self.shared.orders.push_order_error(oid, code, message);
                return Ok(());
            }
        }
        let cmd = if let Some(working) = working {
            match ClientCore::build_modify_request(&sent, oid, &working, self.shared.reference.form_10_40())? {
                ModifyPlan::Send(cmd) => cmd,
                ModifyPlan::Refused { code, message } => {
                    // Refused before sending, like the reference: the caller
                    // gets error() and the tracked order keeps its old state.
                    self.shared.orders.push_order_error(oid, code, message);
                    return Ok(());
                }
            }
        } else if let Some(combo) = combo {
            ClientCore::build_combo_order_request(&sent, oid, instrument, combo)?
        } else {
            ClientCore::build_order_request(&sent, oid, instrument)?
        };
        let mut cmd = cmd;
        if let ControlCommand::Order(OrderRequest::SubmitWhatIf { option_terms: terms, .. }) = &mut cmd {
            *terms = option_terms;
        }
        if !self.core.carry_deferred_checks(oid, &mut cmd, deferred, &self.shared) {
            return Ok(());
        }
        // A rule checked once the contract is known that keeps the order
        // for its cancel (ibx#688).
        self.core.carry_kept_refusal(&mut cmd, order);
        // A scale order's profit taker (ibx#751).
        if !order.what_if {
            self.core.scale_profit_child(&mut cmd, contract, order, oid, instrument, self.shared.orders.lowest_child_id());
        }
        self.core.cache_contract(contract.con_id, contract.clone());
        if order.what_if {
            // A callback thread can consume the reply as soon as the engine
            // receives this command. Publish its identity before enqueueing.
            self.core.track_what_if(oid, contract.clone(), order.clone());
        } else {
            self.core.track_order(oid, contract.clone(), order.clone(), instrument);
        }
        built.push(cmd);
        Ok(())
    }

    /// Abandon all outstanding previews under this API id locally. This is
    /// not `cancel_order`: it sends no cancellation to the broker and leaves
    /// any working order sharing the id untouched. Use a unique id per preview
    /// when independent cancellation is needed. Already queued replies can
    /// still be delivered; callers must retain their request ownership check.
    pub fn cancel_what_if(&self, order_id: i64) -> Result<(), String> {
        self.core.what_if_orders.lock().unwrap().remove(&order_id);
        self.send(ControlCommand::CancelWhatIf { order_id })
    }

    /// Cancel an order. Matches `cancelOrder` in C++.
    pub fn cancel_order(&self, order_id: i64, _manual_order_cancel_time: &str) -> Result<(), String> {
        // One API request for the pacing, whatever it sends (ibx#565).
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return Ok(()); }
        if !ClientCore::ids_fit("cancel_order", &[order_id]) { return Ok(()); }
        self.core.drop_held_order(order_id);
        self.send(ControlCommand::Order(OrderRequest::Cancel {
            order_id,
        }))
    }

    /// Cancel an order identified by `permId` — stable across sessions.
    ///
    /// `permId` is the broker-assigned identifier returned in `order_status`
    /// callbacks and surfaced in account tools. Useful for cancelling an order
    /// placed in a prior session, where the local `order_id` is not retained.
    ///
    /// Per ib-agent#154 the CCP cancel frame is orderId-only, so ibx looks up
    /// the local `order_id` from `permId` in the open-order cache (populated by
    /// `place_order` callbacks or by the CCP session-recovery push hydrated in
    /// `handle_exec_report`). Fails if `perm_id` is not currently tracked.
    pub fn cancel_order_by_perm_id(&self, perm_id: i64) -> Result<(), String> {
        // One API request for the pacing, whatever it sends (ibx#565).
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return Ok(()); }
        if perm_id == 0 {
            return Err("cancel_order_by_perm_id: perm_id must be non-zero".into());
        }
        let order_id = self.core.collect_open_orders(&self.shared)
            .into_iter()
            .find(|(_, tracked)| tracked.order.perm_id == perm_id)
            .map(|(oid, _)| oid)
            .ok_or_else(|| format!("cancel_order_by_perm_id: permId {} not found in open orders", perm_id))?;
        self.cancel_order(order_id, "")
    }

    /// Cancel all orders. Matches `reqGlobalCancel` in C++: every order of
    /// the account the session knows, those of other clients and of
    /// earlier sessions too, as the reference cancels them.
    pub fn req_global_cancel(&self) -> Result<(), String> {
        // One API request for the pacing, whatever it sends (ibx#565).
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return Ok(()); }
        self.core.drop_held_orders();
        self.send(ControlCommand::Order(OrderRequest::GlobalCancel))
    }

    /// Request next valid order ID. Matches `reqIds` in C++: the highest
    /// order id this client used + 1, as the reference computes it per
    /// client id (1 when none), a 32-bit id. The ids of the client's earlier
    /// sessions count as far as the server's replays of the logon show them
    /// (orders with the client's id); right after the connect the answer
    /// waits for the order replay of the logon. Nothing is reserved.
    pub fn req_ids(&self, _wrapper: &mut impl Wrapper) {
        // One API request for the pacing, whatever it sends (ibx#565).
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return; }
        // Answered here: after the requests made before it (ibx#561).
        self.shared.command_clock().take_turn();
        ClientCore::wait_order_replay(&self.shared);
        let id = self.core.next_valid_id(&self.shared);
        // Given by `process_msgs` at its place among the answers (ibx#532).
        self.later(move |_, wrapper| wrapper.next_valid_id(id));
    }

    /// The next order id for a new order: the next valid id (see
    /// [`req_ids`](EClient::req_ids)), or above the ids this method gave
    /// before. Each call reserves the id it gives.
    pub fn next_order_id(&self) -> i64 {
        ClientCore::wait_order_replay(&self.shared);
        self.core.take_order_id(&self.shared)
    }

    // ── Open Orders ──

    /// Request open orders for this client. Matches `reqOpenOrders` in C++.
    ///
    /// Answered from `process_msgs` after the initial/reconnect replay and
    /// queued status updates. Interrupted replies can repeat order IDs.
    pub fn req_open_orders(&self, _wrapper: &mut impl Wrapper) {
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return; }
        self.shared.command_clock().take_turn();
        self.core
            .queue_open_orders(crate::client_core::OpenOrdersRequest::Open);
        self.shared.notify();
    }

    /// Request all open orders. Matches `reqAllOpenOrders` in C++.
    ///
    /// Queued like [`req_open_orders`](Self::req_open_orders).
    pub fn req_all_open_orders(&self, _wrapper: &mut impl Wrapper) {
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return; }
        self.shared.command_clock().take_turn();
        self.core
            .queue_open_orders(crate::client_core::OpenOrdersRequest::All);
        self.shared.notify();
    }

    /// The open orders, then the end of the list.
    pub(crate) fn answer_open_orders(
        &self,
        wrapper: &mut (impl Wrapper + ?Sized),
        request: crate::client_core::OpenOrdersRequest,
        history: Option<&str>,
    ) {
        let Some(orders) = self.core.prepare_open_orders_listing(&self.shared, request) else {
            if self.is_connected() {
                self.core.queue_open_orders(request);
            }
            return;
        };
        if !self.open_order_snapshot_current(history) {
            if self.is_connected() {
                self.core.queue_open_orders(request);
            }
            return;
        }
        for (order_id, tracked, client_id) in orders {
            let state = crate::api::types::OrderState {
                status: tracked.status.clone(),
                ..Default::default()
            };
            // An order kept pending after a refusal: its status only
            // (ibx#682).
            if tracked.status != "ApiPending" {
                wrapper.open_order(order_id, &tracked.contract, &tracked.order, &state);
            }
            let why_held = self.core.why_held(&tracked.status, &tracked.order.order_type, tracked.order.parent_id);
            wrapper.order_status(
                order_id, &tracked.status, tracked.filled, tracked.remaining, 0.0,
                tracked.order.perm_id, tracked.order.parent_id, tracked.last_fill_price, client_id, &why_held, 0.0,
            );
        }
        if self.open_order_snapshot_current(history) {
            wrapper.open_order_end();
        } else if self.is_connected() {
            self.core.queue_open_orders(request);
        }
    }

    fn open_order_snapshot_current(&self, history: Option<&str>) -> bool {
        self.is_connected()
            && self
                .shared
                .orders
                .execution_history_request_matches(history)
            && !self.shared.orders.open_orders_held()
    }

    // ── Completed Orders ──

    /// Reference-compatible current-day completed orders, delivered asynchronously.
    /// Use the explicit range APIs when fresh broker history is required.
    pub fn req_completed_orders(&self, _wrapper: &mut impl Wrapper) {
        self.req_completed_orders_only(false);
    }

    /// Like `req_completed_orders`, optionally restricted to API-origin orders.
    pub fn req_completed_orders_filtered(&self, api_only: bool, wrapper: &mut impl Wrapper) {
        let end = crate::config::chrono_free_timestamp();
        let start = format!("{}-00:00:00", &end[..8]);
        self.req_completed_orders_range(&start, &end, api_only, wrapper);
    }

    /// Fresh completed-order history over an explicit inclusive UTC interval.
    ///
    /// Times must be `YYYYMMDD-HH:MM:SS`. The broker controls history retention;
    /// this API does not claim the interval predates that retention boundary.
    pub fn req_completed_orders_range(
        &self, start: &str, end: &str, api_only: bool, wrapper: &mut impl Wrapper,
    ) {
        self.request_completed_range(start, end, api_only, false, wrapper);
    }

    /// Fresh history including supported exercise/lapse instruction status.
    /// Lifecycle rows use `option_lifecycle_history(None, ...)`, not ordinary
    /// completed_order callbacks. Errors never produce completed_orders_end.
    /// The side channel includes validated in-range nonterminal instructions
    /// received during this query's native status phase. Native status rows are
    /// untagged; the end completes requested history, NOT an inventory of all
    /// pending instructions. Ordinary completed_order remains terminal-only.
    pub fn req_completed_orders_range_including_lifecycles(
        &self, start: &str, end: &str, api_only: bool, wrapper: &mut impl Wrapper,
    ) {
        self.request_completed_range(start, end, api_only, true, wrapper);
    }

    fn request_completed_range(&self, start: &str, end: &str, api_only: bool, include_lifecycles: bool, wrapper: &mut impl Wrapper) {
        if !crate::client_core::valid_completed_history_range(start, end) {
            wrapper.error(-1, 321, "Invalid completed-order UTC history interval", "");
            return;
        }
        let Some(connection) = self.shared.orders.execution_history_request().filter(|_| self.is_connected()) else {
            wrapper.error(-1, 504, "Not connected", "");
            return;
        };
        let command = if include_lifecycles {
            ControlCommand::RequestCompletedOrdersIncludingLifecycles { connection, api_only, start: start.into(), end: end.into() }
        } else {
            ControlCommand::RequestCompletedOrders { connection, api_only, start: start.into(), end: end.into() }
        };
        if let Err(message) = self.send(command) {
            wrapper.error(-1, 10159, &message, "");
        }
    }

    pub(super) fn answer_completed_orders(&self, wrapper: &mut impl Wrapper) {
        let replies = self.shared.orders.drain_completed_history_replies();
        self.dispatch_option_lifecycles(wrapper);
        for reply in replies {
            let current = || self.is_connected()
                && self.shared.orders.execution_history_matches(&reply.connection);
            let rows = match reply.result {
                Ok(rows) => rows,
                Err(message) => {
                    wrapper.error(-1, 10159, &message, "");
                    continue;
                }
            };
            for row in rows {
                if !current() { break; }
                wrapper.completed_order(&row.contract, &row.order, &row.order_state);
            }
            for report in &reply.lifecycle_reports {
                if !current() { break; }
                wrapper.option_lifecycle_history(None, report);
            }
            if current() {
                wrapper.completed_orders_end();
            } else {
                wrapper.error(-1, 10159, "Completed-order history connection changed during delivery", "");
            }
        }
    }

    /// Reference-compatible current-day request; explicit range APIs above
    /// always fetch fresh broker history rather than the session's day cache.
    pub fn req_completed_orders_only(&self, api_only: bool) {
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return; }
        let _ = self.send(ControlCommand::CompletedOrders { api_only });
    }

    // ── Executions ──

    /// Automatically bind future orders to this client. Matches `reqAutoOpenOrders` in C++.
    pub fn req_auto_open_orders(&self, _b_auto_bind: bool) {
        // One API request for the pacing, whatever it sends (ibx#565).
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return; }
        // No-op: single-client engine, all orders are auto-bound.
    }

    /// Replay the session's cached execution reports. Matches `reqExecutions` in C++.
    /// Queues a filtered replay for `process_msgs`, after initial/reconnect
    /// execution history has completed. A reply interrupted by link loss can
    /// repeat execution IDs after reconnect; no successful end is invented.
    pub fn req_executions(
        &self,
        req_id: i64,
        filter: &ExecutionFilter,
        _wrapper: &mut impl Wrapper,
    ) {
        let _request = crate::engine::park::one_request();
        if self.core.requests_ignored() { return; }
        self.shared.command_clock().take_turn();
        if !crate::client_core::ClientCore::ids_fit("req_executions", &[req_id]) { return; }
        self.core.queue_execution_request(req_id, filter);
        self.shared.notify();
    }

    /// Fresh broker executions over an inclusive UTC `YYYYMMDD-HH:MM:SS` interval.
    /// Results arrive asynchronously through `process_msgs`. Historical rows do
    /// not change live orders/positions or populate the legacy session cache.
    /// A failed/interrupted request reports an error, never a successful end.
    /// Broker retention is not extended or inferred by this API.
    ///
    /// While this explicit query is active, execution-shaped `97=Y`
    /// (PossResend) rows inside its account/time interval are query-local even
    /// without `8080`. Startup/reconnect replay outside the query and live
    /// rows without that flag keep their normal accounting behavior.
    /// Native replies lack per-row request IDs: a genuinely live possible
    /// resend within the same interval cannot be distinguished from a query
    /// reply. Use a frozen past end and reconcile authoritative positions with
    /// executions; a future end or same-second boundary can remain ambiguous.
    pub fn req_executions_range(&self, req_id: i64, start: &str, end: &str,
        filter: &ExecutionFilter, wrapper: &mut impl Wrapper) {
        self.request_execution_range(req_id, start, end, filter, false, wrapper);
    }

    /// Fresh execution history including supported lifecycle economic reports.
    /// Lifecycle rows use `option_lifecycle_history(Some(req_id), ...)`, never
    /// ordinary exec_details; all rows/fees precede the successful end callback.
    /// The same frozen-interval/PossResend limitations as the strict query apply.
    pub fn req_executions_range_including_lifecycles(&self, req_id: i64, start: &str, end: &str,
        filter: &ExecutionFilter, wrapper: &mut impl Wrapper) {
        self.request_execution_range(req_id, start, end, filter, true, wrapper);
    }

    fn request_execution_range(&self, req_id: i64, start: &str, end: &str,
        filter: &ExecutionFilter, include_lifecycles: bool, wrapper: &mut impl Wrapper) {
        if !crate::client_core::ClientCore::ids_fit("req_executions_range", &[req_id]) { return; }
        if !crate::client_core::valid_completed_history_range(start, end) {
            wrapper.error(req_id, 321, "Invalid execution UTC history interval", "");
            return;
        }
        let Some(connection) = self.shared.orders.execution_history_request().filter(|_| self.is_connected()) else {
            wrapper.error(req_id, 504, "Not connected", "");
            return;
        };
        let command = if include_lifecycles {
            ControlCommand::RequestExecutionsRangeIncludingLifecycles { connection, req_id, start: start.into(), end: end.into(), filter: filter.clone() }
        } else {
            ControlCommand::RequestExecutionsRange { connection, req_id, start: start.into(), end: end.into(), filter: filter.clone() }
        };
        if let Err(message) = self.send(command) {
            wrapper.error(req_id, 10159, &message, "");
        }
    }

    pub(super) fn answer_execution_ranges(&self, wrapper: &mut impl Wrapper) {
        let replies = self.shared.orders.drain_execution_range_replies();
        self.dispatch_option_lifecycles(wrapper);
        for reply in replies {
            let current = || self.is_connected() && self.shared.orders.execution_history_matches(&reply.connection);
            let rows = match reply.result {
                Ok(rows) => rows,
                Err(message) => { wrapper.error(reply.req_id, 10159, &message, ""); continue; }
            };
            for row in &rows {
                if !current() { break; }
                wrapper.exec_details(reply.req_id, &row.contract, &row.execution);
            }
            for report in &reply.lifecycle_reports {
                if !current() { break; }
                wrapper.option_lifecycle_history(Some(reply.req_id), report);
            }
            for commission in rows.iter().filter_map(|row| row.commission_and_fees.as_ref()) {
                if !current() { break; }
                wrapper.commission_and_fees_report(commission);
            }
            for commission in reply.lifecycle_reports.iter().filter_map(|row| row.commission_and_fees.as_ref()) {
                if !current() { break; }
                wrapper.commission_and_fees_report(commission);
            }
            if current() { wrapper.exec_details_end(reply.req_id); }
            else { wrapper.error(reply.req_id, 10159, "Execution history connection changed during delivery", ""); }
        }
    }

    pub(super) fn answer_executions(
        &self,
        history: &str,
        req_id: i64,
        filter: &ExecutionFilter,
        wrapper: &mut impl Wrapper,
    ) {
        // No lock is held during the callbacks (ibx#265). As the reference:
        // every execution, then the commission reports, then the end.
        let execs = self.core.executions_for(filter, &self.shared);
        if !self.shared.orders.execution_history_matches(history) {
            if self.is_connected() {
                self.core.queue_execution_request(req_id, filter);
            }
            return;
        }
        for se in &execs {
            wrapper.exec_details(req_id, &se.contract, &se.execution);
        }
        for report in execs.iter().filter_map(|se| se.commission_and_fees.as_ref()) {
            wrapper.commission_and_fees_report(report);
        }
        if self.shared.orders.execution_history_matches(history) {
            wrapper.exec_details_end(req_id);
        } else if self.is_connected() {
            self.core.queue_execution_request(req_id, filter);
        }
    }
}

/// Parse algo strategy and TagValue params into internal AlgoParams.
pub fn parse_algo_params(strategy: &str, params: &[TagValue]) -> Result<AlgoParams, String> {
    let get = |key: &str| -> String {
        params.iter()
            .find(|tv| tv.tag == key)
            .map(|tv| tv.value.clone())
            .unwrap_or_default()
    };
    let get_f64 = |key: &str| -> f64 { get(key).parse().unwrap_or(0.0) };
    let get_bool = |key: &str| -> bool {
        let v = get(key);
        v == "1" || v.eq_ignore_ascii_case("true")
    };

    match strategy.to_lowercase().as_str() {
        "vwap" => Ok(AlgoParams::Vwap {
            max_pct_vol: get_f64("maxPctVol"),
            no_take_liq: get_bool("noTakeLiq"),
            allow_past_end_time: get_bool("allowPastEndTime"),
            start_time: get("startTime"),
            end_time: get("endTime"),
        }),
        "twap" => Ok(AlgoParams::Twap {
            allow_past_end_time: get_bool("allowPastEndTime"),
            start_time: get("startTime"),
            end_time: get("endTime"),
        }),
        "arrivalpx" | "arrival_price" => {
            let risk = match get("riskAversion").to_lowercase().as_str() {
                "get_done" | "getdone" => RiskAversion::GetDone,
                "aggressive" => RiskAversion::Aggressive,
                "passive" => RiskAversion::Passive,
                _ => RiskAversion::Neutral,
            };
            Ok(AlgoParams::ArrivalPx {
                max_pct_vol: get_f64("maxPctVol"),
                risk_aversion: risk,
                allow_past_end_time: get_bool("allowPastEndTime"),
                force_completion: get_bool("forceCompletion"),
                start_time: get("startTime"),
                end_time: get("endTime"),
            })
        }
        "closepx" | "close_price" => {
            let risk = match get("riskAversion").to_lowercase().as_str() {
                "get_done" | "getdone" => RiskAversion::GetDone,
                "aggressive" => RiskAversion::Aggressive,
                "passive" => RiskAversion::Passive,
                _ => RiskAversion::Neutral,
            };
            Ok(AlgoParams::ClosePx {
                max_pct_vol: get_f64("maxPctVol"),
                risk_aversion: risk,
                force_completion: get_bool("forceCompletion"),
                start_time: get("startTime"),
            })
        }
        "darkice" | "dark_ice" => Ok(AlgoParams::DarkIce {
            allow_past_end_time: get_bool("allowPastEndTime"),
            display_size: get("displaySize").parse().unwrap_or(100),
            start_time: get("startTime"),
            end_time: get("endTime"),
        }),
        "pctvol" | "pct_vol" => Ok(AlgoParams::PctVol {
            pct_vol: get_f64("pctVol"),
            no_take_liq: get_bool("noTakeLiq"),
            start_time: get("startTime"),
            end_time: get("endTime"),
        }),
        // Another strategy goes out as given, as the reference sends it
        // (ibx#622, AccuDistr accepted on paper 12/10/2026); the
        // definitions check refused it before if the server does not
        // know it (439) or one of its parameters (443).
        _ => {
            let mut pairs: Vec<(String, String)> = params.iter()
                .filter(|tv| !tv.value.is_empty())
                .map(|tv| (tv.tag.clone(), tv.value.clone()))
                .collect();
            crate::types::reference_param_order(&mut pairs);
            Ok(AlgoParams::Other { strategy: strategy.to_string(), params: pairs })
        }
    }
}
