# Task 31: Saga Pattern Example

**Phase**: 2 - Durability Features
**Depends on**: 17-20 (Timers, Signals), 26 (Version markers), 27 (Retry), 28 (Panic handling), 29 (Cancellation)
**Blocks**: None
**Estimated size**: Medium PR

---

## Objective

Create a complete example application demonstrating the saga pattern with ferrite. The example implements a travel booking saga that reserves a car, hotel, and flight, with compensating actions (cancellations) if any step fails. It demonstrates `ctx.run()` for both forward actions and compensations, shows replay safety of compensation logic, and serves as a reference implementation for saga patterns.

## What to Implement

### 1. Directory Structure

```
examples/saga-pattern/
  +-- Cargo.toml
  +-- src/
      +-- main.rs           # Entry point with engine setup
      +-- workflow.rs        # The booking saga workflow
      +-- services.rs        # Mock car/hotel/flight services
      +-- types.rs           # Shared types (BookingRequest, reservations, etc.)
```

### 2. Types (`types.rs`)

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookingRequest {
    pub customer_id: String,
    pub car_type: String,
    pub hotel_name: String,
    pub flight_number: String,
    pub check_in: String,   // ISO date string
    pub check_out: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarReservation {
    pub id: String,
    pub car_type: String,
    pub confirmed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotelReservation {
    pub id: String,
    pub hotel_name: String,
    pub room_number: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlightReservation {
    pub id: String,
    pub flight_number: String,
    pub seat: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookingConfirmation {
    pub booking_id: String,
    pub car: CarReservation,
    pub hotel: HotelReservation,
    pub flight: FlightReservation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancellationResult {
    pub service: String,
    pub reservation_id: String,
    pub success: bool,
}
```

### 3. Mock Services (`services.rs`)

```rust
use crate::types::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Simulated car rental service.
pub struct CarService {
    /// Set to true to simulate failure.
    pub should_fail: Arc<AtomicBool>,
}

impl CarService {
    pub fn new() -> Self {
        Self { should_fail: Arc::new(AtomicBool::new(false)) }
    }

    pub async fn reserve(&self, booking: &BookingRequest) -> Result<CarReservation> {
        // Simulate network delay
        tokio::time::sleep(Duration::from_millis(100)).await;

        if self.should_fail.load(Ordering::Relaxed) {
            return Err(anyhow::anyhow!("car service unavailable"));
        }

        Ok(CarReservation {
            id: format!("CAR-{}", uuid::Uuid::new_v4()),
            car_type: booking.car_type.clone(),
            confirmed: true,
        })
    }

    pub async fn cancel(&self, reservation_id: &str) -> Result<CancellationResult> {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(CancellationResult {
            service: "car".to_string(),
            reservation_id: reservation_id.to_string(),
            success: true,
        })
    }
}

// Similar implementations for HotelService and FlightService...
// FlightService.should_fail can be set to true to trigger the saga compensation path.
```

### 4. Booking Saga Workflow (`workflow.rs`)

```rust
use ferrite::prelude::*;
use crate::types::*;
use crate::services::*;

/// A travel booking saga that reserves car, hotel, and flight.
/// If any step fails, all previous reservations are cancelled in reverse order.
///
/// This demonstrates:
/// - ctx.run() for forward operations (reservations)
/// - ctx.run() for compensations (cancellations)
/// - Replay safety: if the process crashes during compensation,
///   already-completed compensations are skipped on replay
/// - Error handling with the saga pattern
#[durable]
pub async fn booking_saga(ctx: &Ctx, booking: BookingRequest) -> Result<BookingConfirmation> {
    // Generate a deterministic booking ID
    let booking_id = ctx.uuid().await?.to_string();

    // Track successful reservations for potential compensation
    let mut compensations: Vec<(&str, String)> = vec![];

    // Step 1: Reserve car
    let car = ctx.run("reserve_car", || async {
        let svc = CarService::new();
        svc.reserve(&booking).await
    }).await?;
    compensations.push(("cancel_car", car.id.clone()));

    tracing::info!(car_id = %car.id, "car reserved");

    // Step 2: Reserve hotel
    let hotel = match ctx.run("reserve_hotel", || async {
        let svc = HotelService::new();
        svc.reserve(&booking).await
    }).await {
        Ok(hotel) => hotel,
        Err(e) => {
            tracing::error!(error = %e, "hotel reservation failed, running compensations");
            run_compensations(ctx, &compensations).await;
            return Err(e);
        }
    };
    compensations.push(("cancel_hotel", hotel.id.clone()));

    tracing::info!(hotel_id = %hotel.id, room = hotel.room_number, "hotel reserved");

    // Step 3: Reserve flight
    let flight = match ctx.run("reserve_flight", || async {
        let svc = FlightService::new();
        svc.reserve(&booking).await
    }).await {
        Ok(flight) => flight,
        Err(e) => {
            tracing::error!(error = %e, "flight reservation failed, running compensations");
            run_compensations(ctx, &compensations).await;
            return Err(e);
        }
    };

    tracing::info!(
        flight_id = %flight.id,
        seat = %flight.seat,
        "flight reserved"
    );

    // All steps succeeded
    Ok(BookingConfirmation {
        booking_id,
        car,
        hotel,
        flight,
    })
}

/// Run compensating actions in reverse order.
///
/// Each compensation is a ctx.run() call, making it durable:
/// - If the process crashes mid-compensation, completed compensations
///   are replayed from journal (not re-executed) on recovery.
/// - Remaining compensations continue from where they left off.
///
/// Compensations must be idempotent (they may execute more than once
/// if the process crashes after execution but before journal recording).
async fn run_compensations(ctx: &Ctx, compensations: &[(&str, String)]) {
    // Run in reverse order (last reservation cancelled first)
    for (name, reservation_id) in compensations.iter().rev() {
        tracing::info!(step = name, id = %reservation_id, "running compensation");

        let comp_name = *name;
        let res_id = reservation_id.clone();

        let result = ctx.run(comp_name, || async move {
            match comp_name {
                "cancel_car" => {
                    let svc = CarService::new();
                    svc.cancel(&res_id).await
                }
                "cancel_hotel" => {
                    let svc = HotelService::new();
                    svc.cancel(&res_id).await
                }
                "cancel_flight" => {
                    let svc = FlightService::new();
                    svc.cancel(&res_id).await
                }
                _ => Err(anyhow::anyhow!("unknown compensation: {}", comp_name)),
            }
        }).await;

        match result {
            Ok(cancellation) => {
                tracing::info!(
                    step = name,
                    id = %reservation_id,
                    success = cancellation.success,
                    "compensation completed"
                );
            }
            Err(e) => {
                // Compensations must be idempotent -- errors are logged
                // but do not prevent other compensations from running.
                tracing::error!(
                    step = name,
                    id = %reservation_id,
                    error = %e,
                    "compensation failed (continuing with remaining)"
                );
            }
        }
    }
}
```

### 5. Main Entry Point (`main.rs`)

```rust
use ferrite::prelude::*;

mod services;
mod types;
mod workflow;

use types::BookingRequest;
use workflow::booking_saga;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    // Create engine
    let engine = Engine::builder()
        .backend(SqliteBackend::open("./saga-example.db").await?)
        .worker_threads(4)
        .build()
        .await?;

    engine.register("booking_saga", booking_saga);
    engine.start().await?;

    // Start a booking saga
    let booking = BookingRequest {
        customer_id: "CUST-001".to_string(),
        car_type: "SUV".to_string(),
        hotel_name: "Grand Hotel".to_string(),
        flight_number: "AA123".to_string(),
        check_in: "2026-03-01".to_string(),
        check_out: "2026-03-05".to_string(),
    };

    println!("Starting booking saga...");
    let handle = engine.start_workflow(
        "booking-001",
        "booking_saga",
        booking,
    ).await?;

    match handle.result().await {
        Ok(confirmation) => {
            println!("Booking confirmed!");
            println!("  Booking ID: {}", confirmation.booking_id);
            println!("  Car: {} ({})", confirmation.car.id, confirmation.car.car_type);
            println!("  Hotel: {} room {}", confirmation.hotel.id, confirmation.hotel.room_number);
            println!("  Flight: {} seat {}", confirmation.flight.id, confirmation.flight.seat);
        }
        Err(e) => {
            println!("Booking failed (compensations ran): {}", e);
        }
    }

    engine.shutdown().await?;
    Ok(())
}
```

### 6. Why Compensations Work with Replay

This is the key insight the example demonstrates:

```
Original execution (flight fails at step 3):
  journal = [
    {seq:0, type:side_effect, name:"uuid", output: "BK-abc"},
    {seq:1, type:run, name:"reserve_car", output: CarReservation{id:"CAR-1"}},
    {seq:2, type:run, name:"reserve_hotel", output: HotelReservation{id:"HTL-1"}},
    {seq:3, type:run, name:"reserve_flight", error: "flight service down"},
    {seq:4, type:run, name:"cancel_hotel", output: CancellationResult{...}},
    -- CRASH HERE -- (cancel_car not yet run)
  ]

Recovery replay:
  seq 0: ctx.uuid()            -> "BK-abc" from journal (SKIP)
  seq 1: ctx.run("reserve_car")   -> CarReservation from journal (SKIP)
  seq 2: ctx.run("reserve_hotel") -> HotelReservation from journal (SKIP)
  seq 3: ctx.run("reserve_flight") -> Error from journal (SKIP, returns Err)
  -> enters compensation path
  seq 4: ctx.run("cancel_hotel")  -> CancellationResult from journal (SKIP)
  seq 5: ctx.run("cancel_car")    -> FIRST EXECUTION (actually calls cancel)
  -> saga complete, workflow returns Err
```

The key: compensations are just regular `ctx.run()` calls. The journal replays them like any other step.

## Design Notes

- **Compensations are user code, not an engine feature.** Ferrite does not have a built-in saga abstraction. The pattern is implemented naturally using `ctx.run()` for both forward and backward operations. This gives users full control over compensation logic.

- **Compensations must be idempotent.** If a compensation runs but the process crashes before the journal records its completion, it will be re-executed on recovery. The compensation logic must handle being called twice (e.g., "cancel reservation" should succeed even if the reservation is already cancelled).

- **Error in compensation does not stop other compensations.** Each compensation runs independently. If one fails, the rest still execute. Errors are logged for investigation.

## Acceptance Criteria

- [ ] Example builds and runs successfully
- [ ] Happy path: all three reservations succeed, booking confirmed
- [ ] Failure path: flight fails, car and hotel compensations run
- [ ] Compensations run in reverse order (LIFO)
- [ ] Compensation errors are logged but don't prevent other compensations
- [ ] Kill process mid-compensation, restart -> compensations continue correctly
- [ ] Already-completed compensations are skipped on replay
- [ ] Booking ID is deterministic (uses ctx.uuid())
- [ ] Example has clear comments explaining the saga pattern
- [ ] README or comments explain replay safety of compensations
