# 設計メモ：#1357 `Resizer`・`DefaultResizer` 評価・`ResizablePool`（`ResizerSpec` 11 件＋`RoutingSpec` 2 件 = 13 件）

- **対象 Issue**: [#1357](https://github.com/ideo-plus/fraktor-rs/issues/1357)（解けるケース数：**13 件** — `ResizerSpec` 残 11 件＋`RoutingSpec` 2 件。前提：`#1217`）
- **原典（Pekko `v2.0.0`）**:
  - `pekko/actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:40-378`
  - `pekko/actor/src/main/scala/org/apache/pekko/routing/OptimalSizeExploringResizer.scala`
  - `pekko/actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala`（`RouterPoolActor` の空 routee 時自己停止抑止：`pool.resizer.isEmpty`）
  - `pekko/actor-tests/src/test/scala/org/apache/pekko/routing/ResizerSpec.scala:76-289`（残 11 件）
  - `pekko/actor-tests/src/test/scala/org/apache/pekko/routing/RoutingSpec.scala:90-105, 128-145`（2 件）

---

## 1. モジュール構成と型設計（`crates/fraktor-actor-kernel/src/kernel/routing/`、1 ファイル 1 型）

既存の `DefaultResizer`（`crates/fraktor-actor-kernel/src/kernel/actor/deploy/default_resizer.rs`）は設定値のみを保持している。以下を追加し、原典の既定の振る舞いをそのまま写す。

### 1.1 `Resizer` trait と例外型

1. `resizer.rs` — `pub trait Resizer: Send + Sync`（`Resizer.scala:40-77`）:
   ```rust
   pub trait Resizer: Send + Sync {
     /// Mirrors `Resizer.isTimeForResize(messageCounter: Long)` (`Resizer.scala:53`).
     /// Called on the sender's thread; starts at 0 for initial resize before first message.
     fn is_time_for_resize(&self, message_counter: u64) -> bool;

     /// Mirrors `Resizer.resize(currentRoutees)` (`Resizer.scala:64`).
     /// Positive adds routees, negative removes routees, 0 keeps size unchanged.
     fn resize(&self, current_routees: &[Routee]) -> isize;

     /// Mirrors `Resizer.clamp(proposedSize: Int)` (`Resizer.scala:75`, since 2.0.0).
     /// Default constrains proposed size to at least 1.
     fn clamp(&self, proposed_size: isize) -> usize {
       proposed_size.max(1) as usize
     }
   }
   ```
2. `resizer_initialization_exception.rs` — `pub struct ResizerInitializationException`（`Resizer.scala:88, 94`）:
   - `resizer.enabled == true` かつ `optimal-size-exploring-resizer.enabled == true` のとき `"cannot enable both resizer and optimal-size-exploring-resizer"` で失敗する。
3. `optimal_size_exploring_resizer.rs` — `pub struct DefaultOptimalSizeExploringResizer`（`OptimalSizeExploringResizer.scala`）:
   - `ResizerSpec` L76（`load MetricsBasedResizer from config when optimal-size-exploring-resizer is enabled`）と L85（両方 enabled で `ResizerInitializationException`）を除外せず移植するため、設定値＋`Resizer` 実装を提供する。

### 1.2 `DefaultResizer` の評価メソッド（`Resizer.scala:179-275`）

原典の計算式と丸め方向を厳密に一致させる：

- `is_time_for_resize(&self, message_counter: u64) -> bool`:
  `message_counter % (self.messages_per_resize as u64) == 0`（L179）
- `resize(&self, current_routees: &[Routee]) -> isize`:
  `self.capacity(current_routees)`（L181-182）
- `clamp(&self, proposed_size: isize) -> usize`:
  `proposed_size.clamp(self.lower_bound as isize, self.upper_bound as isize) as usize`（L202-203）
- `capacity(&self, routees: &[Routee]) -> isize`（L191-200）:
  ```rust
  let current_size = routees.len() as isize;
  let press = self.pressure(routees);
  let delta = self.filter(press, current_size);
  let proposed = current_size + delta;
  let lower = self.lower_bound as isize;
  let upper = self.upper_bound as isize;
  if proposed < lower {
    delta + (lower - proposed)
  } else if proposed > upper {
    delta - (proposed - upper)
  } else {
    delta
  }
  ```
- `pressure(&self, routees: &[Routee]) -> isize`（L222-242）:
  - 各 `Routee::ActorRef(actor_ref)` について `mailbox` の状態を検査（`pressure_threshold < 1`: 処理中、`== 1`: 予定中かつ未処理メッセージあり、`> 1`: `number_of_messages >= threshold`）。
- `filter(&self, pressure: isize, capacity: isize) -> isize`（L252）:
  `self.rampup(pressure, capacity) + self.backoff(pressure, capacity)`
- `rampup(&self, pressure: isize, capacity: isize) -> isize`（L261-262）:
  `if pressure < capacity { 0 } else { (self.rampup_rate * (capacity as f64)).ceil() as isize }`
- `backoff(&self, pressure: isize, capacity: isize) -> isize`（L271-274）:
  `if self.backoff_threshold > 0.0 && self.backoff_rate > 0.0 && capacity > 0 && (pressure as f64) / (capacity as f64) < self.backoff_threshold { (-1.0 * self.backoff_rate * (capacity as f64)).floor() as isize } else { 0 }`

### 1.3 `ResizablePool` の実行器組み込み（`Resizer.scala:280-377`）

- Pool セルに `resize_in_progress: AtomicBool` と `resize_counter: AtomicU64` を持たせる（L292-293）。
- **起動時の初期リサイズ**（L295-300）：
  - Pool 開始前（最初のメッセージより前）に `resizer.is_time_for_resize(resize_counter.fetch_add(1, AcqRel))` が `true` なら `resize(initial = true)` を実行し、`lower_bound` 本の初期 routee を生成する。
- **通常メッセージ送信時のトリガ**（L302-309）：
  - 管理メッセージ以外が送られたとき、`resizer.is_time_for_resize(resize_counter.fetch_add(1, AcqRel))` が `true` かつ `resize_in_progress.compare_exchange(false, true, AcqRel, Acquire).is_ok()` なら、元のメッセージの**前に**内部管理メッセージ `Resize` を router head へ投入する。
- **`Resize` の処理**（L311-325）：
  - `resizer.resize(current_routees)` を計算し、`> 0` なら新規 routee を生成して追加、`< 0` なら末尾から `|delta|` 件を取り除いて子停止（`stop_child = true`）。
  - RAII Drop ガードで必ず `resize_in_progress.store(false, Release)` に戻す（L324）。
- **`AdjustPoolSize(change)` のクランプ**（L364-376）：
  - `resizer` がある場合、`clamped = resizer.clamp(current_size + change)` を計算し、`effective_change = clamped - current_size` だけ増減する（`upper_bound` 超え・`lower_bound` 未満を防ぐ）。
- **空 routee 時の自己停止抑止**（`RoutingSpec.scala:90-105`）：
  - `resizer.is_some()` の Pool は、すべての routee が停止して `routees.is_empty()` になっても head 自身を停止しない。

---

## 2. 解けるケースの本文（全 13 ケース、`#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]` 付き）

### 2.1 `crates/fraktor-actor/tests/resizer_spec.rs`（残 11 ケース）

原典: `actor-tests/src/test/scala/org/apache/pekko/routing/ResizerSpec.scala:76-286`

```rust
// ResizerSpec.scala:76 — "load MetricsBasedResizer from config when optimal-size-exploring-resizer is enabled"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn load_metrics_based_resizer_from_config_when_optimal_size_exploring_resizer_is_enabled() {
  let mut section = DeploymentSection::default();
  section.optimal_size_exploring_resizer_enabled = true;
  let resizer = Resizer::from_section(&section).expect("valid config").expect("resizer enabled");
  assert!(resizer.is_optimal_size_exploring());
}

// ResizerSpec.scala:85 — "throws exception when both resizer and optimal-size-exploring-resizer is enabled"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn throws_exception_when_both_resizer_and_optimal_size_exploring_resizer_are_enabled() {
  let mut section = DeploymentSection::default();
  section.resizer = Some(ResizerSection::enabled_default());
  section.optimal_size_exploring_resizer_enabled = true;
  let err = Resizer::from_section(&section).expect_err("both enabled must fail (Resizer.scala:87-88)");
  assert!(err.to_string().contains("cannot enable both resizer and optimal-size-exploring-resizer"));
}

// ResizerSpec.scala:106 — "use settings to evaluate capacity"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn use_settings_to_evaluate_capacity() {
  let resizer = DefaultResizer::with_bounds(2, 3);
  assert_eq!(resizer.capacity(&[]), 2);
  let mut system = ActorSystem::new("ResizerCapacity", Arc::new(ChannelBoundary::new()));
  let r1 = Routee::ActorRef(system.actor_of(Props::empty()));
  let r2 = Routee::ActorRef(system.actor_of(Props::empty()));
  system.run_until_idle();
  assert_eq!(resizer.capacity(&[r1, r2]), 0);
  let terminated = system.terminate();
  drop(terminated);
}

// ResizerSpec.scala:118 — "use settings to evaluate rampUp"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn use_settings_to_evaluate_ramp_up() {
  let resizer = DefaultResizer::new(2, 10, 1, 0.2, 0.3, 0.1, 10).unwrap();
  assert_eq!(resizer.rampup(9, 10), 0);
  assert_eq!(resizer.rampup(5, 5), 1);
  assert_eq!(resizer.rampup(6, 6), 2);
}

// ResizerSpec.scala:126 — "use settings to evaluate backoff"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn use_settings_to_evaluate_backoff() {
  let resizer = DefaultResizer::new(2, 10, 1, 0.2, 0.3, 0.1, 10).unwrap();
  assert_eq!(resizer.backoff(10, 10), 0);
  assert_eq!(resizer.backoff(4, 10), 0);
  assert_eq!(resizer.backoff(3, 10), 0);
  assert_eq!(resizer.backoff(2, 10), -1);
  assert_eq!(resizer.backoff(0, 10), -1);
  assert_eq!(resizer.backoff(1, 9), -1);
  assert_eq!(resizer.backoff(0, 9), -1);
}

// ResizerSpec.scala:138 — "be possible to define programmatically"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn be_possible_to_define_programmatically() {
  let mut system = ActorSystem::new("ResizerProgrammatic", Arc::new(ChannelBoundary::new()));
  let resizer = Arc::new(DefaultResizer::with_bounds(2, 3));
  let config = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 0, router_dispatcher: None }
    .with_resizer(resizer);
  let router = system.actor_of(Props::empty().with_router(config));
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 2);
  let terminated = system.terminate();
  drop(terminated);
}

// ResizerSpec.scala:154 — "be possible to define in configuration"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn be_possible_to_define_in_configuration() {
  let mut section = DeploymentSection::default();
  section.router = RouterSelection::RoundRobinPool;
  section.resizer = Some(ResizerSection { lower_bound: Some(2), upper_bound: Some(3), ..ResizerSection::enabled_default() });
  let deployer = Deployer::from_sections([("/router1".to_string(), section)]).unwrap();
  let mut system = ActorSystem::with_setup(
    "ResizerConfig",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let router = system.actor_of_named(Props::empty().with_from_config(FromConfig::default()), "router1").unwrap();
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 2);
  let terminated = system.terminate();
  drop(terminated);
}

// ResizerSpec.scala:168 — "grow as needed under pressure"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn grow_as_needed_under_pressure() {
  let mut system = ActorSystem::new("ResizerGrow", Arc::new(ChannelBoundary::new()));
  let resizer = Arc::new(DefaultResizer::new(3, 5, 1, 0.1, 0.0, 0.0, 1).unwrap());
  let config = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 0, router_dispatcher: None }
    .with_resizer(resizer);
  let router = system.actor_of(Props::empty().with_router(config));
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 3);
  for _ in 0..20 {
    router.tell("work", system.dead_letters());
  }
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 5);
  let terminated = system.terminate();
  drop(terminated);
}

// ResizerSpec.scala:215 — "backoff"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn backoff_shrinks_pool_when_pressure_drops() {
  let mut system = ActorSystem::new("ResizerBackoff", Arc::new(ChannelBoundary::new()));
  let resizer = Arc::new(DefaultResizer::new(2, 5, 1, 1.0, 0.40, 1.0, 2).unwrap());
  let config = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 0, router_dispatcher: None }
    .with_resizer(resizer);
  let router = system.actor_of(Props::empty().with_router(config));
  system.run_until_idle();
  router.tell(AdjustPoolSize::new(3), system.dead_letters());
  system.run_until_idle();
  let grown = routee_size(&mut system, &router);
  assert!(grown > 2);
  // Idle messages trigger backoff resize
  for _ in 0..4 {
    router.tell(0_i32, system.dead_letters());
    system.run_until_idle();
  }
  assert!(routee_size(&mut system, &router) < grown);
  let terminated = system.terminate();
  drop(terminated);
}

// ResizerSpec.scala:252 — "clamp AdjustPoolSize growth to upperBound"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn clamp_adjust_pool_size_growth_to_upper_bound() {
  let mut system = ActorSystem::new("ResizerClampGrow", Arc::new(ChannelBoundary::new()));
  let resizer = Arc::new(DefaultResizer::new(2, 5, 1, 0.2, 0.3, 0.1, 100).unwrap());
  let config = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 0, router_dispatcher: None }
    .with_resizer(resizer);
  let router = system.actor_of(Props::empty().with_router(config));
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 2);
  router.tell(AdjustPoolSize::new(10), system.dead_letters());
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 5);
  let terminated = system.terminate();
  drop(terminated);
}

// ResizerSpec.scala:268 — "clamp AdjustPoolSize shrink to lowerBound"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn clamp_adjust_pool_size_shrink_to_lower_bound() {
  let mut system = ActorSystem::new("ResizerClampShrink", Arc::new(ChannelBoundary::new()));
  let resizer = Arc::new(DefaultResizer::new(2, 5, 1, 0.2, 0.3, 0.1, 100).unwrap());
  let config = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 0, router_dispatcher: None }
    .with_resizer(resizer);
  let router = system.actor_of(Props::empty().with_router(config));
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 2);
  router.tell(AdjustPoolSize::new(2), system.dead_letters());
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 4);
  router.tell(AdjustPoolSize::new(-10), system.dead_letters());
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 2);
  let terminated = system.terminate();
  drop(terminated);
}
```

### 2.2 `crates/fraktor-actor/tests/routing_spec.rs`（2 ケース）

原典: `actor-tests/src/test/scala/org/apache/pekko/routing/RoutingSpec.scala:90-105, 128-145`

```rust
// RoutingSpec.scala:90 — "not terminate when resizer is used"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn router_must_not_terminate_when_resizer_is_used() {
  struct InitialTwo;
  impl Resizer for InitialTwo {
    fn is_time_for_resize(&self, message_counter: u64) -> bool { message_counter == 0 }
    fn resize(&self, _current_routees: &[Routee]) -> isize { 2 }
  }
  let mut system = ActorSystem::new("RoutingResizerNoTerm", Arc::new(ChannelBoundary::new()));
  let config = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 0, router_dispatcher: None }
    .with_resizer(Arc::new(InitialTwo));
  let router = system.actor_of(Props::empty().with_router(config));
  system.run_until_idle();
  for routee in routees_of(&mut system, &router) {
    if let Routee::ActorRef(child) = routee {
      system.stop(&child);
    }
  }
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&router), "pool with resizer must not terminate when all routees stop");
  let terminated = system.terminate();
  drop(terminated);
}

// RoutingSpec.scala:128 — "use specified resizer when resizer not configured"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1357"]
fn router_must_use_specified_resizer_when_resizer_not_configured() {
  struct InitialThree;
  impl Resizer for InitialThree {
    fn is_time_for_resize(&self, message_counter: u64) -> bool { message_counter == 0 }
    fn resize(&self, _current_routees: &[Routee]) -> isize { 3 }
  }
  let mut section = DeploymentSection::default();
  section.router = RouterSelection::RoundRobinPool;
  section.nr_of_instances = NumberOfInstances::Value(1);
  let deployer = Deployer::from_sections([("/router3".to_string(), section)]).unwrap();
  let mut system = ActorSystem::with_setup(
    "RoutingResizerFallback",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let config = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 0, router_dispatcher: None }
    .with_resizer(Arc::new(InitialThree));
  let router = system.actor_of_named(Props::empty().with_router(config), "router3").unwrap();
  system.run_until_idle();
  assert_eq!(routee_size(&mut system, &router), 3);
  let terminated = system.terminate();
  drop(terminated);
}
```
