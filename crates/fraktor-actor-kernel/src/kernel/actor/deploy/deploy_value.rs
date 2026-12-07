// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The deployment of one actor path, as a value.

use alloc::string::String;

use super::deployed_router::DeployedRouter;
use super::deployment_section::DeploymentSection;
use super::scope::Scope;
use crate::kernel::actor::GroupRouterConfig;
use crate::kernel::actor::Props;
use crate::kernel::actor::RouterConfig;
use crate::kernel::sync::Arc;

/// A deployment: the section that was read for a path, the router it
/// was interpreted into, and the scope, dispatcher and mailbox it
/// assigns.
///
/// Mirrors `org.apache.pekko.actor.Deploy`. The original's `tags` are
/// not held: no case of this port reads them, and the stage that needs
/// them adds them then.
#[derive(Clone, PartialEq, Debug)]
pub struct Deploy {
  /// The key of the section, wildcards included, as written.
  pub path: String,
  /// The section the deployment was read from, defaults applied.
  pub section: DeploymentSection,
  /// The router the section was interpreted into.
  pub router: DeployedRouter,
  /// The scope of the deployment.
  pub scope: Scope,
  /// The dispatcher name; empty is `NoDispatcherGiven`.
  pub dispatcher: String,
  /// The mailbox name; empty is `NoMailboxGiven`.
  pub mailbox: String,
}

impl Deploy {
  /// Returns `props` with the dispatcher and mailbox this deployment
  /// names, each kept from `props` when the deployment names none.
  ///
  /// Mirrors the table `LocalActorRefProvider.actorOf` applies to a
  /// deployment found for a creation that is not a router: a
  /// deployment's dispatcher and mailbox override the ones in `props`.
  /// `DispatcherSameAsParent` (`..`) is passed through as a name, so the
  /// creation is refused as an unknown dispatcher until the parent's
  /// dispatcher can be inherited.
  pub(crate) fn override_props(&self, props: Props) -> Props {
    let props = if self.dispatcher.is_empty() { props } else { props.with_dispatcher(&self.dispatcher) };
    if self.mailbox.is_empty() {
      props
    } else {
      props.with_mailbox(&self.mailbox)
    }
  }

  /// Returns router `props` with the router this deployment names, the
  /// router of `props` kept when the deployment names none.
  ///
  /// Mirrors `deployment.routerConfig.withFallback(props.routerConfig)`
  /// in the router branch of `LocalActorRefProvider.actorOf`. A
  /// `from-code` section is `NoRouter`, whose `withFallback` keeps the
  /// router of `props`. A pool, group or user's router wins whole: its router
  /// head takes the default dispatcher, since the original's
  /// section-built routers read none, and the router of `props` is
  /// replaced even when it is of the other family. A section pool keeps
  /// its `resizer` and `pool-dispatcher`, and takes the strategy and the
  /// resizer it leaves unset from the pool or the `FromConfig` of `props`,
  /// as `overrideUnsetConfig` does (`RouterConfig.scala:116-133`). A pool
  /// size below zero creates no routees, as `RoutedActorCell.start` does.
  pub(crate) fn routed_props(&self, props: Props) -> Props {
    match &self.router {
      | DeployedRouter::NoRouter => props,
      | DeployedRouter::Pool { kind, nr_of_instances, resizer, use_pool_dispatcher } => {
        let mut section = RouterConfig::new(kind.clone(), usize::try_from(*nr_of_instances).unwrap_or(0))
          .with_pool_dispatcher(*use_pool_dispatcher);
        if let Some(resizer) = resizer {
          section = section.with_resizer(resizer.clone());
        }
        let routed = if let Some(pool) = props.router() {
          section.override_unset_config(pool)
        } else if let Some(from_config) = props.router_from_config() {
          section.override_unset(from_config.supervisor_strategy(), from_config.shared_resizer())
        } else {
          section
        };
        props.with_router(routed)
      },
      | DeployedRouter::Group { kind, paths } => {
        props.with_group_router(GroupRouterConfig { kind: *kind, paths: paths.clone(), router_dispatcher: None })
      },
      | DeployedRouter::Custom(config) => props.with_custom_router(Arc::clone(config)),
    }
  }
}
