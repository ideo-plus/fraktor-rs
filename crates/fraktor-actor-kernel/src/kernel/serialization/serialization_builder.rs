// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Resolves configured factories and bindings before publishing the extension.

use alloc::{boxed::Box, collections::BTreeMap, format, string::String, vec::Vec};

use crate::kernel::{
  actor::{actor_system::ActorSystem, extension::ExtensionError},
  sync::Arc,
};

use super::{
  serializer_registry::SerializerRegistry, ByteArraySerializer, SerializableType, SerializableTypes, Serialization,
  SerializationExtension, SerializationSettings, SerializationSetup, Serializer, SerializerDetails,
  SerializerFactoryContext,
};

type SerializersByAlias = BTreeMap<String, Arc<dyn Serializer>>;
pub(super) type Bindings = Vec<(SerializableType, Arc<dyn Serializer>)>;

pub(super) struct SerializationBuilder;

impl SerializationBuilder {
  pub(super) fn build(system: &mut ActorSystem) -> Result<Serialization, ExtensionError> {
    let config = system.setup().get::<SerializationSettings>().cloned().unwrap_or_default();
    let setup = system.setup().get::<SerializationSetup>().cloned();
    let mut types = SerializableTypes::default();
    types.register::<Vec<u8>>("[B");
    let mut cx = SerializerFactoryContext { system, types: &mut types };

    let details = setup.as_ref().map_or_else(Vec::new, |setup| (setup.create)(&mut cx));
    Self::check_creation(&cx)?;
    let serializers = Self::serializers(&config, setup.as_ref(), &mut cx, &details)?;
    let bindings = Self::bindings(&config, &types, &serializers, details)?;
    let mut registry = SerializerRegistry::new();
    for serializer in serializers.values() {
      registry.register(Arc::clone(serializer))?;
    }
    for (_, serializer) in &bindings {
      if !serializers.values().any(|named| Arc::ptr_eq(named, serializer)) {
        registry.register(Arc::clone(serializer))?;
      }
    }
    Ok(Serialization::new(types, bindings, registry))
  }

  fn serializers(
    config: &SerializationSettings,
    setup: Option<&SerializationSetup>,
    cx: &mut SerializerFactoryContext<'_>,
    details: &[SerializerDetails],
  ) -> Result<SerializersByAlias, ExtensionError> {
    let mut serializers = BTreeMap::new();
    for (alias, name) in &config.serializers {
      let serializer = Self::serializer(setup, cx, name)?;
      Self::check_creation(cx)?;
      serializers.insert(alias.clone(), serializer);
    }
    serializers.extend(details.iter().map(|detail| (detail.alias.clone(), Arc::clone(&detail.serializer))));
    Ok(serializers)
  }

  fn serializer(
    setup: Option<&SerializationSetup>,
    cx: &mut SerializerFactoryContext<'_>,
    name: &str,
  ) -> Result<Arc<dyn Serializer>, ExtensionError> {
    if name == ByteArraySerializer::NAME {
      return Ok(Arc::from(Box::new(ByteArraySerializer) as Box<dyn Serializer>));
    }
    setup
      .and_then(|setup| setup.factories.get(name))
      .map(|factory| factory(cx))
      .ok_or_else(|| ExtensionError::new("ClassNotFoundException", format!("No serializer factory named [{name}]")))
  }

  fn bindings(
    config: &SerializationSettings,
    types: &SerializableTypes,
    serializers: &SerializersByAlias,
    details: Vec<SerializerDetails>,
  ) -> Result<Bindings, ExtensionError> {
    let mut bindings = Vec::new();
    for (name, alias) in &config.bindings {
      if alias == "none" {
        continue;
      }
      let ty = types
        .by_name(name)
        .ok_or_else(|| ExtensionError::new("ClassNotFoundException", format!("No serializable type named [{name}]")))?;
      let serializer = serializers.get(alias).ok_or_else(|| {
        ExtensionError::new("IllegalArgumentException", format!("No serializer with alias [{alias}]"))
      })?;
      bindings.push((ty.clone(), Arc::clone(serializer)));
    }
    for detail in details {
      for ty in detail.use_for {
        let name = ty.name();
        if types.by_name(name) != Some(&ty) {
          return Err(ExtensionError::new(
            "IllegalArgumentException",
            format!("No matching registered type for direct binding [{name}]. Register it in SerializerFactoryContext::types."),
          ));
        }
        bindings.push((ty, Arc::clone(&detail.serializer)));
      }
    }
    Ok(bindings)
  }

  fn check_creation(cx: &SerializerFactoryContext<'_>) -> Result<(), ExtensionError> {
    cx.system.extension_creation_failure(&SerializationExtension).map_or(Ok(()), Err)
  }
}
