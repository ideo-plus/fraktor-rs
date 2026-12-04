// SPDX-License-Identifier: Apache-2.0

//! Names the host and never asks, so nothing it calls refers to the deadline
//! symbol. With the feature `blocking-api`, the kernel still builds the ask's
//! deadline: whether that links without a deadline timer is control (iii).

#[path = "../hosts.rs"]
mod hosts;

fn main() {
  hosts::print_host();
}
