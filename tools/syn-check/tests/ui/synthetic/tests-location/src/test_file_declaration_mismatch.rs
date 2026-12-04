//! 別のファイルの試験モジュールの宣言に見えて、そうでないもの。
#[cfg(test)]
mod helper;

#[cfg(all(test, feature = "std"))]
mod recorder_test {}

#[cfg(not(test))]
mod std_execution_host;

#[cfg(any(test, not(target_has_atomic = "64")))]
mod id_allocator;
