//! 試験のビルドかどうかで有無が変わる cfg は、複合の形や別の書き方でも違反になる（#958）。
#[cfg(all(test, feature = "std"))]
fn with_std() {}

#[cfg(all(feature = "std", test))]
fn reordered() {}

#[cfg(any(test, feature = "testing"))]
fn testing() {}

#[cfg(not(test))]
fn production() {}

#[cfg(not(not(test)))]
fn double_negation() {}

#[cfg( test )]
fn spaced() {}

#[cfg(all(
    test,
    unix,
))]
fn multiline() {}

#[cfg(any(not(test), not(unix)))]
fn production_or_elsewhere() {}

// 次の 4 つは test で有無が変わらないので、違反にならない。
#[cfg(all(unix, not(feature = "std")))]
fn unrelated() {}

#[cfg(any(test, not(test)))]
fn always() {}

#[cfg(feature = "test")]
fn feature_named_test() {}

#[cfg_attr(test, derive(Debug))]
struct Traced;
