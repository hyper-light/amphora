//! Membership: the home of a replicated database's membership changes (docs/design/replication.md,
//! "Membership"), kept in a module of its own so the lane that builds it changes no file another
//! lane writes. Empty until that lane lands its first type.
