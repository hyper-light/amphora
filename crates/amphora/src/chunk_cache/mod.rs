//! The chunk cache: the home of the bounded cache of chunk bytes read back through [`crate::chunk`],
//! kept in a module of its own so the lane that builds it changes no file another lane writes.
//! Empty until that lane lands its first type.
